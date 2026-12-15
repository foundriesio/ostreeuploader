//go:build linux

package ostree

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/foundriesio/ostreeuploader/pkg/gvariant"
	"golang.org/x/sys/unix"
)

// xattrOstreeMeta is the user xattr under which bare-user repos store a content
// object's (uuua(ayay)) file metadata.
const xattrOstreeMeta = "user.ostreemeta"

// ensureRepo creates the directory skeleton and config of a bare-user(-only)
// repo at r.path if it is not already initialized. The mode is r.initMode when
// set, else bare-user. It is idempotent.
func (r *Repo) ensureRepo() error {
	cfg := filepath.Join(r.path, "config")
	if _, err := os.Stat(cfg); err == nil {
		return nil // already initialized
	}
	for _, d := range []string{
		"objects", "refs/heads", "refs/remotes", "refs/mirrors", "state", "tmp",
	} {
		if err := os.MkdirAll(filepath.Join(r.path, d), 0o755); err != nil {
			return fmt.Errorf("init repo: %w", err)
		}
	}
	mode := r.initMode
	if mode == "" {
		mode = modeBareUser
	}
	conf := "[core]\nrepo_version=1\nmode=" + mode + "\n"
	if err := os.WriteFile(cfg, []byte(conf), 0o644); err != nil {
		return fmt.Errorf("write repo config: %w", err)
	}
	return nil
}

// hasObject reports whether the loose object <csum>.<ext> already exists.
func (r *Repo) hasObject(csum, ext string) bool {
	_, err := os.Lstat(r.objectPath(csum, ext))
	return err == nil
}

// missingObjects returns the checksums in csums whose loose <csum>.<ext> object
// is not present, in the same order.
func (r *Repo) missingObjects(csums []string, ext string) []string {
	var out []string
	for _, c := range csums {
		if !r.hasObject(c, ext) {
			out = append(out, c)
		}
	}
	return out
}

// finalizeFunc applies an object's on-disk metadata (owner, mode, xattrs,
// mtime) to its hidden temp file, given as the open file and its path.
type finalizeFunc func(f *os.File, path string) error

// chmodOnly returns a finalizeFunc that only sets the permission bits.
func chmodOnly(mode uint32) finalizeFunc {
	return func(f *os.File, _ string) error {
		return unix.Fchmod(int(f.Fd()), mode)
	}
}

// writeFileAtomic writes data to a fresh temp file in the repo's objects dir,
// applies finalize while it is still hidden, then renames it into place at dst.
// The parent dir of dst is created if missing.
func (r *Repo) writeFileAtomic(dst string, data []byte, finalize finalizeFunc) error {
	return r.writeFileAtomicFrom(dst, bytes.NewReader(data), nil, finalize)
}

// writeFileAtomicFrom is writeFileAtomic sourced from an io.Reader: it copies
// src into a hidden temp file through a small buffer (so an arbitrarily large
// body never lands in memory), runs the optional verify hook (e.g. a
// streamed-checksum check), applies finalize, fsyncs, then renames into place
// at dst. If verify fails the temp file is discarded and nothing is published.
func (r *Repo) writeFileAtomicFrom(dst string, src io.Reader, verify func() error, finalize finalizeFunc) error {
	if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(dst), ".tmp-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	defer func() {
		tmp.Close()
		os.Remove(tmpName) // no-op if already renamed
	}()
	if _, err := io.Copy(tmp, src); err != nil {
		return wrapENOSPC(err)
	}
	// Verify (e.g. checksum) once the full body is written, before any mode
	// bits (such as setuid) are applied and before the object is made visible
	// under its content-addressed name.
	if verify != nil {
		if err := verify(); err != nil {
			return err
		}
	}
	if finalize != nil {
		if err := finalize(tmp, tmpName); err != nil {
			return err
		}
	}
	// fsync the data and metadata before the rename so a power failure cannot
	// leave a renamed but empty/torn object in the content-addressed store.
	if err := tmp.Sync(); err != nil {
		return wrapENOSPC(err)
	}
	if err := tmp.Close(); err != nil {
		return wrapENOSPC(err)
	}
	if err := wrapENOSPC(os.Rename(tmpName, dst)); err != nil {
		return err
	}
	// fsync the parent directory so the rename itself survives a power failure.
	return syncDir(filepath.Dir(dst))
}

// setZeroMtime sets a content object's mtime to 0 (OSTREE_TIMESTAMP), leaving
// its atime alone, as libostree does for every bare mode: checkouts hardlink
// the objects, and tools that compare mtimes (e.g. guile, Python's .pyc
// check) then see the same value on every build.
func setZeroMtime(path string) error {
	ts := []unix.Timespec{{Nsec: unix.UTIME_OMIT}, {Sec: 0, Nsec: 0}}
	if err := unix.UtimesNanoAt(unix.AT_FDCWD, path, ts, 0); err != nil {
		return fmt.Errorf("set mtime: %w", err)
	}
	return nil
}

// syncDir flushes a directory entry change (e.g. a rename into it) to disk.
func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

// writeMetadataObject writes a commit/dirtree/dirmeta object verbatim after
// verifying its checksum equals sha256(raw bytes). ext is "commit", "dirtree",
// "dirmeta" or "commitmeta".
func (r *Repo) writeMetadataObject(csum, ext string, raw []byte) error {
	if ext != "commitmeta" { // detached metadata is not content-addressed by its own bytes
		if got := hex.EncodeToString(sha256Sum(raw)); got != csum {
			return fmt.Errorf("%s object %s: checksum mismatch (got %s)", ext, csum, got)
		}
	}
	return r.writeFileAtomic(r.objectPath(csum, ext), raw, chmodOnly(0o644))
}

// writeContentObject converts a parsed content object into a loose object in the
// destination repo's mode, after verifying its checksum:
//
//   - bare: the file as it is checked out, with its real owner, mode (setuid
//     and setgid included) and xattrs; a symlink is a real symlink with its
//     owner and xattrs.
//   - bare-user: regular file body (or symlink target + trailing NUL), with the
//     (uuua(ayay)) file metadata stored in the user.ostreemeta xattr.
//   - bare-user-only: a regular file whose physical mode is the canonical mode
//     and no xattr, or a real on-disk symlink. uid/gid and xattrs are dropped
//     (the format cannot store them); only the mode must be representable
//     (fit 0775), else an error is returned.
//
// In every mode a regular file's mtime is 0, as libostree sets it.
func (r *Repo) writeContentObject(csum string, h fileHeader, content []byte) error {
	if got := contentObjectID(h, content); got != csum {
		return fmt.Errorf("content object %s: checksum mismatch (got %s)", csum, got)
	}
	body := content
	if h.isSymlink() {
		if r.repoMode() != modeBareUser {
			return r.writeSymlinkObject(csum, h)
		}
		body = append([]byte(h.symlink), 0) // bare-user: target + trailing NUL
	}
	finalize, err := r.contentFinalizer(csum, h)
	if err != nil {
		return err
	}
	return r.writeFileAtomic(r.objectPath(csum, "file"), body, finalize)
}

// writeContentObjectStream is a streaming variant of writeContentObject for a
// regular-file content object: it copies the uncompressed body from body into
// the destination .file through a small buffer (never holding the whole object
// in memory), verifying the content-object checksum on the fly. Symlinks (whose
// body lives in the header, not the stream) must go through writeContentObject.
func (r *Repo) writeContentObjectStream(csum string, h fileHeader, body io.Reader) error {
	if h.isSymlink() {
		return fmt.Errorf("writeContentObjectStream: %s is a symlink", csum)
	}
	finalize, err := r.contentFinalizer(csum, h)
	if err != nil {
		return err
	}
	// Hash the header + streamed body so the checksum is verified without a second
	// pass over the content.
	sum := newContentHasher(h)
	verify := func() error {
		if got := hex.EncodeToString(sum.Sum(nil)); got != csum {
			return fmt.Errorf("content object %s: checksum mismatch (got %s)", csum, got)
		}
		return nil
	}
	return r.writeFileAtomicFrom(r.objectPath(csum, "file"), io.TeeReader(body, sum), verify, finalize)
}

// contentFinalizer returns the finalizeFunc that gives a content object stored
// as a regular file the on-disk metadata of the repo's mode (see
// writeContentObject), then sets its mtime to 0.
func (r *Repo) contentFinalizer(csum string, h fileHeader) (finalizeFunc, error) {
	var apply finalizeFunc
	switch r.repoMode() {
	case modeBare:
		apply = bareFinalizer(h)
	case modeBareUserOnly:
		if err := validateBareUserOnly(csum, h); err != nil {
			return nil, err
		}
		// Physical mode carries the permission bits; no xattr in bare-user-only.
		apply = chmodOnly(h.mode & 0o777)
	default: // bare-user
		meta := gvariant.EncodeFileMeta(h.uid, h.gid, h.mode, h.xattrs)
		apply = func(f *os.File, _ string) error {
			if err := unix.Fchmod(int(f.Fd()), 0o644); err != nil {
				return err
			}
			if err := unix.Fsetxattr(int(f.Fd()), xattrOstreeMeta, meta, 0); err != nil {
				return fmt.Errorf("set %s: %w", xattrOstreeMeta, err)
			}
			return nil
		}
	}
	return func(f *os.File, path string) error {
		if err := apply(f, path); err != nil {
			return err
		}
		return setZeroMtime(path)
	}, nil
}

// validateBareUserOnly rejects content a bare-user-only repo cannot represent in
// its mode bits: setuid/setgid/sticky or world-write (anything outside 0775).
// This mirrors libostree's _ostree_validate_bareuseronly_mode, which validates
// ONLY the mode. uid/gid and xattrs are not checked here: bare-user-only cannot
// store them, so (like libostree) the writer simply drops them — published
// rootfs content commonly has non-zero uid/gid, and libostree pulls it fine.
func validateBareUserOnly(csum string, h fileHeader) error {
	if bits := h.mode & 0o7777 &^ 0o775; bits != 0 {
		return fmt.Errorf("content object %s: bare-user-only invalid mode %#o (forbidden bits %#o)", csum, h.mode&0o7777, bits)
	}
	return nil
}

// commitPartialPath returns the repo path of a commit's partial marker.
func (r *Repo) commitPartialPath(commit string) string {
	return filepath.Join(r.path, "state", commit+".commitpartial")
}

// markCommitPartial creates (partial=true) or removes (partial=false) the
// state/<commit>.commitpartial marker. The marker signals that not all of the
// commit's objects are present yet, enabling a safe resume. Both changes are
// made durable: a marker lost in a power cut would leave an incomplete commit
// that looks complete, and libostree would then deploy it.
func (r *Repo) markCommitPartial(commit string, partial bool) error {
	p := r.commitPartialPath(commit)
	if partial {
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			return err
		}
		f, err := os.OpenFile(p, os.O_CREATE|os.O_WRONLY, 0o644)
		if err != nil {
			return err
		}
		if err := f.Sync(); err != nil {
			f.Close()
			return wrapENOSPC(err)
		}
		if err := f.Close(); err != nil {
			return err
		}
		return syncDir(filepath.Dir(p))
	}
	if err := os.Remove(p); err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	return syncDir(filepath.Dir(p))
}

// isCommitPartial reports whether the commit is marked partial.
func (r *Repo) isCommitPartial(commit string) bool {
	_, err := os.Stat(r.commitPartialPath(commit))
	return err == nil
}

// writeRef writes refs/heads/<ref> with the commit checksum, atomically: the
// new content goes to a temp file under tmp/, which is fsynced and renamed
// over the ref, so a power cut leaves either the old or the new commit, and no
// stray temp file among the refs.
func (r *Repo) writeRef(ref, commit string) error {
	p := filepath.Join(r.path, "refs", "heads", filepath.FromSlash(ref))
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		return err
	}
	tmpDir := filepath.Join(r.path, "tmp")
	if err := os.MkdirAll(tmpDir, 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(tmpDir, "ref-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	defer func() {
		tmp.Close()
		os.Remove(tmpName) // no-op once renamed
	}()
	if _, err := tmp.WriteString(commit + "\n"); err != nil {
		return wrapENOSPC(err)
	}
	if err := tmp.Chmod(0o644); err != nil {
		return err
	}
	if err := tmp.Sync(); err != nil {
		return wrapENOSPC(err)
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpName, p); err != nil {
		return err
	}
	return syncDir(filepath.Dir(p))
}

func sha256Sum(b []byte) []byte {
	s := sha256.Sum256(b)
	return s[:]
}
