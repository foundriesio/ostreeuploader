//go:build linux

package ostree

import (
	"fmt"
	"os"
	"path/filepath"

	"golang.org/x/sys/unix"
)

// bareFinalizer gives a regular-file object in a bare repo the file's real
// metadata, in libostree's order: chown first, because it clears setuid,
// setgid and security.capability; then the full mode; then each xattr, such
// as security.selinux, security.ima or security.capability.
func bareFinalizer(h fileHeader) finalizeFunc {
	return func(f *os.File, _ string) error {
		fd := int(f.Fd())
		if err := unix.Fchown(fd, int(h.uid), int(h.gid)); err != nil {
			return fmt.Errorf("chown: %w", err)
		}
		if err := unix.Fchmod(fd, h.mode&0o7777); err != nil {
			return fmt.Errorf("chmod: %w", err)
		}
		for _, x := range h.xattrs {
			if err := unix.Fsetxattr(fd, string(x.Name), x.Value, 0); err != nil {
				return fmt.Errorf("set xattr %s: %w", x.Name, err)
			}
		}
		return nil
	}
}

// writeSymlinkObject writes a symlink content object as a real symlink, for
// the bare and bare-user-only modes. In a bare repo the link also gets its
// owner and xattrs; bare-user-only stores neither. As in libostree, a symlink's
// mtime is left alone.
func (r *Repo) writeSymlinkObject(csum string, h fileHeader) error {
	dst := r.objectPath(csum, "file")
	if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
		return err
	}
	// Symlink atomically via a temp name + rename.
	tmp := dst + ".tmp"
	_ = os.Remove(tmp)
	if err := os.Symlink(h.symlink, tmp); err != nil {
		return wrapENOSPC(err)
	}
	if r.repoMode() == modeBare {
		if err := setSymlinkMeta(tmp, h); err != nil {
			os.Remove(tmp)
			return fmt.Errorf("content object %s: %w", csum, err)
		}
	}
	if err := os.Rename(tmp, dst); err != nil {
		os.Remove(tmp)
		return wrapENOSPC(err)
	}
	// fsync the parent directory so the symlink rename survives a power failure.
	return syncDir(filepath.Dir(dst))
}

// setSymlinkMeta sets a symlink's own owner and xattrs, not its target's.
func setSymlinkMeta(path string, h fileHeader) error {
	if err := unix.Lchown(path, int(h.uid), int(h.gid)); err != nil {
		return fmt.Errorf("lchown: %w", err)
	}
	for _, x := range h.xattrs {
		if err := unix.Lsetxattr(path, string(x.Name), x.Value, 0); err != nil {
			return fmt.Errorf("set xattr %s: %w", x.Name, err)
		}
	}
	return nil
}
