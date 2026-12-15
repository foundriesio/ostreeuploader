//go:build linux

package ostree

import (
	"bytes"
	"context"
	"encoding/binary"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"syscall"
	"testing"

	"golang.org/x/sys/unix"
)

// The tests in this file write bare repos, which store each file's real owner,
// mode and security.* xattrs, so they need root (and CAP_SYS_ADMIN for the
// xattrs). Run them with `make test-root`, which uses a privileged container.

func requireRoot(t *testing.T) {
	t.Helper()
	requireOstree(t)
	if os.Geteuid() != 0 {
		t.Skip("needs root; run with `make test-root`")
	}
}

// capNetBindService is a VFS_CAP_REVISION_2 security.capability value granting
// CAP_NET_BIND_SERVICE (bit 10) in the permitted set.
func capNetBindService() []byte {
	v := make([]byte, 20)
	binary.LittleEndian.PutUint32(v[0:4], 0x02000000) // VFS_CAP_REVISION_2
	binary.LittleEndian.PutUint32(v[4:8], 1<<10)      // permitted[0]
	return v
}

const testLabel = "system_u:object_r:bin_t:s0\x00"

// writeBareTree fills dir with content that only a bare repo can represent:
// non-root owners, setuid and setgid binaries, and security.* and user.*
// xattrs, including on a symlink. version varies the content between commits.
func writeBareTree(t *testing.T, dir, version string) {
	t.Helper()
	for _, d := range []string{"usr/bin", "usr/lib", "usr/share", "etc"} {
		mustMkdir(t, filepath.Join(dir, d))
	}
	file := func(rel string, data []byte, mode os.FileMode, uid, gid int) string {
		p := filepath.Join(dir, rel)
		if err := os.WriteFile(p, data, 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Chown(p, uid, gid); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(p, mode); err != nil {
			t.Fatal(err)
		}
		return p
	}
	setx := func(p, name string, val []byte) {
		if err := unix.Lsetxattr(p, name, val, 0); err != nil {
			t.Fatalf("set %s on %s: %v", name, p, err)
		}
	}
	file("usr/bin/plain", []byte("plain "+version+"\n"), 0o755, 0, 0)
	file("usr/bin/suid", []byte("suid "+version+"\n"), 0o755|os.ModeSetuid, 0, 0)
	file("usr/bin/sgid", []byte("sgid\n"), 0o755|os.ModeSetgid, 0, 5)
	file("usr/share/owned", []byte("owned\n"), 0o640, 1001, 1002)
	file("usr/share/empty", nil, 0o644, 0, 0)
	setx(file("usr/lib/cap", []byte("cap\n"), 0o755, 0, 0), "security.capability", capNetBindService())
	labeled := file("usr/lib/labeled", []byte("labeled\n"), 0o644, 0, 0)
	setx(labeled, "security.selinux", []byte(testLabel))
	setx(labeled, "user.note", []byte(version))

	link := filepath.Join(dir, "etc", "link")
	if err := os.Symlink("../usr/bin/plain", link); err != nil {
		t.Fatal(err)
	}
	if err := os.Lchown(link, 0, 0); err != nil {
		t.Fatal(err)
	}
	setx(link, "security.selinux", []byte(testLabel))
}

// makeBareSourceRepo builds an archive repo with two commits of writeBareTree
// content; the second adds a 2 MB random file, and the from->to static delta
// ships it as a fallback object.
func makeBareSourceRepo(t *testing.T) (repo, from, to string) {
	t.Helper()
	dir := t.TempDir()
	repo = filepath.Join(dir, "repo")
	run(t, "ostree", "--repo="+repo, "init", "--mode=archive")

	commit := func(version string, extra func(tree string)) string {
		tree := filepath.Join(dir, "tree-"+version)
		writeBareTree(t, tree, version)
		if extra != nil {
			extra(tree)
		}
		return strings.TrimSpace(run(t, "ostree", "--repo="+repo, "commit",
			"--branch=main", "--tree=dir="+tree))
	}
	from = commit("v1", nil)
	to = commit("v2", func(tree string) {
		writeRandom(t, filepath.Join(tree, "usr", "lib", "big"), 2_000_000)
	})
	run(t, "ostree", "--repo="+repo, "static-delta", "generate",
		"--min-fallback-size=1", "--from="+from, "--to="+to)
	return repo, from, to
}

// pullReference pulls commit from src into a bare repo with libostree.
func pullReference(t *testing.T, src, commit string) string {
	t.Helper()
	ref := filepath.Join(t.TempDir(), "ref")
	run(t, "ostree", "--repo="+ref, "init", "--mode=bare")
	run(t, "ostree", "--repo="+ref, "pull-local", src, commit)
	return ref
}

// objectInfo is what a bare repo records about one loose object.
type objectInfo struct {
	mode     uint32 // full st_mode: type and permission bits
	uid, gid uint32
	size     int64
	mtime    int64 // compared for regular-file content objects only
	data     string
	xattrs   string
}

func readObjectInfo(t *testing.T, path string) objectInfo {
	t.Helper()
	var st unix.Stat_t
	if err := unix.Lstat(path, &st); err != nil {
		t.Fatal(err)
	}
	info := objectInfo{mode: st.Mode, uid: st.Uid, gid: st.Gid, size: st.Size}
	// libostree sets a content object's mtime to 0, but leaves a symlink's
	// (its creation time) and a metadata object's alone.
	if strings.HasSuffix(path, ".file") && st.Mode&syscall.S_IFMT == syscall.S_IFREG {
		info.mtime = st.Mtim.Sec
	}
	if st.Mode&syscall.S_IFMT == syscall.S_IFLNK {
		target, err := os.Readlink(path)
		if err != nil {
			t.Fatal(err)
		}
		info.data = "-> " + target
	} else {
		b, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		info.data = string(b)
	}
	info.xattrs = readXattrs(t, path)
	return info
}

// readXattrs returns every xattr of path (not following a symlink) as sorted
// name=value lines.
func readXattrs(t *testing.T, path string) string {
	t.Helper()
	buf := make([]byte, 4096)
	n, err := unix.Llistxattr(path, buf)
	if err != nil {
		t.Fatal(err)
	}
	var lines []string
	for _, name := range strings.Split(string(buf[:n]), "\x00") {
		if name == "" {
			continue
		}
		val := make([]byte, 4096)
		m, err := unix.Lgetxattr(path, name, val)
		if err != nil {
			t.Fatal(err)
		}
		lines = append(lines, name+"="+string(val[:m]))
	}
	sort.Strings(lines)
	return strings.Join(lines, "\n")
}

// listObjects returns the paths, relative to objects/, of every loose object.
func listObjects(t *testing.T, repo string) []string {
	t.Helper()
	root := filepath.Join(repo, "objects")
	var out []string
	err := filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		rel, _ := filepath.Rel(root, p)
		out = append(out, rel)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	sort.Strings(out)
	return out
}

// compareBareRepos fails the test unless got holds exactly the loose objects of
// want, each with the same type, mode, owner, size, content and xattrs, and the
// same mtime for content objects.
func compareBareRepos(t *testing.T, want, got string) {
	t.Helper()
	wantObjs, gotObjs := listObjects(t, want), listObjects(t, got)
	if strings.Join(wantObjs, "\n") != strings.Join(gotObjs, "\n") {
		t.Fatalf("object sets differ:\n--- libostree ---\n%s\n--- ours ---\n%s",
			strings.Join(wantObjs, "\n"), strings.Join(gotObjs, "\n"))
	}
	for _, rel := range wantObjs {
		w := readObjectInfo(t, filepath.Join(want, "objects", rel))
		g := readObjectInfo(t, filepath.Join(got, "objects", rel))
		if w != g {
			t.Errorf("%s differs:\n libostree: %+v\n ours:      %+v", rel, w, g)
		}
	}
}

func fsckOK(t *testing.T, repo string) {
	t.Helper()
	if out := run(t, "ostree", "--repo="+repo, "fsck"); !strings.Contains(out, "no errors found") {
		t.Errorf("fsck failed:\n%s", out)
	}
}

// TestPullBareMatchesOstree pulls a commit into a bare repo, and checks that
// every object matches what libostree writes for the same commit.
func TestPullBareMatchesOstree(t *testing.T) {
	requireRoot(t)
	src, _, to := makeBareSourceRepo(t)
	srv := httptest.NewServer(http.FileServer(http.Dir(src)))
	defer srv.Close()

	dest := filepath.Join(t.TempDir(), "dest")
	r := OpenRepo(dest).WithMode(modeBare)
	if _, err := r.Pull(context.Background(), PullOptions{Remote: RemoteConfig{BaseURL: srv.URL}, Commit: to}); err != nil {
		t.Fatal(err)
	}
	fsckOK(t, dest)
	compareBareRepos(t, pullReference(t, src, to), dest)
}

// TestPullBareDeltaMatchesOstree updates a bare repo through a static delta
// with a fallback object, and checks the result against libostree.
func TestPullBareDeltaMatchesOstree(t *testing.T) {
	requireRoot(t)
	src, from, to := makeBareSourceRepo(t)
	srv := httptest.NewServer(http.FileServer(http.Dir(src)))
	defer srv.Close()

	dest := filepath.Join(t.TempDir(), "dest")
	r := OpenRepo(dest).WithMode(modeBare)
	ctx := context.Background()
	if _, err := r.Pull(ctx, PullOptions{Remote: RemoteConfig{BaseURL: srv.URL}, Commit: from}); err != nil {
		t.Fatal(err)
	}
	res, err := r.Pull(ctx, PullOptions{Remote: RemoteConfig{BaseURL: srv.URL}, Commit: to, From: from})
	if err != nil {
		t.Fatal(err)
	}
	if !res.UsedDelta {
		t.Fatalf("expected the delta path, got %+v", res)
	}
	fsckOK(t, dest)

	ref := filepath.Join(t.TempDir(), "ref")
	run(t, "ostree", "--repo="+ref, "init", "--mode=bare")
	run(t, "ostree", "--repo="+ref, "pull-local", src, from)
	run(t, "ostree", "--repo="+ref, "pull-local", src, to)
	compareBareRepos(t, ref, dest)
}

// TestBareCheckoutKeepsMetadata checks out the pulled commit with libostree and
// checks that the setuid bit, owner and capability reach the checked-out tree.
func TestBareCheckoutKeepsMetadata(t *testing.T) {
	requireRoot(t)
	src, _, to := makeBareSourceRepo(t)
	srv := httptest.NewServer(http.FileServer(http.Dir(src)))
	defer srv.Close()

	dest := filepath.Join(t.TempDir(), "dest")
	r := OpenRepo(dest).WithMode(modeBare)
	if _, err := r.Pull(context.Background(), PullOptions{Remote: RemoteConfig{BaseURL: srv.URL}, Commit: to}); err != nil {
		t.Fatal(err)
	}
	co := filepath.Join(t.TempDir(), "co")
	run(t, "ostree", "--repo="+dest, "checkout", to, co)

	fi, err := os.Stat(filepath.Join(co, "usr", "bin", "suid"))
	if err != nil {
		t.Fatal(err)
	}
	if fi.Mode()&os.ModeSetuid == 0 {
		t.Errorf("usr/bin/suid lost setuid: %v", fi.Mode())
	}
	var st unix.Stat_t
	if err := unix.Stat(filepath.Join(co, "usr", "share", "owned"), &st); err != nil {
		t.Fatal(err)
	}
	if st.Uid != 1001 || st.Gid != 1002 {
		t.Errorf("usr/share/owned owner = %d:%d, want 1001:1002", st.Uid, st.Gid)
	}
	val := make([]byte, 64)
	n, err := unix.Getxattr(filepath.Join(co, "usr", "lib", "cap"), "security.capability", val)
	if err != nil || !bytes.Equal(val[:n], capNetBindService()) {
		t.Errorf("usr/lib/cap capability = %x, %v", val[:n], err)
	}
}

// TestCheckWritable checks that a bare repo is refused when not root, and
// that a mode this package cannot write is refused instead of being filled
// with the bare-user layout.
func TestCheckWritable(t *testing.T) {
	dir := t.TempDir()
	for mode, wantErr := range map[string]bool{
		modeBareUser:        false,
		modeBareUserOnly:    false,
		modeBare:            os.Geteuid() != 0,
		"archive":           true,
		"bare-split-xattrs": true,
	} {
		p := filepath.Join(dir, mode)
		mustMkdir(t, p)
		os.WriteFile(filepath.Join(p, "config"), []byte("[core]\nrepo_version=1\nmode="+mode+"\n"), 0o644)
		err := OpenRepo(p).checkWritable()
		if (err != nil) != wantErr {
			t.Errorf("mode %s: checkWritable() = %v, want error %v", mode, err, wantErr)
		}
	}
}

// TestBareSysrootDeploy pulls a bootable commit into a sysroot's bare repo and
// deploys it with `ostree admin deploy`, the way fioup will. The deployment is
// hardlinked to the repo's objects, so their owner, mode and xattrs must reach
// the deployed tree.
func TestBareSysrootDeploy(t *testing.T) {
	requireRoot(t)
	dir := t.TempDir()
	src := filepath.Join(dir, "src")
	tree := filepath.Join(dir, "tree")
	run(t, "ostree", "--repo="+src, "init", "--mode=archive")
	writeBareTree(t, tree, "v1")
	// A deployable tree keeps its config in /usr/etc and has a kernel.
	if err := os.Rename(filepath.Join(tree, "etc"), filepath.Join(tree, "usr", "etc")); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(tree, "usr", "etc", "os-release"), []byte("ID=lmp\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	mustMkdir(t, filepath.Join(tree, "usr", "lib", "modules", "6.1.0"))
	if err := os.WriteFile(filepath.Join(tree, "usr", "lib", "modules", "6.1.0", "vmlinuz"), []byte("kernel"), 0o644); err != nil {
		t.Fatal(err)
	}
	commit := strings.TrimSpace(run(t, "ostree", "--repo="+src, "commit", "--branch=lmp", "--tree=dir="+tree))
	srv := httptest.NewServer(http.FileServer(http.Dir(src)))
	defer srv.Close()

	sysroot := filepath.Join(dir, "sysroot")
	mustMkdir(t, sysroot)
	run(t, "ostree", "admin", "init-fs", sysroot)
	run(t, "ostree", "admin", "os-init", "--sysroot="+sysroot, "lmp")
	r := OpenRepo(filepath.Join(sysroot, "ostree", "repo"))
	if mode := r.repoMode(); mode != modeBare {
		t.Fatalf("sysroot repo mode = %q, want bare", mode)
	}
	if _, err := r.Pull(context.Background(), PullOptions{Remote: RemoteConfig{BaseURL: srv.URL}, Commit: commit}); err != nil {
		t.Fatal(err)
	}
	fsckOK(t, r.Path())
	// The deployment root is immutable; undeploy it so the temp dir can go.
	t.Cleanup(func() {
		exec.Command("ostree", "admin", "undeploy", "--sysroot="+sysroot, "0").Run()
	})
	run(t, "ostree", "admin", "deploy", "--sysroot="+sysroot, "--os=lmp", commit)

	status := run(t, "ostree", "admin", "status", "--sysroot="+sysroot)
	if !strings.Contains(status, "lmp "+commit+".0") {
		t.Fatalf("deployment not listed:\n%s", status)
	}
	deploy := filepath.Join(sysroot, "ostree", "deploy", "lmp", "deploy", commit+".0")
	fi, err := os.Stat(filepath.Join(deploy, "usr", "bin", "suid"))
	if err != nil {
		t.Fatal(err)
	}
	if fi.Mode()&os.ModeSetuid == 0 {
		t.Errorf("deployed usr/bin/suid lost setuid: %v", fi.Mode())
	}
	var st unix.Stat_t
	if err := unix.Stat(filepath.Join(deploy, "usr", "share", "owned"), &st); err != nil {
		t.Fatal(err)
	}
	if st.Uid != 1001 || st.Gid != 1002 {
		t.Errorf("deployed usr/share/owned owner = %d:%d, want 1001:1002", st.Uid, st.Gid)
	}
	val := make([]byte, 64)
	n, err := unix.Getxattr(filepath.Join(deploy, "usr", "lib", "cap"), "security.capability", val)
	if err != nil || !bytes.Equal(val[:n], capNetBindService()) {
		t.Errorf("deployed usr/lib/cap capability = %x, %v", val[:n], err)
	}
	// /etc is the 3-way merge of the deployment's /usr/etc.
	if target, err := os.Readlink(filepath.Join(deploy, "etc", "link")); err != nil || target != "../usr/bin/plain" {
		t.Errorf("deployed etc/link = %q, %v", target, err)
	}
}
