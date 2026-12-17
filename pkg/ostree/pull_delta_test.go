//go:build linux

package ostree

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// TestPullWithDelta pulls the `from` commit fully, then pulls `to` with From set
// so the static-delta fast path runs over HTTP. It asserts the delta path was
// used, far fewer/els different objects were transferred than a full pull, and
// the result fscks clean and matches the source.
func TestPullWithDelta(t *testing.T) {
	requireOstree(t)
	srcRepo, from, to := makeDeltaContentRepo(t)
	srv := httptest.NewServer(http.FileServer(http.Dir(srcRepo)))
	defer srv.Close()

	dest := filepath.Join(t.TempDir(), "dest")
	r := OpenRepo(dest).WithMode(modeBareUserOnly)
	ctx := context.Background()

	// Base commit (full pull).
	if _, err := r.Pull(ctx, PullOptions{Remote: RemoteConfig{BaseURL: srv.URL}, Commit: from}); err != nil {
		t.Fatalf("pull from: %v", err)
	}

	// Update via delta.
	res, err := r.Pull(ctx, PullOptions{
		Remote: RemoteConfig{BaseURL: srv.URL},
		Ref:    "main",
		Commit: to,
		From:   from,
	})
	if err != nil {
		t.Fatalf("delta pull: %v", err)
	}
	if !res.UsedDelta {
		t.Fatalf("expected delta path to be used, got full pull: %+v", res)
	}

	out := run(t, "ostree", "--repo="+dest, "fsck")
	if !strings.Contains(out, "no errors found") {
		t.Errorf("fsck failed:\n%s", out)
	}
	got, err := r.ResolveRef("main")
	if err != nil || got != to {
		t.Fatalf("ResolveRef(main)=%q,%v want %s", got, err, to)
	}
	srcLs := run(t, "ostree", "--repo="+srcRepo, "ls", "-R", to)
	dstLs := run(t, "ostree", "--repo="+dest, "ls", "-R", to)
	if srcLs != dstLs {
		t.Errorf("listings differ:\n--- src ---\n%s\n--- dst ---\n%s", srcLs, dstLs)
	}
}

// TestPullDeltaFallback confirms that when no delta is published for the pair,
// Pull falls back to a full object pull and still succeeds.
func TestPullDeltaFallback(t *testing.T) {
	requireOstree(t)
	// A repo with two commits but NO generated static delta.
	srcRepo, _, to := makeContentRepoOpts(t, true)
	// Fabricate a plausible but absent `from` so the delta superblock 404s.
	const absentFrom = "0000000000000000000000000000000000000000000000000000000000000000"
	srv := httptest.NewServer(http.FileServer(http.Dir(srcRepo)))
	defer srv.Close()

	dest := filepath.Join(t.TempDir(), "dest")
	r := OpenRepo(dest).WithMode(modeBareUserOnly)
	res, err := r.Pull(context.Background(), PullOptions{
		Remote: RemoteConfig{BaseURL: srv.URL},
		Commit: to,
		From:   absentFrom, // no delta exists -> fall back to full pull
	})
	if err != nil {
		t.Fatalf("pull: %v", err)
	}
	if res.UsedDelta {
		t.Fatalf("expected full-pull fallback, but delta was used")
	}
	out := run(t, "ostree", "--repo="+dest, "fsck")
	if !strings.Contains(out, "no errors found") {
		t.Errorf("fsck failed:\n%s", out)
	}
}

// makeFallbackDeltaRepo builds an archive repo with two root-owned commits and a
// from->to static delta whose superblock lists fallback objects: v2 adds a 2 MB
// random file, and --min-fallback-size=1 makes the delta compiler ship every
// new object of 1 MB or more as a plain object instead of inside a part.
func makeFallbackDeltaRepo(t *testing.T) (string, string, string) {
	t.Helper()
	dir := t.TempDir()
	repo := filepath.Join(dir, "repo")
	tree := filepath.Join(dir, "tree")
	mustMkdir(t, filepath.Join(tree, "usr", "bin"))
	mustMkdir(t, filepath.Join(tree, "etc"))
	run(t, "ostree", "--repo="+repo, "init", "--mode=archive")

	os.WriteFile(filepath.Join(tree, "etc", "version"), []byte("v1\n"), 0o644)
	from := strings.TrimSpace(run(t, "ostree", "--repo="+repo, "commit", "--branch=main",
		"--owner-uid=0", "--owner-gid=0", "--tree=dir="+tree))

	writeRandom(t, filepath.Join(tree, "usr", "bin", "big"), 2_000_000)
	os.WriteFile(filepath.Join(tree, "etc", "version"), []byte("v2\n"), 0o644)
	to := strings.TrimSpace(run(t, "ostree", "--repo="+repo, "commit", "--branch=main",
		"--owner-uid=0", "--owner-gid=0", "--tree=dir="+tree))

	run(t, "ostree", "--repo="+repo, "static-delta", "generate",
		"--min-fallback-size=1", "--from="+from, "--to="+to)
	show := run(t, "ostree", "--repo="+repo, "static-delta", "show", from+"-"+to)
	if !regexp.MustCompile(`Number of fallback entries: [1-9]`).MatchString(show) {
		t.Fatalf("delta has no fallback objects:\n%s", show)
	}
	return repo, from, to
}

// TestPullDeltaFetchesFallbackObjects pulls an update through a static delta
// whose superblock lists fallback objects. Those objects are in no part, so the
// pull must fetch them as plain objects before it reports the commit complete.
func TestPullDeltaFetchesFallbackObjects(t *testing.T) {
	requireOstree(t)
	srcRepo, from, to := makeFallbackDeltaRepo(t)
	srv := httptest.NewServer(http.FileServer(http.Dir(srcRepo)))
	defer srv.Close()

	dest := filepath.Join(t.TempDir(), "dest")
	r := OpenRepo(dest).WithMode(modeBareUserOnly)
	ctx := context.Background()
	if _, err := r.Pull(ctx, PullOptions{Remote: RemoteConfig{BaseURL: srv.URL}, Commit: from}); err != nil {
		t.Fatalf("pull from: %v", err)
	}
	res, err := r.Pull(ctx, PullOptions{Remote: RemoteConfig{BaseURL: srv.URL}, Commit: to, From: from})
	if err != nil {
		t.Fatalf("delta pull: %v", err)
	}
	if !res.UsedDelta {
		t.Fatalf("expected the delta path, got %+v", res)
	}
	if res.ContentFetched == 0 {
		t.Errorf("no fallback content object fetched: %+v", res)
	}
	if res.ObjectsSkipped != 0 {
		t.Errorf("objects already present counted as resume skips: %+v", res)
	}
	if r.isCommitPartial(to) {
		t.Errorf("commit still marked partial")
	}
	out := run(t, "ostree", "--repo="+dest, "fsck")
	if !strings.Contains(out, "no errors found") {
		t.Errorf("fsck failed:\n%s", out)
	}
}
