//go:build linux

package daemonapi

import (
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"testing"
)

// fakeProc writes a /proc-like tree: pid -> (parent, children file).
func fakeProc(t *testing.T, dir string, pid, ppid int, children string) {
	t.Helper()
	task := filepath.Join(dir, strconv.Itoa(pid), "task", strconv.Itoa(pid))
	if err := os.MkdirAll(task, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(task, "children"), []byte(children), 0o644); err != nil {
		t.Fatal(err)
	}
	stat := strconv.Itoa(pid) + " (py (x)) S " + strconv.Itoa(ppid) + " 1 1 0"
	if err := os.WriteFile(filepath.Join(dir, strconv.Itoa(pid), "stat"), []byte(stat), 0o644); err != nil {
		t.Fatal(err)
	}
}

// L8: a children file that misses a live child for one sample does not drop
// that subtree from the peak-memory walk.
func TestFix2_L8_StickyProcessTree(t *testing.T) {
	setup := func(t *testing.T) (string, map[int32]bool) {
		dir := t.TempDir()
		fakeProc(t, dir, 100, 1, "101")
		fakeProc(t, dir, 101, 100, "102")
		fakeProc(t, dir, 102, 101, "")
		first := descendantsSticky(dir, 100, nil)
		slices.Sort(first)
		if !slices.Equal(first, []int32{100, 101, 102}) {
			t.Fatalf("first walk %v", first)
		}
		prev := map[int32]bool{100: true, 101: true, 102: true}
		fakeProc(t, dir, 101, 100, "") // the children file misses 102 this time
		return dir, prev
	}
	t.Run("live child missing from the file is kept (finding)", func(t *testing.T) {
		dir, prev := setup(t)
		if got := descendantsSticky(dir, 100, prev); !slices.Contains(got, 102) {
			t.Fatalf("walk %v lost live child 102", got)
		}
	})
	t.Run("exited child is dropped (opposite)", func(t *testing.T) {
		dir, prev := setup(t)
		os.RemoveAll(filepath.Join(dir, "102"))
		if got := descendantsSticky(dir, 100, prev); slices.Contains(got, 102) {
			t.Fatalf("walk %v kept exited 102", got)
		}
	})
	t.Run("pid reused under another parent is dropped (opposite)", func(t *testing.T) {
		dir, prev := setup(t)
		fakeProc(t, dir, 102, 1, "")
		if got := descendantsSticky(dir, 100, prev); slices.Contains(got, 102) {
			t.Fatalf("walk %v took a reused pid", got)
		}
	})
}
