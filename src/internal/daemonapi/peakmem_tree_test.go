//go:build linux

package daemonapi

import (
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"testing"
	"time"
)

// treeMem's process tree. It used gopsutil's Children(), which reads every
// /proc/<n>/stat on the machine once per process in the job's tree, twice a
// second: on the 1-CPU submitter of the emulated lab that was most of the
// daemon's CPU while a job ran (docs/benchmarks/run-overhead.md).

// scanTree is the reference: descendants from one full ppid scan of /proc.
func scanTree(t *testing.T, root int32) []int32 {
	t.Helper()
	byParent := parentMap("/proc")
	out := []int32{}
	stack := []int32{root}
	for len(stack) > 0 {
		p := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		out = append(out, p)
		stack = append(stack, byParent[p]...)
	}
	slices.Sort(out)
	return out
}

func startTree(t *testing.T, script string, want int) int32 {
	t.Helper()
	cmd := exec.Command("sh", "-c", script)
	if err := cmd.Start(); err != nil {
		t.Skipf("cannot start process: %v", err)
	}
	t.Cleanup(func() { _ = cmd.Process.Kill(); _ = cmd.Wait() })
	root := int32(cmd.Process.Pid)
	deadline := time.Now().Add(3 * time.Second)
	for len(scanTree(t, root)) < want && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	return root
}

func sorted(p []int32) []int32 { q := slices.Clone(p); slices.Sort(q); return q }

func writeFakeProc(t *testing.T, dir string, pid, ppid int, children *string) {
	t.Helper()
	pd := filepath.Join(dir, strconv.Itoa(pid))
	task := filepath.Join(pd, "task", strconv.Itoa(pid))
	if err := os.MkdirAll(task, 0o755); err != nil {
		t.Fatal(err)
	}
	stat := strconv.Itoa(pid) + " (py thon) S " + strconv.Itoa(ppid) + " 1 1 0 -1\n"
	if err := os.WriteFile(filepath.Join(pd, "stat"), []byte(stat), 0o644); err != nil {
		t.Fatal(err)
	}
	if children != nil {
		if err := os.WriteFile(filepath.Join(task, "children"), []byte(*children), 0o644); err != nil {
			t.Fatal(err)
		}
	}
}

func TestTreeDescendantsCaseTable(t *testing.T) {
	t.Run("P1 shell with two children", func(t *testing.T) {
		root := startTree(t, "sleep 30 & sleep 30 & wait", 3)
		got, want := sorted(descendants(root)), scanTree(t, root)
		if len(want) != 3 || !slices.Equal(got, want) {
			t.Errorf("descendants = %v, want %v (3 processes)", got, want)
		}
	})
	t.Run("P2 grandchildren included", func(t *testing.T) {
		root := startTree(t, "sh -c 'sleep 30 & wait' & wait", 3)
		got, want := sorted(descendants(root)), scanTree(t, root)
		if len(want) < 3 || !slices.Equal(got, want) {
			t.Errorf("descendants = %v, want %v", got, want)
		}
	})
	t.Run("P3 exited root: just the root, no children", func(t *testing.T) {
		cmd := exec.Command("true")
		if err := cmd.Run(); err != nil {
			t.Skipf("cannot run true: %v", err)
		}
		pid := int32(cmd.Process.Pid)
		if got := descendants(pid); !slices.Equal(got, []int32{pid}) {
			t.Errorf("descendants(exited %d) = %v, want just the root", pid, got)
		}
	})
	t.Run("P4 kernel without children files: one /proc scan", func(t *testing.T) {
		dir := t.TempDir()
		writeFakeProc(t, dir, 10, 1, nil)
		writeFakeProc(t, dir, 11, 10, nil)
		writeFakeProc(t, dir, 12, 11, nil)
		writeFakeProc(t, dir, 13, 1, nil) // not in the tree
		if got := sorted(descendantsIn(dir, 10)); !slices.Equal(got, []int32{10, 11, 12}) {
			t.Errorf("descendantsIn(fallback) = %v, want [10 11 12]", got)
		}
	})
	t.Run("P5 children files are used, not a /proc scan", func(t *testing.T) {
		dir := t.TempDir()
		c10, c11, none := "11 ", "12", ""
		// The stat files name no parents (ppid 1): a scan would find nothing.
		writeFakeProc(t, dir, 10, 1, &c10)
		writeFakeProc(t, dir, 11, 1, &c11)
		writeFakeProc(t, dir, 12, 1, &none)
		if got := sorted(descendantsIn(dir, 10)); !slices.Equal(got, []int32{10, 11, 12}) {
			t.Errorf("descendantsIn(children files) = %v, want [10 11 12]", got)
		}
	})
}
