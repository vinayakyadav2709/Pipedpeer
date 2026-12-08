//go:build linux

package daemonapi

import (
	"bytes"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"

	"github.com/rs/zerolog/log"
	"github.com/shirou/gopsutil/v4/process"
)

// processPSS is the process's proportional set size in bytes, from
// /proc/<pid>/smaps_rollup: forked workers' shared pages count once.
func processPSS(p *process.Process) (int64, error) {
	maps, err := p.MemoryMaps(true)
	if err != nil {
		return 0, err
	}
	if maps == nil || len(*maps) == 0 {
		return 0, errors.New("smaps_rollup is empty")
	}
	return int64((*maps)[0].Pss) * 1024, nil
}

// descendants is rootPID and every process below it, read from /proc.
func descendants(rootPID int32) []int32 { return descendantsIn("/proc", rootPID) }

// treeOf is the job's process tree for one memory sample, keeping what the
// previous sample saw where it is still in the tree.
func treeOf(rootPID int32, prev map[int32]bool) []int32 {
	return descendantsSticky("/proc", rootPID, prev)
}

// descendantsSticky is descendantsIn plus every process of the previous
// sample that still exists with its parent in the tree now, and what lies
// below it. proc(5) calls a children file reliable only while the children
// are stopped or frozen, so a forking job could lose a subtree for one
// sample and undercount its peak (review L8). A pid reused by an unrelated
// process has another parent and is not taken.
func descendantsSticky(procDir string, rootPID int32, prev map[int32]bool) []int32 {
	out := descendantsIn(procDir, rootPID)
	in := make(map[int32]bool, len(out))
	for _, p := range out {
		in[p] = true
	}
	for changed := len(prev) > 0; changed; {
		changed = false
		for p := range prev {
			if in[p] {
				continue
			}
			if ppid, ok := ppidOf(procDir, p); ok && in[ppid] {
				for _, c := range descendantsIn(procDir, p) {
					if !in[c] {
						in[c] = true
						out = append(out, c)
					}
				}
				changed = true
			}
		}
	}
	return out
}

// ppidOf is pid's parent from its stat file; ok=false once it has exited.
func ppidOf(procDir string, pid int32) (int32, bool) {
	b, err := os.ReadFile(filepath.Join(procDir, strconv.Itoa(int(pid)), "stat"))
	if err != nil {
		return 0, false
	}
	return statPPID(b)
}

// statPPID parses "pid (comm) state ppid ...": comm may hold spaces and
// parentheses.
func statPPID(b []byte) (int32, bool) {
	i := bytes.LastIndexByte(b, ')')
	if i < 0 {
		return 0, false
	}
	f := strings.Fields(string(b[i+1:]))
	if len(f) < 2 {
		return 0, false
	}
	ppid, err := strconv.ParseInt(f[1], 10, 32)
	if err != nil {
		return 0, false
	}
	return int32(ppid), true
}

// noChildFiles is logged once: this kernel has no
// /proc/<pid>/task/<tid>/children, so each sample scans /proc instead.
var noChildFiles sync.Once

// descendantsIn walks the tree from each process's
// /proc/<pid>/task/<tid>/children, one small read per thread in the job. The
// gopsutil Children() it replaces read every /proc/<n>/stat on the machine for
// each process in the tree, twice a second: on a 1-CPU node that was most of
// the daemon's CPU while a job ran, and the job's lost time
// (docs/benchmarks/run-overhead.md). A kernel built without those files gets
// one /proc scan per sample.
func descendantsIn(procDir string, rootPID int32) []int32 {
	var byParent map[int32][]int32 // the fallback scan, built at most once
	childrenOf := func(pid int32) []int32 {
		if byParent == nil {
			if kids, ok := childFiles(procDir, pid); ok {
				return kids
			}
			noChildFiles.Do(func() {
				log.Warn().Str("proc", procDir).Msg("peak memory: kernel has no /proc/<pid>/task/<tid>/children; scanning /proc each sample")
			})
			byParent = parentMap(procDir)
		}
		return byParent[pid]
	}
	out := []int32{}
	seen := map[int32]bool{}
	stack := []int32{rootPID}
	for len(stack) > 0 {
		pid := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		if pid <= 0 || seen[pid] {
			continue
		}
		seen[pid] = true
		out = append(out, pid)
		stack = append(stack, childrenOf(pid)...)
	}
	return out
}

// childFiles reads pid's children from its threads' children files. ok is
// false only when the kernel lacks the files; a process that exited mid-walk
// simply has no children (ok, nil).
func childFiles(procDir string, pid int32) (kids []int32, ok bool) {
	taskDir := filepath.Join(procDir, strconv.Itoa(int(pid)), "task")
	tasks, err := os.ReadDir(taskDir)
	if err != nil {
		return nil, true // exited between the parent's read and this one
	}
	for _, t := range tasks {
		b, err := os.ReadFile(filepath.Join(taskDir, t.Name(), "children"))
		if err != nil {
			if _, serr := os.Stat(filepath.Join(taskDir, t.Name())); serr == nil && errors.Is(err, fs.ErrNotExist) {
				return nil, false // the thread is there, its children file is not
			}
			continue // the thread exited mid-walk
		}
		for _, f := range strings.Fields(string(b)) {
			if n, err := strconv.ParseInt(f, 10, 32); err == nil {
				kids = append(kids, int32(n))
			}
		}
	}
	return kids, true
}

// parentMap is every process's children from one pass over procDir's stat
// files. Processes that exit during the pass are skipped.
func parentMap(procDir string) map[int32][]int32 {
	m := map[int32][]int32{}
	ents, err := os.ReadDir(procDir)
	if err != nil {
		log.Warn().Err(err).Str("proc", procDir).Msg("peak memory: cannot list processes; counting the job's root only")
		return m
	}
	for _, e := range ents {
		pid, err := strconv.ParseInt(e.Name(), 10, 32)
		if err != nil {
			continue // not a process directory
		}
		b, err := os.ReadFile(filepath.Join(procDir, e.Name(), "stat"))
		if err != nil {
			continue // exited during the pass
		}
		if ppid, ok := statPPID(b); ok {
			m[ppid] = append(m[ppid], int32(pid))
		}
	}
	return m
}
