//go:build !linux

package daemonapi

import (
	"errors"

	"github.com/shirou/gopsutil/v4/process"
)

// processPSS has no source off Linux; the caller falls back to RSS.
func processPSS(*process.Process) (int64, error) {
	return 0, errors.New("PSS is read from /proc, which only Linux has")
}

// treeOf is the job's process tree for one memory sample (gopsutil walks
// it whole each time here; prev is unused).
func treeOf(rootPID int32, prev map[int32]bool) []int32 { return descendants(rootPID) }

// descendants is rootPID and every process below it, from gopsutil (no /proc
// here). A process that exits mid-walk is left out.
func descendants(rootPID int32) []int32 {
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
		p, err := process.NewProcess(pid)
		if err != nil {
			continue // exited between the walk and the read
		}
		if children, err := p.Children(); err == nil {
			for _, c := range children {
				stack = append(stack, c.Pid)
			}
		}
	}
	return out
}
