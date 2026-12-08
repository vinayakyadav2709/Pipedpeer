//go:build !linux

package daemonapi

import "time"

// threadCPU is not read outside Linux: the calibration's busy label then
// comes from the CPU reading before it only.
func threadCPU() (time.Duration, bool) { return 0, false }
