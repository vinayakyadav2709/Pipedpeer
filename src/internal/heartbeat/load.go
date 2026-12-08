package heartbeat

import (
	"math"
	"runtime"
	"sync"
	"time"

	"github.com/rs/zerolog/log"

	"github.com/pipedpeer/pipedpeer/internal/cgroups"
	"github.com/pipedpeer/pipedpeer/internal/gpu"
	"github.com/pipedpeer/pipedpeer/internal/registry"
	"github.com/shirou/gopsutil/v4/cpu"
	"github.com/shirou/gopsutil/v4/mem"
)

// CollectLoad gathers current system load metrics using gopsutil.
// activeJobs is the current count of jobs being executed by the daemon.
// reservedMemBytes is the sum of all active pipedpeer job reservations.
func CollectLoad(activeJobs int, reservedMemBytes int64) registry.LoadInfo {
	var totalMem, osFree int64
	var memPercent float64
	if v, err := mem.VirtualMemory(); err == nil {
		totalMem = int64(v.Total)
		osFree = int64(v.Available)
		memPercent = v.UsedPercent
	}
	available := osFree - reservedMemBytes
	if available < 0 {
		available = 0
	}

	info := registry.LoadInfo{
		CPUPercent:        readCPUPercent(),
		MemPercent:        memPercent,
		ActiveJobs:        activeJobs,
		TotalMemBytes:     totalMem,
		AvailableMemBytes: available,
		ReservedMemBytes:  reservedMemBytes,
		MemCeilingBytes:   cgroups.SelfBudget().Total,
		TotalCPUs:         runtime.NumCPU(),
	}

	// Include GPU usage statistics if available
	gpuInfo := gpu.Detect()
	if gpuInfo.Vendor != gpu.VendorNone && gpuInfo.Name != "" {
		info.GPUModel = gpuInfo.Name
		info.GPUMemBytes = gpuInfo.MemoryBytes
		if usage := gpu.DetectUsage(); usage.MemoryUsedBytes > 0 {
			info.GPUMemUsedBytes = usage.MemoryUsedBytes
			info.GPUUtilPercent = usage.UtilizationGPU
		}
		// Per-GPU stats for intelligent scheduling
		devices := gpu.PerDevice()
		for _, d := range devices {
			info.GPUs = append(info.GPUs, registry.PerGPUInfo{
				Index:            d.Index,
				Name:             d.Name,
				MemoryTotalBytes: d.MemoryTotalBytes,
				MemoryFreeBytes:  d.MemoryFreeBytes,
				UtilizationGPU:   d.UtilizationGPU,
			})
		}
	}

	return info
}

// cpuWindowMin is the shortest span a CPU busy reading covers. cpu.Percent(0)
// measured since the previous call by anyone in the process, and every
// /health answer reads it: with pollers and RTT pings asking milliseconds
// apart, a reading covered 5 ms and said 0 or 100 at random, and the pool
// plan discounted the peer by that (review M7).
const cpuWindowMin = 2 * time.Second

// cpuWindow turns cumulative CPU times into a busy percentage over at least
// min: each read compares against the newest snapshot at least min old,
// whoever read last. Until a snapshot is that old (a daemon that just
// started), the last reading stands, since boot on the very first: a
// window of a few milliseconds says 0 or 100 at random (review r2 L-e). Snapshots closer together than
// min/8 are not kept, so the window holds a bounded number.
type cpuWindow struct {
	mu    sync.Mutex
	min   time.Duration
	snaps []cpuSnap
	last  float64
}

type cpuSnap struct {
	at          time.Time
	busy, total float64
}

// read takes cumulative busy and total CPU seconds at now and returns the
// busy percentage over the window.
func (w *cpuWindow) read(now time.Time, busy, total float64) float64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	base := -1
	for i := len(w.snaps) - 1; i >= 0; i-- {
		if now.Sub(w.snaps[i].at) >= w.min {
			base = i
			break
		}
	}
	if base >= 0 {
		b := w.snaps[base]
		if dt := total - b.total; dt > 0 {
			w.last = math.Max(0, math.Min(100, 100*(busy-b.busy)/dt))
		}
		w.snaps = w.snaps[base:] // older ones are never a base again
	} else if len(w.snaps) == 0 && total > 0 {
		w.last = math.Max(0, math.Min(100, 100*busy/total)) // since boot
	}
	if n := len(w.snaps); n == 0 || now.Sub(w.snaps[n-1].at) >= w.min/8 {
		w.snaps = append(w.snaps, cpuSnap{now, busy, total})
	}
	return w.last
}

var procCPU = &cpuWindow{min: cpuWindowMin}

// CPUPercent is this machine's CPU busy percentage over at least the last
// cpuWindowMin (since boot on the first call), 0 when unreadable (logged).
func CPUPercent() float64 { return readCPUPercent() }

func readCPUPercent() float64 {
	ts, err := cpu.Times(false)
	if err != nil || len(ts) == 0 {
		log.Warn().Err(err).Msg("heartbeat: CPU times unreadable; reporting 0% busy")
		return 0
	}
	t := ts[0]
	total := t.User + t.System + t.Idle + t.Nice + t.Iowait + t.Irq + t.Softirq + t.Steal
	busy := total - t.Idle - t.Iowait
	return procCPU.read(time.Now(), busy, total)
}
