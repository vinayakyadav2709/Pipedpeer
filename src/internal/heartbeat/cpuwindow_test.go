package heartbeat

import (
	"testing"
	"time"
)

// FIX-2 M7: the CPU busy figure covers at least the window's minimum,
// whoever asked last, so a /health read 5 ms after another one does not
// report whatever happened in those 5 ms.
func TestCPUWindowCoversMinimum(t *testing.T) {
	t0 := time.Unix(1_700_000_000, 0)
	w := &cpuWindow{min: 2 * time.Second}
	w.read(t0, 0, 0)
	// 2 s fully busy (cumulative CPU seconds, one CPU).
	if got := w.read(t0.Add(2*time.Second), 2, 2); got < 99 {
		t.Fatalf("busy window = %v%%, want 100", got)
	}
	// Opposite of the finding's case: a read 5 ms later, idle in those 5 ms,
	// still reports the last >= 2 s.
	if got := w.read(t0.Add(2005*time.Millisecond), 2, 2.005); got < 90 {
		t.Fatalf("read 5 ms after the last one = %v%%; the window followed the caller", got)
	}
	// After 2 s more of idle, the window says idle.
	if got := w.read(t0.Add(4100*time.Millisecond), 2, 4.1); got > 10 {
		t.Fatalf("after 2 s idle = %v%%, want about 0", got)
	}
	// Many quick reads keep the window bounded.
	for i := 0; i < 10000; i++ {
		w.read(t0.Add(5*time.Second+time.Duration(i)*time.Millisecond), 2, 5+float64(i)/1000)
	}
	if n := len(w.snaps); n > 64 {
		t.Fatalf("window holds %d snapshots", n)
	}
}
