package heartbeat

import (
	"math"
	"testing"
	"time"
)

// FIX-3 L-e: a reading never covers less than the window's minimum; until
// a snapshot is old enough, the last full reading (since boot at first)
// stands.
func TestFix3_Le_CPUWindowNeverShort(t *testing.T) {
	w := &cpuWindow{min: 2 * time.Second}
	t0 := time.Unix(1000, 0)
	if got := w.read(t0, 50, 100); math.Abs(got-50) > 1e-9 {
		t.Fatalf("first reading %v; want 50 since boot", got)
	}
	// 5 ms later, 16 CPUs all busy: a 5 ms window would say 100.
	if got := w.read(t0.Add(5*time.Millisecond), 50.08, 100.08); math.Abs(got-50) > 1e-9 {
		t.Fatalf("5 ms after start: %v; want the since-boot 50 kept (finding)", got)
	}
	// 2.1 s after start, a quarter busy over the window.
	if got := w.read(t0.Add(2100*time.Millisecond), 50+8.4, 100+33.6); math.Abs(got-25) > 0.5 {
		t.Fatalf("2.1 s after start: %v; want 25 over the window (opposite)", got)
	}
}
