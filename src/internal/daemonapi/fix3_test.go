package daemonapi

// FIX-3 case table: one finding of the second cold code review
// (learned performance estimates) per group of rows, the finding and its
// opposite (the behaviour that must not change). Run with
// go test -run Fix3 ./internal/daemonapi/

import (
	"math"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pipedpeer/pipedpeer/internal/schedule"
)

func fix3Cache(t *testing.T) *probeCache {
	return newProbeCache(filepath.Join(t.TempDir(), "poolprobe.json"))
}

func fix3Busy(node string) poolProbe {
	p := fix2Probe(node)
	p.Busy, p.Ops, p.OpsPerCore = 90, 2e8, 0.5e8
	return p
}

// M-a: a probe taken while the peer is busy must not replace an idle one,
// and a peer that stays busy is not re-probed every 10 minutes for ever.
func TestFix3_Ma_BusyProbeKeepsIdle(t *testing.T) {
	idle := func() (poolProbe, error) { return fix2Probe("C"), nil }
	t.Run("busy refresh does not replace an idle probe (finding)", func(t *testing.T) {
		c := fix3Cache(t)
		c.ensure("C", featT0, poolHW{}, false, idle)
		at := featT0.Add(poolProbeFresh + time.Hour)
		p, ok := c.ensure("C", at, poolHW{}, false, func() (poolProbe, error) { return fix3Busy("C"), nil })
		if !ok || p.Ops != 4e8 {
			t.Fatalf("after a busy refresh the plan sees Ops %v (ok %v); want the idle 4e8", p.Ops, ok)
		}
		if q, _ := c.cached("C", at, poolHW{}, false); q.Ops != 4e8 {
			t.Fatalf("cache holds Ops %v; want the idle 4e8", q.Ops)
		}
	})
	t.Run("a peer busy all day is probed a few times, not every 10 min (finding)", func(t *testing.T) {
		c, calls := fix3Cache(t), 0
		c.ensure("C", featT0, poolHW{}, false, idle)
		busy := func() (poolProbe, error) { calls++; return fix3Busy("C"), nil }
		start := featT0.Add(poolProbeFresh)
		for m := 0; m <= 24*60; m += 10 {
			c.ensure("C", start.Add(time.Duration(m)*time.Minute), poolHW{}, false, busy)
		}
		if calls > 12 {
			t.Fatalf("busy peer probed %d times in a day; want back-off (<= 12)", calls)
		}
	})
	t.Run("first probe busy: used until a better one (opposite)", func(t *testing.T) {
		c := fix3Cache(t)
		if p, ok := c.ensure("C", featT0, poolHW{}, false, func() (poolProbe, error) { return fix3Busy("C"), nil }); !ok || p.Ops != 2e8 {
			t.Fatalf("lone busy probe = %v,%v; want it used", p.Ops, ok)
		}
	})
	t.Run("idle refresh replaces an older idle probe (opposite)", func(t *testing.T) {
		c, calls := fix3Cache(t), 0
		c.ensure("C", featT0, poolHW{}, false, idle)
		slower := func() (poolProbe, error) {
			calls++
			p := fix2Probe("C")
			p.Ops, p.Busy = 3e8, 10
			return p, nil
		}
		at := featT0.Add(poolProbeFresh + time.Hour)
		c.ensure("C", at, poolHW{}, false, slower)
		c.ensure("C", at.Add(time.Hour), poolHW{}, false, slower)
		if q, _ := c.cached("C", at, poolHW{}, false); q.Ops != 3e8 || calls != 1 {
			t.Fatalf("idle refresh: Ops %v after %d fetches; want 3e8 after 1", q.Ops, calls)
		}
	})
}

// M-b: a calibration that competes with other work is labelled busy, even
// when the CPU was idle before it started.
func TestFix3_Mb_BusyDuringCalibration(t *testing.T) {
	for _, c := range []struct {
		name            string
		cpu, wall, slot float64
		want            float64
		ok              bool
	}{
		{"all slots ran the whole time (opposite)", 0.3, 0.15, 2, 0, true},
		{"a quarter of the time (finding)", 0.075, 0.15, 2, 75, true},
		{"no CPU at all (finding)", 0, 0.15, 2, 100, true},
		{"burst past the quota (opposite)", 0.4, 0.15, 2, 0, true},
		{"no wall time: no reading (opposite)", 0.3, 0, 2, 0, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			got, ok := contentionBusy(c.cpu, c.wall, c.slot)
			if ok != c.ok || math.Abs(got-c.want) > 1e-6 {
				t.Fatalf("contentionBusy(%v, %v, %v) = %v,%v; want %v,%v", c.cpu, c.wall, c.slot, got, ok, c.want, c.ok)
			}
		})
	}
	t.Run("calibration beside 3x as many busy threads (finding)", func(t *testing.T) {
		if runtime.GOOS != "linux" {
			t.Skip("thread CPU time is read on Linux only")
		}
		var stop atomic.Bool
		var wg sync.WaitGroup
		for i := 0; i < 3*runtime.GOMAXPROCS(0); i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				x := uint64(i + 1)
				for !stop.Load() {
					for j := 0; j < 1<<12; j++ {
						x ^= x << 13
						x ^= x >> 7
					}
				}
				probeSink.Store(x)
			}()
		}
		_, _, busy := measureCalibration(float64(runtime.GOMAXPROCS(0)))
		stop.Store(true)
		wg.Wait()
		if busy <= poolProbeBusyPct {
			t.Fatalf("calibration under contention reads %.0f%% busy; want > %.0f", busy, poolProbeBusyPct)
		}
	})
	t.Run("self probe carries the calibration's busy reading (finding)", func(t *testing.T) {
		old := calibrateFn
		calibrateFn = func(float64) (float64, float64, float64) { return 4e8, 1e8, 80 }
		t.Cleanup(func() { calibrateFn = old })
		p, err := (&Server{nodeID: "me"}).selfProbeNow()
		if err != nil || p.Busy < 80 {
			t.Fatalf("self probe busy %v (%v); want >= 80", p.Busy, err)
		}
	})
}

// M-c: a peer's real measurement of a machine is not vetoed by this node's
// extrapolation from another machine.
func TestFix3_Mc_SharedMeasurementNotVetoedByGuess(t *testing.T) {
	cpuB := poolHW{Model: "cpu", Cores: 4, MHz: 3000}
	gpuG := poolHW{Model: "gpu box", Cores: 6, MHz: 3000}
	hw := fixedHW(map[string]poolHW{"B": cpuB, "G": gpuG})
	shared := func(r float64, at time.Time) []poolSharedEntry {
		return []poolSharedEntry{{Node: "G", Fn: "f", R: r, N: 5, TLast: at.Unix(), HW: gpuG}}
	}
	t.Run("GPU box measured by a peer at 5000 (finding)", func(t *testing.T) {
		a := newTestPoolStats(t, filepath.Join(t.TempDir(), "poolstats.json"))
		a.observe("B", "f", 100, 1, 1, featT0, hw)
		a.prior("B", "f", featT0.Add(10*time.Minute), hw)
		a.mergeShared("P", shared(5000, featT0), 0, featT0.Add(10*time.Minute))
		r, _, ok := a.prior("G", "f", featT0.Add(11*time.Minute), hw)
		if !ok || r < 4000 {
			t.Fatalf("prior for G = %v,%v; want the peer's 5000 (not 150 scaled from B)", r, ok)
		}
		a.mu.Lock()
		kept := a.shared[poolStatKey("G", "f")] != nil
		a.mu.Unlock()
		if !kept {
			t.Fatal("the peer's measurement of G was deleted")
		}
	})
	t.Run("own measurement of G at 150 outvotes a shared 5000 (finding: the only veto)", func(t *testing.T) {
		a := newTestPoolStats(t, filepath.Join(t.TempDir(), "poolstats.json"))
		a.observe("G", "f", 150, 1, 1, featT0, hw)
		a.mergeShared("P", shared(5000, featT0.Add(29*time.Hour)), 0, featT0.Add(29*time.Hour))
		if r, _, ok := a.prior("G", "f", featT0.Add(30*time.Hour), hw); ok && r > 1000 {
			t.Fatalf("shared 5000 used against this node's own 150 for the same machine: %v", r)
		}
	})
	t.Run("beyond any physical rate is dropped (opposite)", func(t *testing.T) {
		a := newTestPoolStats(t, filepath.Join(t.TempDir(), "poolstats.json"))
		a.mergeShared("P", shared(1e10, featT0), 0, featT0)
		if r, _, ok := a.prior("G", "f", featT0.Add(time.Minute), hw); ok {
			t.Fatalf("1e10 items/s used: %v", r)
		}
	})
}

// fix3Share plans items of fn over this node and peer "C" and returns C's
// share of the items.
func fix3Share(t *testing.T, pm *poolManager, items int) float64 {
	t.Helper()
	devs := pm.devicesFor([]string{"10.0.0.3:4242"}, "f", true)
	plan := schedule.Compute(schedule.Options{Items: items}, devs)
	var c, all int
	for _, s := range plan.Shares {
		all += s.Items
		if s.Device.ID != localDeviceID {
			c += s.Items
		}
	}
	if all != items {
		t.Fatalf("plan covers %d of %d items: %+v", all, items, plan.Shares)
	}
	return float64(c) / float64(items)
}

func fix3PM() *poolManager {
	pm := newPoolManager()
	pm.selfID = "A"
	pm.nodeFn = func(string) string { return "C" }
	pm.coresFn = func(string) int { return localCores() } // equal machines
	pm.priorFn = func(string, string) (float64, float64, bool) { return 0, 0, false }
	pm.staleFn = func(string, string) (float64, float64, float64, bool) { return 0, 0, 0, false }
	pm.probeFn = func(string, string) (float64, float64, bool) { return 1, 0.06, true }
	return pm
}

// M-d: every device rate in one plan is in items/s; a stale items/s rate
// is never blended with a core count.
func TestFix3_Md_OnePlanOneUnit(t *testing.T) {
	for _, c := range []struct {
		name   string
		setup  func(pm *poolManager)
		lo, hi float64
	}{
		{"C's 48 h own rate with a probe, local unknown (finding)", func(pm *poolManager) {
			pm.staleFn = func(node, _ string) (float64, float64, float64, bool) {
				return 50000, 0.05, 0.0625, node == "C"
			}
		}, 0.4, 0.6},
		{"C's stats prior, no probe, local unknown (finding)", func(pm *poolManager) {
			pm.probeFn = func(string, string) (float64, float64, bool) { return 0, 0, false }
			pm.priorFn = func(node, _ string) (float64, float64, bool) { return 50000, 0.05, node == "C" }
		}, 0.4, 0.6},
		{"C probed 2x faster, stale 100000 (finding, 2:1)", func(pm *poolManager) {
			pm.probeFn = func(string, string) (float64, float64, bool) { return 2, 0.06, true }
			pm.staleFn = func(node, _ string) (float64, float64, float64, bool) {
				return 100000, 0.05, 0.0625, node == "C"
			}
		}, 0.6, 0.73},
		{"local measured in this window, C by probe (opposite)", func(pm *poolManager) {
			for _, n := range []int{25000, 50000, 100000} {
				pm.observeRate(localDeviceID, "f", n, time.Duration(float64(n)/50000*float64(time.Second)))
			}
		}, 0.4, 0.6},
	} {
		t.Run(c.name, func(t *testing.T) {
			pm := fix3PM()
			c.setup(pm)
			if s := fix3Share(t, pm, 1_000_000); s < c.lo || s > c.hi {
				t.Fatalf("C gets %.1f%% of the items; want %.0f-%.0f%%", 100*s, 100*c.lo, 100*c.hi)
			}
		})
	}
}

// End to end: two equal machines (this node A and peer C), the plan fed by
// the real stats store and probe ratio, with fresh, old, shared and probe
// data mixed: every mix splits within 40-60%.
func TestFix3_PlannerTwoEqualMachines(t *testing.T) {
	hw := featHW()
	at := featT0.Add(48 * time.Hour)
	ratio, _ := probeRatio(fix2Probe("A"), fix2Probe("C"))
	for _, c := range []struct {
		name string
		data func(st *poolStatsStore, pm *poolManager)
	}{
		{"old own A, fresh shared C, probe (finding)", func(st *poolStatsStore, pm *poolManager) {
			st.observe("A", "f", 1000, 1, 1, featT0, hw)
			st.mergeShared("B", []poolSharedEntry{featShared("C", 1000, at.Add(-2*time.Hour))}, 0, at.Add(-2*time.Hour))
		}},
		{"fresh window fit for C, old own A (finding)", func(st *poolStatsStore, pm *poolManager) {
			st.observe("A", "f", 1000, 1, 1, featT0, hw)
			for _, n := range []int{500, 1000, 2000} {
				pm.observeRate("C", "f", n, time.Duration(float64(n)/1000*float64(time.Second)))
			}
		}},
		{"old own C and a probe, nothing for A (finding)", func(st *poolStatsStore, pm *poolManager) {
			st.observe("C", "f", 1000, 1, 1, featT0.Add(18*time.Hour), hw)
		}},
		{"fresh window fit for A, shared C (opposite)", func(st *poolStatsStore, pm *poolManager) {
			st.mergeShared("B", []poolSharedEntry{featShared("C", 1000, at.Add(-time.Hour))}, 0, at.Add(-time.Hour))
			for _, n := range []int{500, 1000, 2000} {
				pm.observeRate(localDeviceID, "f", n, time.Duration(float64(n)/1000*float64(time.Second)))
			}
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			st := newTestPoolStats(t, filepath.Join(t.TempDir(), "poolstats.json"))
			pm := fix3PM()
			pm.priorFn = func(m, fn string) (float64, float64, bool) { return st.prior(m, fn, at, hw) }
			pm.staleFn = func(m, fn string) (float64, float64, float64, bool) { return st.stalePrior(m, fn, at, hw) }
			pm.probeFn = func(string, string) (float64, float64, bool) { return ratio, 0.06, true }
			c.data(st, pm)
			if s := fix3Share(t, pm, 1000); s < 0.4 || s > 0.6 {
				t.Fatalf("C gets %.1f%% of the items between equal machines; want 40-60%%", 100*s)
			}
		})
	}
}

// L-a: the speed index band admits real hardware mixes (a 64-core box
// running 4-item parts uses about 4 cores: 1/16 of its cores x MHz).
func TestFix3_La_SpeedBand(t *testing.T) {
	hw := fixedHW(map[string]poolHW{"M": {Model: "big", Cores: 64, MHz: 3000}, "B": {Model: "small", Cores: 4, MHz: 3000}})
	run := func(t *testing.T, xM float64) float64 {
		st := newTestPoolStats(t, filepath.Join(t.TempDir(), "poolstats.json"))
		st.observe("B", "f", 100, 1, 1, featT0, hw)
		for i := 0; i < 200; i++ {
			st.observe("M", "f", 100, 100/xM, 100/xM, featT0.Add(time.Duration(i+1)*time.Second), hw)
		}
		st.mu.Lock()
		defer st.mu.Unlock()
		return st.entries[poolStatKey("M", poolStatsAnyFn)].S
	}
	t.Run("ratio 1/16 is learned, not clamped at 0.1 (finding)", func(t *testing.T) {
		if s := run(t, 100); math.Abs(s-0.0625) > 0.005 {
			t.Fatalf("speed index %v; want 0.0625", s)
		}
	})
	t.Run("an absurd ratio stays bounded (opposite)", func(t *testing.T) {
		if s := run(t, 0.0016); !finitePos(s) || s < poolSpeedMin-1e-12 || s > 1.1*poolSpeedMin {
			t.Fatalf("speed index %v; want the band's floor", s)
		}
	})
}

// L-b: a small board next to a desktop (about 25x per core) is planned
// with its probe, not the core-count prior.
func TestFix3_Lb_CoreRatioBand(t *testing.T) {
	self := fix2Probe("me")
	pi := fix2Probe("C")
	pi.OpsPerCore, pi.Ops = self.OpsPerCore/25, 4*self.OpsPerCore/25
	if r, ok := probeRatio(self, pi); !ok || math.Abs(r-1.0/25) > 1e-9 {
		t.Fatalf("25x slower per core: ratio %v,%v; want 0.04 (finding)", r, ok)
	}
	bad := fix2Probe("C")
	bad.OpsPerCore, bad.Ops = 200*self.OpsPerCore, 800*self.OpsPerCore
	if r, ok := probeRatio(self, bad); ok {
		t.Fatalf("200x per core accepted: %v (opposite)", r)
	}
}

// fix3ProbeServer answers the probe for node C; blob = false fails the
// RTT ping route.
func fix3ProbeServer(t *testing.T, blob func(w http.ResponseWriter, r *http.Request)) string {
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/pool/probe", func(w http.ResponseWriter, r *http.Request) { writeJSON(w, http.StatusOK, fix2Probe("C")) })
	mux.HandleFunc("/v1/pool/probe/blob", blob)
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return strings.TrimPrefix(srv.URL, "http://")
}

// L-c: an RTT that could not be measured is unknown, not zero for a day.
func TestFix3_Lc_RTTUnknown(t *testing.T) {
	failing := func(w http.ResponseWriter, r *http.Request) { http.Error(w, "down", http.StatusInternalServerError) }
	t.Run("ping fails: marked unknown and refreshed soon (finding)", func(t *testing.T) {
		addr := fix3ProbeServer(t, failing)
		p, err := fetchPeerProbe(addr)
		if err != nil || !p.RTTUnknown {
			t.Fatalf("probe %+v %v; want RTTUnknown", p, err)
		}
		c, calls := fix3Cache(t), 0
		f := func() (poolProbe, error) { calls++; return fetchPeerProbe(addr) }
		c.ensure("C", featT0, poolHW{}, false, f)
		c.ensure("C", featT0.Add(poolProbeRetry+time.Minute), poolHW{}, false, f)
		if calls != 2 {
			t.Fatalf("probe with unknown RTT fetched %d times; want a refresh after the retry window", calls)
		}
	})
	t.Run("an older measured RTT is kept (finding)", func(t *testing.T) {
		c := fix3Cache(t)
		c.ensure("C", featT0, poolHW{}, false, func() (poolProbe, error) { p := fix2Probe("C"); p.RTTSec = 0.03; return p, nil })
		at := featT0.Add(poolProbeFresh + time.Hour)
		c.ensure("C", at, poolHW{}, false, func() (poolProbe, error) { p := fix2Probe("C"); p.RTTUnknown = true; return p, nil })
		if q, _ := c.cached("C", at, poolHW{}, false); q.RTTSec != 0.03 {
			t.Fatalf("RTT %v after a refresh that could not measure it; want the older 0.03", q.RTTSec)
		}
	})
	t.Run("ping works: RTT known, fresh for a day (opposite)", func(t *testing.T) {
		addr := fix3ProbeServer(t, (&Server{}).handlePoolProbeBlob)
		p, err := fetchPeerProbe(addr)
		if err != nil || p.RTTUnknown || p.RTTSec <= 0 {
			t.Fatalf("probe %+v %v; want a measured RTT", p, err)
		}
	})
}

// L-d: the probe's link transfer feeds the link estimate the gate reads.
func TestFix3_Ld_ProbeTransferUsed(t *testing.T) {
	resetLinks(t)
	addr := fix3ProbeServer(t, (&Server{}).handlePoolProbeBlob)
	p, err := fetchPeerProbe(addr)
	if err != nil {
		t.Fatal(err)
	}
	p.feedLink("C")
	if _, ok := linkSpeed("C"); !ok {
		t.Fatal("probe transfer did not reach the link estimate (finding)")
	}
	short := fix3ProbeServer(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("bytes") == "0" {
			w.Write(nil)
			return
		}
		w.Write(make([]byte, 1024))
	})
	q, err := fetchPeerProbe(short)
	if err != nil {
		t.Fatal(err)
	}
	q.feedLink("D")
	if _, ok := linkSpeed("D"); ok {
		t.Fatal("a 1 KiB transfer was taken as bandwidth (opposite)")
	}
	if p.Node != "C" {
		t.Fatalf("probe answered by %q", p.Node)
	}
	p.feedLink("Y") // answered by C: not recorded under another node
	if _, ok := linkSpeed("Y"); ok {
		t.Fatal("transfer recorded under a node that did not answer (opposite)")
	}
}

// L-f: a self calibration and a peer-serving one never overlap.
func TestFix3_Lf_OneCalibrationAtATime(t *testing.T) {
	var cur, peak, calls atomic.Int32
	old := calibrateFn
	calibrateFn = func(float64) (float64, float64, float64) {
		calls.Add(1)
		n := cur.Add(1)
		for {
			p := peak.Load()
			if n <= p || peak.CompareAndSwap(p, n) {
				break
			}
		}
		time.Sleep(50 * time.Millisecond)
		cur.Add(-1)
		return 4e8, 1e8, 0
	}
	t.Cleanup(func() { calibrateFn = old })
	reset := func() {
		peerProbeMu.Lock()
		peerProbeAt = time.Time{}
		peerProbeMu.Unlock()
	}
	reset()
	s := &Server{nodeID: "me"}
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		s.handlePoolProbe(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/v1/pool/probe", nil))
	}()
	go func() {
		defer wg.Done()
		if _, err := s.selfProbeNow(); err != nil {
			t.Error(err)
		}
	}()
	wg.Wait()
	if peak.Load() != 1 {
		t.Fatalf("%d calibrations ran at once (finding)", peak.Load())
	}
	reset()
	calls.Store(0)
	s.handlePoolProbe(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/v1/pool/probe", nil))
	s.selfProbeNow()
	if calls.Load() != 2 {
		t.Fatalf("sequential calibrations ran %d times; want 2 (opposite)", calls.Load())
	}
}

// L-g: a peer pinged on /health because it was an older build is tried on
// the probe route again after pingHealthRetry.
func TestFix3_Lg_PingRouteRetried(t *testing.T) {
	withPinger(t)
	noRTTHook(t)
	now := fakeClock(t)
	run := func(t *testing.T, wait time.Duration) []string {
		resetLinks(t)
		var mu sync.Mutex
		var paths []string
		var upgraded atomic.Bool
		key := "P" + t.Name()
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			mu.Lock()
			paths = append(paths, r.URL.Path)
			mu.Unlock()
			if r.URL.Path == "/v1/pool/probe/blob" && !upgraded.Load() {
				http.NotFound(w, r)
				return
			}
			w.Write([]byte("{}"))
		}))
		defer ts.Close()
		addr := strings.TrimPrefix(ts.URL, "http://")
		noteLinkAddr(addr, key)
		pingPeer(addr, key)
		upgraded.Store(true)
		*now = now.Add(wait)
		mu.Lock()
		paths = nil
		mu.Unlock()
		pingPeer(addr, key)
		mu.Lock()
		defer mu.Unlock()
		return paths
	}
	t.Run("upgraded peer back on the probe route after the retry window (finding)", func(t *testing.T) {
		paths := run(t, pingHealthRetry+time.Minute)
		if len(paths) == 0 || paths[len(paths)-1] != "/v1/pool/probe/blob" {
			t.Fatalf("pings after the upgrade: %v; want the probe route", paths)
		}
	})
	t.Run("within the window /health stays (opposite)", func(t *testing.T) {
		for _, p := range run(t, time.Minute) {
			if p != "/health" {
				t.Fatalf("pings within the window: hit %q; want /health only", p)
			}
		}
	})
}

// L-h: a probe stamped in the future (the local clock stepped back) is
// refreshed, and own stats stamped in the future are clamped when read.
func TestFix3_Lh_ClockStepBack(t *testing.T) {
	t.Run("probe from the future is due (finding)", func(t *testing.T) {
		c, calls := fix3Cache(t), 0
		f := func() (poolProbe, error) { calls++; return fix2Probe("C"), nil }
		c.ensure("C", featT0, poolHW{}, false, f)
		c.ensure("C", featT0.Add(-5*time.Hour), poolHW{}, false, f)
		if calls != 2 {
			t.Fatalf("after a 5 h step back the probe was fetched %d times; want 2", calls)
		}
	})
	t.Run("probe from an hour ago is fresh (opposite)", func(t *testing.T) {
		c, calls := fix3Cache(t), 0
		f := func() (poolProbe, error) { calls++; return fix2Probe("C"), nil }
		c.ensure("C", featT0, poolHW{}, false, f)
		c.ensure("C", featT0.Add(time.Hour), poolHW{}, false, f)
		if calls != 1 {
			t.Fatalf("fresh probe fetched %d times; want 1", calls)
		}
	})
	stamp := func(t *testing.T, at time.Time) int64 {
		hw := featHW()
		path := filepath.Join(t.TempDir(), "poolstats.json")
		st := newTestPoolStats(t, path)
		st.observe("C", "f", 100, 1, 1, at, hw)
		if err := st.save(); err != nil {
			t.Fatal(err)
		}
		st = newTestPoolStats(t, path)
		st.mu.Lock()
		defer st.mu.Unlock()
		return st.entries[poolStatKey("C", "f")].TLast
	}
	t.Run("own stats from 5 h in the future are clamped on load (finding)", func(t *testing.T) {
		if got := stamp(t, time.Now().Add(5*time.Hour)); got > time.Now().Add(time.Minute).Unix() {
			t.Fatalf("entry stamped %v s in the future", got-time.Now().Unix())
		}
	})
	t.Run("own stats from an hour ago are left alone (opposite)", func(t *testing.T) {
		at := time.Now().Add(-time.Hour)
		if got := stamp(t, at); got != at.Unix() {
			t.Fatalf("past stamp moved: %v, want %v", got, at.Unix())
		}
	})
}

// L-i: the speed index is anchored at this node (1), so the level does
// not float and the reference does not switch part by part.
func TestFix3_Li_SpeedAnchored(t *testing.T) {
	hw := featHW()
	run := func(t *testing.T, self string) (sA, sB, sC float64) {
		st := newTestPoolStats(t, filepath.Join(t.TempDir(), "poolstats.json"))
		st.self = self
		at := featT0
		for i := 0; i < 80; i++ {
			for _, m := range []struct {
				id string
				r  float64
			}{{"A", 200}, {"B", 100}, {"C", 400}} {
				at = at.Add(time.Second)
				st.observe(m.id, "f", int(m.r), 1, 1, at, hw)
			}
		}
		st.mu.Lock()
		defer st.mu.Unlock()
		return st.speed("A", at), st.speed("B", at), st.speed("C", at)
	}
	t.Run("self stays 1, peers settle at their ratio to it (finding)", func(t *testing.T) {
		sA, sB, sC := run(t, "A")
		if sA != 1 || math.Abs(sB-0.5) > 0.02 || math.Abs(sC-2) > 0.08 {
			t.Fatalf("speed A %v B %v C %v; want 1, 0.5, 2", sA, sB, sC)
		}
	})
	t.Run("no self known: ratios still hold (opposite)", func(t *testing.T) {
		_, sB, sC := run(t, "")
		if r := sB / sC; math.Abs(r-0.25) > 0.02 {
			t.Fatalf("speed B/C %v; want 0.25", r)
		}
	})
}

// L-j: stalePrior reads without writing, and never gives a 0 s setup.
func TestFix3_Lj_StalePriorReadOnly(t *testing.T) {
	hw := featHW()
	st := newTestPoolStats(t, filepath.Join(t.TempDir(), "poolstats.json"))
	st.observe("C", "f", 100, 1, 1, featT0, hw) // a live run with no overhead
	if _, o, _, ok := st.stalePrior("C", "f", featT0.Add(time.Second), hw); !ok || o <= 0 {
		t.Fatalf("live run setup %v; want the dispatch floor (finding)", o)
	}
	r, _, _, ok := st.stalePrior("C", "f", featT0.Add(10*time.Minute), hw)
	st.mu.Lock()
	runN := st.entries[poolStatKey("C", "f")].RunN
	st.mu.Unlock()
	if runN == 0 {
		t.Fatal("stalePrior folded the stored entry (finding)")
	}
	if !ok || math.Abs(r-100) > 0.5 {
		t.Fatalf("stale rate %v,%v; want 100 (opposite)", r, ok)
	}
}
