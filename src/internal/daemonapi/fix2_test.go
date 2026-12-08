package daemonapi

// FIX-2 case table: one finding of the cold code review per group of rows,
// the finding and its opposite (the behaviour that must not change). Run
// with go test -run Fix2 ./internal/daemonapi/

import (
	"bytes"
	"encoding/json"
	stdlog "log"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"github.com/rs/zerolog/log"

	"github.com/pipedpeer/pipedpeer/internal/nodestore"
)

// fix2Logs captures zerolog and the standard logger for one test.
func fix2Logs(t *testing.T) *syncBuf {
	t.Helper()
	b := &syncBuf{}
	old := log.Logger
	log.Logger = zerolog.New(b)
	oldOut, oldFlags := stdlog.Writer(), stdlog.Flags()
	stdlog.SetOutput(b)
	t.Cleanup(func() {
		log.Logger = old
		stdlog.SetOutput(oldOut)
		stdlog.SetFlags(oldFlags)
	})
	return b
}

type syncBuf struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuf) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuf) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

// H1: with both machines probed, the speed index compounded on every part
// (x1.11 per part at a 1.5x gap: 184 after 50 parts, +Inf later). It must
// settle at the measured gap, stay in its band, and keep the store savable.
func TestFix2_H1_SpeedIndexSettles(t *testing.T) {
	for _, c := range []struct {
		name string
		a    int     // A's items/s; B runs at 100
		gap  float64 // expected S(A)/S(B)
	}{
		{"A 1.5x B per probed capacity (finding)", 150, 1.5},
		{"A 0.7x B (finding, other side)", 70, 0.7},
		{"A 100x B is clamped (finding, band)", 10000, 100},
		{"A equal to B (opposite: nothing to learn)", 100, 1},
	} {
		t.Run(c.name, func(t *testing.T) {
			hw := featHW()
			st := newTestPoolStats(t, filepath.Join(t.TempDir(), "poolstats.json"))
			st.capOf = func(m string) (float64, bool) { return 1e9, m == "A" || m == "B" }
			var now time.Time
			for i := 0; i < 1000; i++ {
				now = featT0.Add(time.Duration(i) * time.Second)
				st.observe("B", "f", 100, 1, 1, now, hw)
				st.observe("A", "f", c.a, 1, 1, now, hw)
			}
			st.mu.Lock()
			sa, sb := st.speed("A", now), st.speed("B", now)
			st.mu.Unlock()
			for _, s := range []float64{sa, sb} {
				if !finitePos(s) || s < poolSpeedMin-1e-9 || s > poolSpeedMax+1e-9 {
					t.Fatalf("speed index S(A)=%v S(B)=%v: want finite, in [%v, %v] (band widened in r2 L-a)", sa, sb, poolSpeedMin, poolSpeedMax)
				}
			}
			want := math.Min(c.gap, 10/0.1)
			if c.gap < 10 && math.Abs(sa/sb-want) > 0.15*want {
				t.Fatalf("S(A)/S(B) = %v, want about %v", sa/sb, want)
			}
			if err := st.save(); err != nil {
				t.Fatalf("store not savable after 1000 parts: %v", err)
			}
			// The cores x MHz branch (A's probe gone) uses the learned gap.
			st.capOf = nil
			st.mu.Lock()
			r, ok := st.hwPrior("A", "f", poolHW{Model: "x", Cores: 4, MHz: 3000}, now, hw)
			st.mu.Unlock()
			if !ok || !finitePos(r) {
				t.Fatalf("hwPrior(A) = %v,%v", r, ok)
			}
			if c.a <= 1000 && math.Abs(r-float64(c.a)) > 0.15*float64(c.a) {
				t.Fatalf("hwPrior(A) without probes = %v, want about %d", r, c.a)
			}
		})
	}
}

// H1 guard: a non-finite value is never persisted; the rest still saves,
// and the refusal is logged.
func TestFix2_H1_NonFiniteNeverPersisted(t *testing.T) {
	path := filepath.Join(t.TempDir(), "poolstats.json")
	logs := fix2Logs(t)
	st := newTestPoolStats(t, path)
	st.mu.Lock()
	st.entries[poolStatKey("X", "f")] = &poolStatEntry{R: math.Inf(1), N: 1, TLast: featT0.Unix()}
	st.entries[poolStatKey("Y", "f")] = &poolStatEntry{R: 50, N: 1, TLast: featT0.Unix()}
	st.entries[poolStatKey("Z", poolStatsAnyFn)] = &poolStatEntry{S: math.NaN(), TLast: featT0.Unix()}
	st.shared[poolStatKey("W", "f")] = &poolStatEntry{R: 40, Dev: math.Inf(1), N: 1, TLast: featT0.Unix()}
	st.mu.Unlock()
	if err := st.save(); err != nil {
		t.Fatalf("save failed: %v", err)
	}
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var got map[string]*poolStatEntry
	if err := json.Unmarshal(b, &got); err != nil {
		t.Fatal(err)
	}
	if got[poolStatKey("Y", "f")] == nil {
		t.Fatal("finite entry not saved")
	}
	if got[poolStatKey("X", "f")] != nil || got[poolStatKey("Z", poolStatsAnyFn)] != nil {
		t.Fatalf("non-finite entry persisted: %s", b)
	}
	if !strings.Contains(logs.String(), "non-finite") {
		t.Fatalf("refusal not logged: %q", logs.String())
	}
	// Opposite: an all-finite store saves every entry.
	st2 := newTestPoolStats(t, filepath.Join(t.TempDir(), "poolstats.json"))
	st2.observe("Y", "f", 50, 1, 1, featT0, featHW())
	if err := st2.save(); err != nil {
		t.Fatal(err)
	}
}

// H1 guard: an infinite sample (compute time rounding to zero) never
// becomes a rate.
func TestFix2_H1_InfiniteSampleIgnored(t *testing.T) {
	hw := featHW()
	st := newTestPoolStats(t, filepath.Join(t.TempDir(), "poolstats.json"))
	st.observe("A", "f", 100, 1e-320, 1, featT0, hw)
	if r, _, ok := st.prior("A", "f", featT0.Add(time.Second), hw); ok && !finitePos(r) {
		t.Fatalf("infinite sample became the prior %v", r)
	}
	st.observe("B", "f", 100, 1, 1, featT0, hw) // opposite: a normal sample is kept
	if r, _, ok := st.prior("B", "f", featT0.Add(time.Second), hw); !ok || math.Abs(r-100) > 1 {
		t.Fatalf("normal sample: prior %v,%v", r, ok)
	}
}

// H1 guard: a NaN or infinite rate from any source never reaches the plan.
func TestFix2_H1_PlannerGetsFiniteRates(t *testing.T) {
	for _, c := range []struct {
		name  string
		prior float64
		ratio float64
		want  func(pm *poolManager) float64
	}{
		{"prior +Inf (finding)", math.Inf(1), 0, func(pm *poolManager) float64 { r, _ := coresPrior(4, pm.localRate("f")); return r }},
		{"prior NaN (finding)", math.NaN(), 0, func(pm *poolManager) float64 { r, _ := coresPrior(4, pm.localRate("f")); return r }},
		{"probe ratio +Inf (finding)", 0, math.Inf(1), func(pm *poolManager) float64 { r, _ := coresPrior(4, pm.localRate("f")); return r }},
		{"prior 50 (opposite)", 50, 0, func(*poolManager) float64 { return 50 }},
	} {
		t.Run(c.name, func(t *testing.T) {
			pm := newPoolManager()
			pm.coresFn = func(string) int { return 4 }
			pm.priorFn = func(node, fn string) (float64, float64, bool) { return c.prior, 0.05, c.prior != 0 }
			pm.probeFn = func(peer, key string) (float64, float64, bool) { return c.ratio, 0.06, c.ratio != 0 }
			r, s := pm.peerRate("10.0.0.2:4242", "f")
			if !finitePos(r) || math.IsNaN(s) || math.IsInf(s, 0) {
				t.Fatalf("peer rate %v setup %v reached the plan", r, s)
			}
			if w := c.want(pm); math.Abs(r-w) > 1e-9 {
				t.Fatalf("peer rate %v, want %v", r, w)
			}
			for _, d := range pm.devicesFor([]string{"10.0.0.2:4242"}, "f", true) {
				if !finitePos(d.Rate) || math.IsNaN(d.SetupSec) || math.IsInf(d.SetupSec, 0) {
					t.Fatalf("device %+v not finite", d)
				}
			}
		})
	}
}

// M1: a shared entry must not pull this daemon's own measured rate as it
// ages; own data ages toward the hardware prior only.
func TestFix2_M1_SharedNeverBlendsIntoOwnRate(t *testing.T) {
	hw := featHW()
	t.Run("no hardware prior (finding)", func(t *testing.T) {
		a := newTestPoolStats(t, filepath.Join(t.TempDir(), "poolstats.json"))
		a.observe("C", "f", 100, 1, 1, featT0, hw)
		a.mergeShared("B", []poolSharedEntry{featShared("C", 10, featT0.Add(time.Minute))}, 0, featT0.Add(time.Minute))
		r, _, ok := a.prior("C", "f", featT0.Add(12*time.Hour), hw)
		if !ok || math.Abs(r-100) > 1 {
			t.Fatalf("own 100 after 12 h with a shared 10 = %v,%v; want 100", r, ok)
		}
	})
	t.Run("hardware prior from D (finding)", func(t *testing.T) {
		a := newTestPoolStats(t, filepath.Join(t.TempDir(), "poolstats.json"))
		a.observe("C", "f", 100, 1, 1, featT0, hw)
		a.observe("D", "f", 40, 1, 1, featT0, hw)
		a.prior("D", "f", featT0.Add(10*time.Minute), hw) // folds D's run
		a.mergeShared("B", []poolSharedEntry{featShared("C", 10, featT0.Add(time.Minute))}, 0, featT0.Add(time.Minute))
		r, _, ok := a.prior("C", "f", featT0.Add(12*time.Hour), hw)
		if !ok || math.Abs(r-70) > 3 {
			t.Fatalf("own 100 aged 12 h toward D's 40 = %v,%v; want 70 (shared 10 left out)", r, ok)
		}
	})
	t.Run("no own data: shared is the prior (opposite)", func(t *testing.T) {
		a := newTestPoolStats(t, filepath.Join(t.TempDir(), "poolstats.json"))
		a.mergeShared("B", []poolSharedEntry{featShared("C", 10, featT0)}, 0, featT0)
		if r, _, ok := a.prior("C", "f", featT0.Add(time.Minute), hw); !ok || math.Abs(r-10) > 0.5 {
			t.Fatalf("prior %v,%v; want the shared 10", r, ok)
		}
	})
}

// M2: a shared rate far from what this daemon can check it against, or
// beyond any physical rate, is not used.
func TestFix2_M2_SharedRateBounded(t *testing.T) {
	hw := featHW()
	withRef := func(t *testing.T) *poolStatsStore {
		a := newTestPoolStats(t, filepath.Join(t.TempDir(), "poolstats.json"))
		a.observe("D", "f", 100, 1, 1, featT0, hw)
		a.prior("D", "f", featT0.Add(10*time.Minute), hw)
		return a
	}
	t.Run("1e12 against a 100 reference (finding)", func(t *testing.T) {
		a := withRef(t)
		a.mergeShared("B", []poolSharedEntry{featShared("X", 1e12, featT0)}, 0, featT0.Add(10*time.Minute))
		if r, _, _ := a.prior("X", "f", featT0.Add(11*time.Minute), hw); r > 1000 {
			t.Fatalf("implausible shared rate used: %v", r)
		}
	})
	t.Run("1e300 with no reference (finding)", func(t *testing.T) {
		a := newTestPoolStats(t, filepath.Join(t.TempDir(), "poolstats.json"))
		a.mergeShared("B", []poolSharedEntry{featShared("X", 1e300, featT0)}, 0, featT0)
		if r, _, ok := a.prior("X", "f", featT0.Add(time.Minute), hw); ok {
			t.Fatalf("absurd shared rate used: %v", r)
		}
	})
	t.Run("120 against a 100 reference (opposite)", func(t *testing.T) {
		a := withRef(t)
		a.mergeShared("B", []poolSharedEntry{featShared("X", 120, featT0.Add(10*time.Minute))}, 0, featT0.Add(10*time.Minute))
		if r, _, ok := a.prior("X", "f", featT0.Add(11*time.Minute), hw); !ok || math.Abs(r-120) > 2 {
			t.Fatalf("plausible shared rate not used: %v,%v", r, ok)
		}
	})
	t.Run("500 with no reference (opposite)", func(t *testing.T) {
		a := newTestPoolStats(t, filepath.Join(t.TempDir(), "poolstats.json"))
		a.mergeShared("B", []poolSharedEntry{featShared("X", 500, featT0)}, 0, featT0)
		if r, _, ok := a.prior("X", "f", featT0.Add(time.Minute), hw); !ok || math.Abs(r-500) > 1 {
			t.Fatalf("shared 500 not used: %v,%v", r, ok)
		}
	})
}

// M3: a sender's clock skew is corrected before newest-wins and ageing;
// entries dropped as too old are logged.
func TestFix2_M3_SharedClockSkew(t *testing.T) {
	hw := featHW()
	now := featT0
	t.Run("sender 2 h ahead loses to a later honest entry (finding)", func(t *testing.T) {
		a := newTestPoolStats(t, filepath.Join(t.TempDir(), "poolstats.json"))
		a.mergeShared("D", []poolSharedEntry{featShared("C", 80, now.Add(-10*time.Minute))}, 0, now)
		// B measured at real now-2h; its clock reads now.
		a.mergeShared("B", []poolSharedEntry{featShared("C", 20, now)}, 2*time.Hour, now)
		if r, _, _ := a.prior("C", "f", now, hw); math.Abs(r-80) > 1 {
			t.Fatalf("skewed sender's stale entry won: %v", r)
		}
	})
	t.Run("sender 4 days behind is kept (finding)", func(t *testing.T) {
		a := newTestPoolStats(t, filepath.Join(t.TempDir(), "poolstats.json"))
		a.mergeShared("B", []poolSharedEntry{featShared("C", 30, now.Add(-4*24*time.Hour-time.Minute))}, -4*24*time.Hour, now)
		if r, _, ok := a.prior("C", "f", now, hw); !ok || math.Abs(r-30) > 1 {
			t.Fatalf("fresh entry from a slow-clock sender dropped: %v,%v", r, ok)
		}
	})
	t.Run("a truly old entry is dropped and logged (finding)", func(t *testing.T) {
		logs := fix2Logs(t)
		a := newTestPoolStats(t, filepath.Join(t.TempDir(), "poolstats.json"))
		a.mergeShared("B", []poolSharedEntry{featShared("C", 30, now.Add(-4*24*time.Hour))}, 0, now)
		if _, _, ok := a.prior("C", "f", now, hw); ok {
			t.Fatal("entry past its max age used")
		}
		if !strings.Contains(logs.String(), "max age") {
			t.Fatalf("dropped entries not logged: %q", logs.String())
		}
	})
	t.Run("no skew: newest wins as before (opposite)", func(t *testing.T) {
		a := newTestPoolStats(t, filepath.Join(t.TempDir(), "poolstats.json"))
		a.mergeShared("D", []poolSharedEntry{featShared("C", 80, now.Add(-10*time.Minute))}, 0, now)
		a.mergeShared("B", []poolSharedEntry{featShared("C", 20, now.Add(-time.Minute))}, 0, now)
		if r, _, _ := a.prior("C", "f", now, hw); math.Abs(r-20) > 1 {
			t.Fatalf("newer entry did not win: %v", r)
		}
	})
}

func fix2Probe(node string) poolProbe {
	return poolProbe{Version: poolProbeVersion, Node: node, UsableCores: 4, HostCores: 4, Ops: 4e8, OpsPerCore: 1e8}
}

// M4 + L3: a probe answer is checked (the node it names, capacity no more
// than its cores x one core) and a probe taken on a busy peer is refreshed
// soon instead of serving for a day.
func TestFix2_M4_ProbeChecked(t *testing.T) {
	pc := func(t *testing.T) *probeCache { return newProbeCache(filepath.Join(t.TempDir(), "poolprobe.json")) }
	t.Run("answer names another node (finding, L3)", func(t *testing.T) {
		if _, ok := pc(t).ensure("C", featT0, poolHW{}, false, func() (poolProbe, error) { return fix2Probe("Z"), nil }); ok {
			t.Fatal("probe of another node cached under C")
		}
	})
	t.Run("capacity beyond cores x one core (finding)", func(t *testing.T) {
		p := fix2Probe("C")
		p.Ops = 1e300
		if _, ok := pc(t).ensure("C", featT0, poolHW{}, false, func() (poolProbe, error) { return p, nil }); ok {
			t.Fatal("impossible capacity accepted")
		}
	})
	t.Run("busy probe is refreshed after the retry window (finding)", func(t *testing.T) {
		c, calls := pc(t), 0
		f := func() (poolProbe, error) { calls++; p := fix2Probe("C"); p.Busy = 90; return p, nil }
		c.ensure("C", featT0, poolHW{}, false, f)
		c.ensure("C", featT0.Add(poolProbeRetry+time.Minute), poolHW{}, false, f)
		if calls != 2 {
			t.Fatalf("busy probe fetched %d times, want 2", calls)
		}
	})
	t.Run("per-core speed 200x ours is not used (finding; 20x is a real pair since r2 L-b)", func(t *testing.T) {
		self := fix2Probe("me")
		p := fix2Probe("C")
		p.OpsPerCore, p.Ops = 200*self.OpsPerCore, 800*self.OpsPerCore
		if r, ok := probeRatio(self, p); ok {
			t.Fatalf("implausible probe ratio %v used", r)
		}
	})
	t.Run("consistent answer for C (opposite)", func(t *testing.T) {
		c, calls := pc(t), 0
		f := func() (poolProbe, error) { calls++; return fix2Probe("C"), nil }
		if _, ok := c.ensure("C", featT0, poolHW{}, false, f); !ok {
			t.Fatal("good probe refused")
		}
		c.ensure("C", featT0.Add(poolProbeRetry+time.Minute), poolHW{}, false, f)
		if calls != 1 {
			t.Fatalf("idle probe fetched %d times within a day, want 1", calls)
		}
		self := fix2Probe("me")
		p := fix2Probe("C")
		p.OpsPerCore, p.Ops = 1.2*self.OpsPerCore, 32*1.2*self.OpsPerCore
		p.UsableCores = 32
		if r, ok := probeRatio(self, p); !ok || math.Abs(r-9.6) > 1e-9 {
			t.Fatalf("probe ratio %v,%v; want 9.6", r, ok)
		}
	})
}

// M5: the plan path never waits on a probe: it starts one and plans with
// what is cached.
func TestFix2_M5_PlanNeverWaitsOnProbe(t *testing.T) {
	c := newProbeCache(filepath.Join(t.TempDir(), "poolprobe.json"))
	release := make(chan struct{})
	var calls atomic.Int32
	slow := func() (poolProbe, error) { calls.Add(1); <-release; return fix2Probe("C"), nil }
	got := make(chan bool, 1)
	go func() { _, ok := c.ensureAsync("C", time.Now(), poolHW{}, false, slow); got <- ok }()
	select {
	case ok := <-got:
		if ok {
			close(release)
			t.Fatal("ensureAsync returned a probe that does not exist yet")
		}
	case <-time.After(100 * time.Millisecond):
		close(release)
		t.Fatal("ensureAsync waited for the probe; want an immediate miss")
	}
	c.ensureAsync("C", time.Now(), poolHW{}, false, slow) // a second plan: no second probe
	close(release)
	deadline := time.Now().Add(2 * time.Second)
	for {
		if _, ok := c.cached("C", time.Now(), poolHW{}, false); ok {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("background probe never landed")
		}
		time.Sleep(5 * time.Millisecond)
	}
	if n := calls.Load(); n != 1 {
		t.Fatalf("probe ran %d times, want 1", n)
	}
	// Opposite: a cached probe is returned at once, no fetch.
	if p, ok := c.ensureAsync("C", time.Now(), poolHW{}, false, slow); !ok || p.Node != "C" {
		t.Fatalf("cached probe not returned: %+v %v", p, ok)
	}
}

// M6: a slow link no longer fails the whole probe (capacity still learned,
// link speed from what arrived), and failures back off.
func TestFix2_M6_SlowLinkProbe(t *testing.T) {
	old := poolProbeLinkTimeout
	poolProbeLinkTimeout = 300 * time.Millisecond
	t.Cleanup(func() { poolProbeLinkTimeout = old })
	serve := func(slow bool) string {
		mux := http.NewServeMux()
		mux.HandleFunc("/v1/pool/probe", func(w http.ResponseWriter, r *http.Request) {
			writeJSON(w, http.StatusOK, fix2Probe("C"))
		})
		mux.HandleFunc("/v1/pool/probe/blob", func(w http.ResponseWriter, r *http.Request) {
			if !slow || r.URL.Query().Get("bytes") == "0" {
				(&Server{}).handlePoolProbeBlob(w, r)
				return
			}
			w.Header().Set("Content-Type", "application/octet-stream")
			w.Write(make([]byte, 64<<10))
			w.(http.Flusher).Flush()
			select { // a link far slower than the probe size allows
			case <-r.Context().Done():
			case <-time.After(10 * time.Second):
			}
		})
		srv := httptest.NewServer(mux)
		t.Cleanup(srv.Close)
		return strings.TrimPrefix(srv.URL, "http://")
	}
	t.Run("slow link (finding)", func(t *testing.T) {
		start := time.Now()
		p, err := fetchPeerProbe(serve(true))
		if err != nil || p.Ops <= 0 {
			t.Fatalf("slow link failed the probe: %+v %v", p, err)
		}
		if took := time.Since(start); took > 2*time.Second {
			t.Fatalf("probe took %v on a slow link", took)
		}
	})
	t.Run("fast link measures bandwidth (opposite)", func(t *testing.T) {
		p, err := fetchPeerProbe(serve(false))
		if err != nil || p.LinkBps <= 0 || p.RTTSec <= 0 {
			t.Fatalf("fast link probe %+v %v", p, err)
		}
	})
	t.Run("failures back off (finding)", func(t *testing.T) {
		c, calls := newProbeCache(filepath.Join(t.TempDir(), "poolprobe.json")), 0
		fail := func() (poolProbe, error) { calls++; return poolProbe{}, os.ErrDeadlineExceeded }
		t1 := featT0
		c.ensure("C", t1, poolHW{}, false, fail)
		t2 := t1.Add(poolProbeRetry + time.Minute)
		c.ensure("C", t2, poolHW{}, false, fail) // 2nd attempt
		c.ensure("C", t2.Add(poolProbeRetry+time.Minute), poolHW{}, false, fail)
		if calls != 2 {
			t.Fatalf("after 2 failures the next try came after one retry window (%d calls)", calls)
		}
		c.ensure("C", t2.Add(2*poolProbeRetry+time.Minute), poolHW{}, false, fail)
		if calls != 3 {
			t.Fatalf("doubled window: %d calls, want 3", calls)
		}
		// Opposite: a success resets the back-off.
		c.ensure("C", t2.Add(10*poolProbeRetry), poolHW{}, false, func() (poolProbe, error) { calls++; return fix2Probe("C"), nil })
		if _, ok := c.cached("C", t2.Add(10*poolProbeRetry), poolHW{}, false); !ok {
			t.Fatal("success after failures not cached")
		}
		c.mu.Lock()
		_, still := c.failed["C"]
		c.mu.Unlock()
		if still {
			t.Fatal("success did not clear the failure record")
		}
	})
}

// M8: only node ids are shared, never an address-keyed entry.
func TestFix2_M8_AddressKeysNotShared(t *testing.T) {
	hw := fixedHW(map[string]poolHW{})
	st := newTestPoolStats(t, filepath.Join(t.TempDir(), "poolstats.json"))
	for _, m := range []string{"127.0.0.1:40001", "[fe80::1]:4242", "10.0.0.2", "C", "0123456789abcdef"} {
		st.observe(m, "f", 50, 1, 1, featT0, hw)
	}
	got := map[string]bool{}
	for _, e := range st.sharedSummary(featT0.Add(time.Minute), 500) {
		got[e.Node] = true
	}
	for _, bad := range []string{"127.0.0.1:40001", "[fe80::1]:4242", "10.0.0.2"} {
		if got[bad] {
			t.Errorf("address-keyed entry %q shared (finding)", bad)
		}
	}
	for _, good := range []string{"C", "0123456789abcdef"} {
		if !got[good] {
			t.Errorf("node-id entry %q not shared (opposite)", good)
		}
	}
	a := newTestPoolStats(t, filepath.Join(t.TempDir(), "poolstats.json"))
	if n := a.mergeShared("B", []poolSharedEntry{featShared("127.0.0.1:40001", 50, featT0)}, 0, featT0); n != 0 {
		t.Errorf("address-keyed entry accepted from a peer (finding)")
	}
	if n := a.mergeShared("B", []poolSharedEntry{featShared("C", 50, featT0)}, 0, featT0); n != 1 {
		t.Errorf("node-id entry refused (opposite)")
	}
}

// M9: an own rate past the no-cold-prior age is blended with the probe's
// prior instead of being dropped; the store's own prior stays as it is.
func TestFix2_M9_StaleRateBlendsWithProbe(t *testing.T) {
	hw := featHW()
	st := newTestPoolStats(t, filepath.Join(t.TempDir(), "poolstats.json"))
	st.observe("C", "f", 30, 1, 1, featT0, hw)
	at := featT0.Add(30 * time.Hour)
	if _, _, ok := st.prior("C", "f", at, hw); ok {
		t.Fatal("prior() changed: a 30 h rate with no cold prior must stay unused there")
	}
	r, _, w, ok := st.stalePrior("C", "f", at, hw)
	if !ok || math.Abs(r-30) > 0.5 || math.Abs(w-math.Exp2(-2.5)) > 0.01 {
		t.Fatalf("stalePrior = %v w=%v ok=%v; want 30, 2^-2.5 (finding)", r, w, ok)
	}
	if _, _, _, ok := st.stalePrior("C", "f", featT0.Add(8*24*time.Hour), hw); ok {
		t.Fatal("a rate past its max age is still offered (opposite)")
	}
	mk := func(probe bool) *poolManager {
		pm := newPoolManager()
		pm.coresFn = func(string) int { return 4 }
		pm.priorFn = func(string, string) (float64, float64, bool) { return 0, 0, false }
		pm.staleFn = func(string, string) (float64, float64, float64, bool) { return 30, 0.05, 0.25, true }
		pm.probeFn = func(string, string) (float64, float64, bool) { return 1, 0.06, probe }
		return pm
	}
	// Since r2 M-d this node's rate is in items/s too (here scaled from the
	// peer's 30 by the probe ratio 1), so the blend of the aged 30 with the
	// probe prior is 30, not 30 mixed with a core count.
	pm := mk(true)
	want := 0.25*30 + 0.75*pm.localAnchor([]string{"10.0.0.2:4242"}, "f", false)
	if r, _ := pm.peerRate("10.0.0.2:4242", "f"); math.Abs(r-want) > 1e-9 || math.Abs(r-30) > 1e-9 {
		t.Fatalf("with a probe: rate %v, want blend %v = 30 (finding)", r, want)
	}
	pm = mk(false)
	wr, _ := coresPrior(4, pm.localAnchor([]string{"10.0.0.2:4242"}, "f", false))
	if r, _ := pm.peerRate("10.0.0.2:4242", "f"); math.Abs(r-wr) > 1e-9 {
		t.Fatalf("without a probe: rate %v, want the cores prior %v (opposite)", r, wr)
	}
}

// slowDeadPeer answers /health with an error after d, counting the asks.
func slowDeadPeer(t *testing.T, d time.Duration) (string, int, *atomic.Int32) {
	t.Helper()
	var hits atomic.Int32
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/health" {
			hits.Add(1)
			time.Sleep(d)
		}
		http.Error(w, "down", http.StatusServiceUnavailable)
	}))
	t.Cleanup(ts.Close)
	host, port := splitAddr(t, ts.Listener.Addr().String())
	return host, port, &hits
}

// M10: a known peer that did not answer is not asked again by the same
// cold-start cycle, nor twice by two cycles running at once.
func TestFix2_M10_DeadKnownPeerPolledOnce(t *testing.T) {
	t.Run("cold upload, known peer down (finding)", func(t *testing.T) {
		s, discovers := coldServer(t, "me")
		sp := cachedNar(t, s, "m10-env")
		host, port, hits := slowDeadPeer(t, 100*time.Millisecond)
		if err := s.store.SeePath("gone", nodestore.PathLAN, host, port); err != nil {
			t.Fatal(err)
		}
		_ = s.broadcastClosure(sp)
		if n := hits.Load(); n != 1 {
			t.Errorf("dead known peer asked %d times, want 1", n)
		}
		if n := discovers.Load(); n != 1 {
			t.Errorf("discovery ran %d times, want 1", n)
		}
	})
	t.Run("two cycles at once (finding)", func(t *testing.T) {
		s, _ := coldServer(t, "me")
		host, port, hits := slowDeadPeer(t, 300*time.Millisecond)
		if err := s.store.SeePath("gone", nodestore.PathLAN, host, port); err != nil {
			t.Fatal(err)
		}
		var wg sync.WaitGroup
		for i := 0; i < 2; i++ {
			wg.Add(1)
			go func() { defer wg.Done(); s.pollKnownNodes() }()
		}
		wg.Wait()
		if n := hits.Load(); n != 1 {
			t.Errorf("concurrent polls asked the dead peer %d times, want 1", n)
		}
	})
	t.Run("two cycles one after the other (opposite)", func(t *testing.T) {
		s, _ := coldServer(t, "me")
		host, port, hits := slowDeadPeer(t, 0)
		if err := s.store.SeePath("gone", nodestore.PathLAN, host, port); err != nil {
			t.Fatal(err)
		}
		s.pollKnownNodes()
		s.pollKnownNodes()
		if n := hits.Load(); n != 2 {
			t.Errorf("sequential polls asked %d times, want 2", n)
		}
	})
}

// L1: per-peer maps drop what aged out.
func TestFix2_L1_MapsShrink(t *testing.T) {
	t.Run("links (finding + opposite)", func(t *testing.T) {
		resetLinks(t)
		now := fakeClock(t)
		for _, k := range []string{"old1", "old2", "old3"} {
			noteLinkAddr("addr-"+k, k)
			transfer(k, 10*mbit)
		}
		*now = now.Add(50 * time.Minute)
		transfer("recent", 10*mbit)
		done := beginSend("busy") // a request in flight keeps its link
		defer done()
		*now = now.Add(20 * time.Minute) // old* now 70 min old, recent 20 min
		transfer("new", 10*mbit)
		links.Lock()
		defer links.Unlock()
		for _, k := range []string{"old1", "old2", "old3"} {
			if links.m[k] != nil || links.byAddr["addr-"+k] != "" {
				t.Errorf("aged-out link %s kept", k)
			}
		}
		for _, k := range []string{"recent", "new", "busy"} {
			if links.m[k] == nil {
				t.Errorf("live link %s dropped", k)
			}
		}
	})
	t.Run("rate model (finding + opposite)", func(t *testing.T) {
		m := newRateModel()
		now := featT0
		m.now = func() time.Time { return now }
		for _, p := range []string{"p1", "p2", "p3"} {
			m.observe(p, 10, time.Second)
		}
		now = now.Add(50 * time.Minute)
		m.observe("p4", 10, time.Second)
		now = now.Add(20 * time.Minute)
		m.observe("p5", 10, time.Second)
		m.mu.Lock()
		defer m.mu.Unlock()
		if m.byPeer["p1"] != nil || m.byPeer["p2"] != nil || m.byPeer["p3"] != nil {
			t.Errorf("aged-out peers kept: %d keys", len(m.byPeer))
		}
		if m.byPeer["p4"] == nil || m.byPeer["p5"] == nil {
			t.Errorf("live peers dropped")
		}
	})
	t.Run("probe cache (finding + opposite)", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "poolprobe.json")
		c := newProbeCache(path)
		c.ensure("old", featT0, poolHW{}, false, func() (poolProbe, error) { return fix2Probe("old"), nil })
		c.ensure("bad", featT0, poolHW{}, false, func() (poolProbe, error) { return poolProbe{}, os.ErrDeadlineExceeded })
		later := featT0.Add(poolProbeMaxAge + time.Hour)
		c.ensure("new", later, poolHW{}, false, func() (poolProbe, error) { return fix2Probe("new"), nil })
		b, _ := os.ReadFile(path)
		var m map[string]*poolProbe
		if err := json.Unmarshal(b, &m); err != nil {
			t.Fatal(err)
		}
		if m["old"] != nil {
			t.Errorf("probe past its max age still written")
		}
		if m["new"] == nil {
			t.Errorf("fresh probe not written")
		}
		c.mu.Lock()
		_, bad := c.failed["bad"]
		c.mu.Unlock()
		if bad {
			t.Errorf("week-old failure record kept")
		}
	})
	t.Run("history pull times (finding + opposite)", func(t *testing.T) {
		poolLearnMu.Lock()
		poolLearnPull = map[string]time.Time{}
		poolLearnMu.Unlock()
		if !pullDue("k1", featT0) || pullDue("k1", featT0.Add(time.Minute)) {
			t.Fatal("pull cadence changed")
		}
		pullDue("k2", featT0.Add(2*time.Hour))
		poolLearnMu.Lock()
		defer poolLearnMu.Unlock()
		if _, ok := poolLearnPull["k1"]; ok {
			t.Errorf("stale pull time kept")
		}
		if _, ok := poolLearnPull["k2"]; !ok {
			t.Errorf("current pull time dropped")
		}
	})
}

// L2: addresses are built with net.JoinHostPort (IPv6 peers).
func TestFix2_L2_IPv6Addresses(t *testing.T) {
	if got := peerAddr("fe80::1", 4242); got != "[fe80::1]:4242" {
		t.Errorf("IPv6 address %q (finding)", got)
	}
	if got := peerAddr("10.0.0.2", 4242); got != "10.0.0.2:4242" {
		t.Errorf("IPv4 address %q (opposite)", got)
	}
}

// L4: two probe completions never leave the file without the newer entry.
func TestFix2_L4_ProbeCacheWritesInOrder(t *testing.T) {
	path := filepath.Join(t.TempDir(), "poolprobe.json")
	c := newProbeCache(path)
	entered := make(chan struct{})
	var first atomic.Bool
	c.write = func(p string, b []byte) error {
		if first.CompareAndSwap(false, true) {
			close(entered)
			time.Sleep(200 * time.Millisecond) // the first writer is slow to rename
		}
		return writeFileAtomic(p, b)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		c.ensure("A", featT0, poolHW{}, false, func() (poolProbe, error) { return fix2Probe("A"), nil })
	}()
	<-entered
	c.ensure("B", featT0, poolHW{}, false, func() (poolProbe, error) { return fix2Probe("B"), nil })
	<-done
	b, _ := os.ReadFile(path)
	var m map[string]*poolProbe
	if err := json.Unmarshal(b, &m); err != nil {
		t.Fatal(err)
	}
	if m["A"] == nil || m["B"] == nil {
		t.Fatalf("file lost an entry: %s", b)
	}
}

// L6: link totals count only peers in the current set.
func TestFix2_L6_LinkTotalsCurrentPeersOnly(t *testing.T) {
	resetLinks(t)
	fakeClock(t)
	noRTTHook(t)
	transfer("k1", 10e6)
	transfer("k2", 20e6)
	f := linkStatsFields(func(key, addr string) bool { return key == "k1" })
	if math.Abs(float64(f["link_bytes_per_sec"])-10e6) > 1e5 {
		t.Errorf("sum over current peers %d, want 10e6 (finding)", f["link_bytes_per_sec"])
	}
	f = linkStatsFields(nil)
	if math.Abs(float64(f["link_bytes_per_sec"])-30e6) > 1e5 {
		t.Errorf("sum over all %d, want 30e6 (opposite)", f["link_bytes_per_sec"])
	}
}

// L7: the QUIC RTT is read for the address pool traffic takes; a LAN peer
// with an internet connection open is not reported at the internet RTT.
func TestFix2_L7_QUICRTTByPathAddress(t *testing.T) {
	setLinkRTTHook(func(id string) (time.Duration, time.Duration, bool) {
		if id == "C" || id == "127.0.0.1:40001" {
			return 80 * time.Millisecond, time.Millisecond, true
		}
		return 0, 0, false
	})
	t.Cleanup(func() { setLinkRTTHook(nil) })
	if _, _, ok := quicRTT("192.168.1.5:4242", "C"); ok {
		t.Error("LAN path reported at the QUIC path's RTT (finding)")
	}
	if _, _, ok := quicRTT("127.0.0.1:40001", "C"); !ok {
		t.Error("forwarder path lost its QUIC RTT (opposite)")
	}
	if _, _, ok := quicRTT("", "C"); !ok {
		t.Error("unknown address: node id lookup lost (opposite)")
	}
}

// L9 + test gap (the production pinger): pings use the cheap probe route,
// fall back to /health for an older peer, and drop a sample a pool request
// overlapped.
func TestFix2_L9_PingRoute(t *testing.T) {
	withPinger(t)
	noRTTHook(t)
	run := func(t *testing.T, blob bool, sendDuring bool) (paths []string, have bool) {
		resetLinks(t)
		var mu sync.Mutex
		n := 0
		key := "P" + t.Name()
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			mu.Lock()
			paths = append(paths, r.URL.Path)
			n++
			i := n
			mu.Unlock()
			if sendDuring && i == 2 {
				beginSend(key) // a pool request starts while this ping waits
			}
			if r.URL.Path == "/v1/pool/probe/blob" && !blob {
				http.NotFound(w, r)
				return
			}
			w.Write([]byte("{}"))
		}))
		defer ts.Close()
		addr := strings.TrimPrefix(ts.URL, "http://")
		noteLinkAddr(addr, key)
		pingPeer(addr, key)
		links.Lock()
		_, _, have = links.m[key].rtt.estimate(linkNow())
		links.Unlock()
		return paths, have
	}
	t.Run("uses the probe route (finding)", func(t *testing.T) {
		paths, have := run(t, true, false)
		for _, p := range paths {
			if p != "/v1/pool/probe/blob" {
				t.Fatalf("ping hit %q; want only the probe route: %v", p, paths)
			}
		}
		if !have {
			t.Fatal("no RTT recorded")
		}
	})
	t.Run("older peer: /health fallback (opposite)", func(t *testing.T) {
		paths, have := run(t, false, false)
		if !have || paths[len(paths)-1] != "/health" {
			t.Fatalf("fallback paths %v, rtt %v", paths, have)
		}
	})
	t.Run("a send during the GET drops the sample (finding)", func(t *testing.T) {
		if _, have := run(t, true, true); have {
			t.Fatal("a ping overlapped by a pool request was recorded as RTT")
		}
	})
}
