package daemonapi

// FEAT-A case table: join probe (A1), shared history (A2), live load (A3)
// and the ageing every learned estimate is under. Run with
// go test -run FeatA ./internal/daemonapi/

import (
	"bytes"
	"encoding/json"
	"errors"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"github.com/rs/zerolog/log"
)

var featT0 = time.Unix(1_700_000_000, 0)

func featHW() func(string) (poolHW, bool) {
	same := poolHW{Model: "x", Cores: 4, MHz: 3000}
	return fixedHW(map[string]poolHW{"A": same, "B": same, "C": same, "D": same})
}

func shareOf(shares []struct {
	id string
	n  int
}, id string) int {
	for _, s := range shares {
		if s.id == id {
			return s.n
		}
	}
	return 0
}

func planFor(t *testing.T, pm *poolManager, peers []string, items int) []struct {
	id string
	n  int
} {
	t.Helper()
	ch := &chunk{items: make([]json.RawMessage, items), prov: &provenance{}, fnFP: "f"}
	var out []struct {
		id string
		n  int
	}
	for _, s := range pm.planShares(ch, peers, true) {
		out = append(out, struct {
			id string
			n  int
		}{s.Device.ID, s.Items})
	}
	return out
}

// Row: new peer, no history anywhere -> probe runs once; the first plan uses
// the probe's prior, not cores x local rate.
func TestFeatA_NewPeerProbedOnceAndPlanUsesIt(t *testing.T) {
	pc := newProbeCache(filepath.Join(t.TempDir(), "poolprobe.json"))
	calls := 0
	fetch := func() (poolProbe, error) {
		calls++
		return poolProbe{Version: poolProbeVersion, Node: "C", UsableCores: 1, HostCores: 16, Ops: 1e8, OpsPerCore: 1e8, RTTSec: 0.01}, nil
	}
	hw := poolHW{Model: "x", Cores: 16, MHz: 3000}
	for i := 0; i < 2; i++ {
		if _, ok := pc.ensure("C", featT0.Add(time.Duration(i)*time.Minute), hw, true, fetch); !ok {
			t.Fatal("no probe result")
		}
	}
	if calls != 1 {
		t.Fatalf("probe ran %d times, want 1", calls)
	}

	t.Setenv(splitEnv, "measured")
	pm := newPoolManager()
	pm.coresFn = func(string) int { return localCores() } // reports as many cores as we have
	pm.probeFn = func(peer, key string) (float64, float64, bool) { return 0.1, 0.06, true }
	r, _ := pm.peerRate("10.0.0.2:4242", "f")
	want := pm.localRate("f") * 0.1
	if math.Abs(r-want) > 1e-9 {
		t.Fatalf("peer rate %v, want probe prior %v (cores prior would be %v)", r, want, pm.localRate("f"))
	}
}

// Row: the probe over HTTP returns the peer's capacity and measures the link;
// a peer of another wire version is refused. The calibration itself never
// claims more than one core's speed times the usable cores.
func TestFeatA_ProbeOverHTTP(t *testing.T) {
	ver := poolProbeVersion
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/pool/probe", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, poolProbe{Version: ver, Node: "C", UsableCores: 1, HostCores: 16, Ops: 5e8, OpsPerCore: 5e8})
	})
	mux.HandleFunc("/v1/pool/probe/blob", (&Server{}).handlePoolProbeBlob)
	srv := httptest.NewServer(mux)
	defer srv.Close()
	addr := strings.TrimPrefix(srv.URL, "http://")
	p, err := fetchPeerProbe(addr)
	if err != nil {
		t.Fatal(err)
	}
	if p.Ops != 5e8 || p.UsableCores != 1 || p.RTTSec <= 0 || p.LinkBps <= 0 {
		t.Fatalf("probe %+v", p)
	}
	pc := newProbeCache(filepath.Join(t.TempDir(), "poolprobe.json"))
	ver = poolProbeVersion + 1
	if _, ok := pc.ensure("C", featT0, poolHW{}, false, func() (poolProbe, error) { return fetchPeerProbe(addr) }); ok {
		t.Fatal("a probe of another wire version was used")
	}
	ops, per := calibrate(1)
	if !(ops > 0) || ops > per*1+1e-9 {
		t.Fatalf("calibrate(1) = %v ops/s, one core %v", ops, per)
	}
}

// Row: a container capped at 1 CPU on a 16-core host -> usable cores 1.
func TestFeatA_UsableCoresFollowCgroupQuota(t *testing.T) {
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "cpu.max"), []byte("100000 100000\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if got := probeUsableCores(root, "/", 16); got != 1 {
		t.Fatalf("usable cores %v, want 1", got)
	}
	// Opposite: no quota -> the cpuset count.
	if err := os.WriteFile(filepath.Join(root, "cpu.max"), []byte("max 100000\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if got := probeUsableCores(root, "/", 16); got != 16 {
		t.Fatalf("usable cores %v with no quota, want 16", got)
	}
}

// Row: probe < 24 h old -> no new probe; older -> probed again; hardware
// change -> probed again.
func TestFeatA_ProbeCachedFor24h(t *testing.T) {
	path := filepath.Join(t.TempDir(), "poolprobe.json")
	pc := newProbeCache(path)
	calls := 0
	fetch := func() (poolProbe, error) {
		calls++
		return poolProbe{Version: poolProbeVersion, Node: "C", UsableCores: 2, Ops: 2e8, OpsPerCore: 1e8}, nil
	}
	hw := poolHW{Model: "x", Cores: 2, MHz: 3000}
	pc.ensure("C", featT0, hw, true, fetch)
	pc2 := newProbeCache(path) // a daemon restart reads the file
	pc2.ensure("C", featT0.Add(23*time.Hour), hw, true, fetch)
	if calls != 1 {
		t.Fatalf("probe re-ran within 24 h after restart (%d calls)", calls)
	}
	pc2.ensure("C", featT0.Add(25*time.Hour), hw, true, fetch)
	if calls != 2 {
		t.Fatalf("stale probe not refreshed (%d calls)", calls)
	}
	pc2.ensure("C", featT0.Add(25*time.Hour+time.Minute), poolHW{Model: "y", Cores: 8, MHz: 3000}, true, fetch)
	if calls != 3 {
		t.Fatalf("hardware change did not re-probe (%d calls)", calls)
	}
}

// Row: probe fails or times out -> today's prior; logged with the peer id.
// And a probe older than its max age with refresh failing is not used.
func TestFeatA_ProbeFailureFallsBackAndLogs(t *testing.T) {
	var buf bytes.Buffer
	old := log.Logger
	log.Logger = zerolog.New(&buf)
	t.Cleanup(func() { log.Logger = old })

	pc := newProbeCache(filepath.Join(t.TempDir(), "poolprobe.json"))
	fail := func() (poolProbe, error) { return poolProbe{}, errors.New("timeout") }
	if _, ok := pc.ensure("peerC", featT0, poolHW{}, false, fail); ok {
		t.Fatal("failed probe gave a result")
	}
	if !strings.Contains(buf.String(), "peerC") {
		t.Fatalf("failure not logged with the peer id: %q", buf.String())
	}
	good := func() (poolProbe, error) {
		return poolProbe{Version: poolProbeVersion, Node: "peerD", UsableCores: 1, Ops: 1e8, OpsPerCore: 1e8}, nil
	}
	pc.ensure("peerD", featT0, poolHW{}, false, good)
	if _, ok := pc.ensure("peerD", featT0.Add(3*24*time.Hour), poolHW{}, false, fail); !ok {
		t.Fatal("a 3-day-old probe must still serve while refresh fails")
	}
	if _, ok := pc.ensure("peerD", featT0.Add(8*24*time.Hour), poolHW{}, false, fail); ok {
		t.Fatal("a probe past its max age was used")
	}

	pm := newPoolManager()
	pm.coresFn = func(string) int { return 4 }
	pm.probeFn = func(peer, key string) (float64, float64, bool) { return 0, 0, false }
	r, s := pm.peerRate("10.0.0.2:4242", "f")
	wr, ws := coresPrior(4, pm.localRate("f"))
	if r != wr || s != ws {
		t.Fatalf("fallback = %v,%v; want today's cores prior %v,%v", r, s, wr, ws)
	}
}

func featShared(node string, r float64, at time.Time) poolSharedEntry {
	return poolSharedEntry{Node: node, Fn: "f", R: r, N: 5, TLast: at.Unix(), HW: poolHW{Model: "x", Cores: 4, MHz: 3000}}
}

// Row: B has history for (C, f), A has none -> A's prior for f on C is B's rate.
func TestFeatA_SharedHistoryIsAPrior(t *testing.T) {
	hw := featHW()
	b := newTestPoolStats(t, filepath.Join(t.TempDir(), "poolstats.json"))
	for i := 0; i < 4; i++ {
		b.observe("C", "f", 70, 1, 1, featT0.Add(time.Duration(i)*time.Second), hw)
	}
	sum := b.sharedSummary(featT0.Add(time.Minute), 500)
	if len(sum) == 0 {
		t.Fatal("B shares nothing")
	}
	a := newTestPoolStats(t, filepath.Join(t.TempDir(), "poolstats.json"))
	if _, _, ok := a.prior("C", "f", featT0.Add(time.Minute), hw); ok {
		t.Fatal("A has a prior before any exchange")
	}
	a.mergeShared("B", sum, 0, featT0.Add(time.Minute))
	r, _, ok := a.prior("C", "f", featT0.Add(2*time.Minute), hw)
	if !ok || math.Abs(r-70) > 1 {
		t.Fatalf("A's prior for (C,f) = %v,%v; want B's 70", r, ok)
	}
	// What A received is not passed on (no echo between daemons).
	if got := a.sharedSummary(featT0.Add(3*time.Minute), 500); len(got) != 0 {
		t.Fatalf("A re-shares received entries: %+v", got)
	}
}

// Rows: A has its own data for (C, f) -> B's entry does not override it,
// newer or older.
func TestFeatA_SharedNeverOverridesLocal(t *testing.T) {
	hw := featHW()
	a := newTestPoolStats(t, filepath.Join(t.TempDir(), "poolstats.json"))
	for i := 0; i < 4; i++ {
		a.observe("C", "f", 100, 1, 1, featT0.Add(time.Duration(i)*time.Second), hw)
	}
	a.mergeShared("B", []poolSharedEntry{featShared("C", 10, featT0.Add(time.Minute))}, 0, featT0.Add(time.Minute)) // newer
	r, _, _ := a.prior("C", "f", featT0.Add(2*time.Minute), hw)
	if math.Abs(r-100) > 1 {
		t.Fatalf("newer shared entry overrode local data: %v", r)
	}
	a.mergeShared("B", []poolSharedEntry{featShared("C", 10, featT0.Add(-time.Hour))}, 0, featT0.Add(time.Minute)) // older
	r, _, _ = a.prior("C", "f", featT0.Add(2*time.Minute), hw)
	if math.Abs(r-100) > 1 {
		t.Fatalf("older shared entry changed local data: %v", r)
	}
}

// Rows: among shared entries the newest wins; an older one is ignored; one
// past its max age is ignored; a timestamp in the future is clamped (a
// receiver never extends an entry's life).
func TestFeatA_SharedNewestWinsAndAges(t *testing.T) {
	hw := featHW()
	a := newTestPoolStats(t, filepath.Join(t.TempDir(), "poolstats.json"))
	now := featT0
	a.mergeShared("B", []poolSharedEntry{featShared("C", 50, now.Add(-time.Hour))}, 0, now)
	a.mergeShared("D", []poolSharedEntry{featShared("C", 90, now.Add(-2*time.Hour))}, 0, now) // older: ignored
	if r, _, _ := a.prior("C", "f", now, hw); math.Abs(r-50) > 1 {
		t.Fatalf("older shared entry won: %v", r)
	}
	a.mergeShared("D", []poolSharedEntry{featShared("C", 80, now.Add(-time.Minute))}, 0, now) // newer: wins
	if r, _, _ := a.prior("C", "f", now, hw); math.Abs(r-80) > 1 {
		t.Fatalf("newer shared entry ignored: %v", r)
	}
	a2 := newTestPoolStats(t, filepath.Join(t.TempDir(), "poolstats.json"))
	a2.mergeShared("B", []poolSharedEntry{featShared("C", 50, now.Add(-4*24*time.Hour))}, 0, now)
	if _, _, ok := a2.prior("C", "f", now, hw); ok {
		t.Fatal("shared entry past its max age used")
	}
	a3 := newTestPoolStats(t, filepath.Join(t.TempDir(), "poolstats.json"))
	a3.mergeShared("B", []poolSharedEntry{featShared("C", 50, now.Add(48*time.Hour))}, 0, now)
	got := a3.shared[poolStatKey("C", "f")]
	if got == nil || got.TLast > now.Unix() {
		t.Fatalf("future timestamp not clamped: %+v", got)
	}
}

func featLoadPM(busy float64, at time.Time) *poolManager {
	pm := newPoolManager()
	pm.coresFn = func(string) int { return 4 }
	pm.loadFn = func(peer string) (float64, time.Time, bool) {
		if peer == "10.0.0.2:4242" {
			return busy, at, true
		}
		return 0, time.Now(), true
	}
	return pm
}

// Row: a peer at 90% CPU from another process (fresh load) -> its share
// shrinks against an idle peer's.
func TestFeatA_BusyPeerShareShrinks(t *testing.T) {
	t.Setenv(splitEnv, "measured")
	peers := []string{"10.0.0.2:4242", "10.0.0.3:4242"}
	idle := planFor(t, featLoadPM(0, time.Now()), peers, 400)
	busy := planFor(t, featLoadPM(90, time.Now()), peers, 400)
	if shareOf(busy, peers[0]) >= shareOf(idle, peers[0]) {
		t.Fatalf("busy peer share %d, idle %d: want smaller", shareOf(busy, peers[0]), shareOf(idle, peers[0]))
	}
	if shareOf(busy, peers[0]) >= shareOf(busy, peers[1]) {
		t.Fatalf("busy peer %d >= idle peer %d", shareOf(busy, peers[0]), shareOf(busy, peers[1]))
	}
}

// Row: load sample stale (> fresh window) -> ignored.
func TestFeatA_StaleLoadIgnored(t *testing.T) {
	t.Setenv(splitEnv, "measured")
	peers := []string{"10.0.0.2:4242", "10.0.0.3:4242"}
	idle := planFor(t, featLoadPM(0, time.Now()), peers, 400)
	stale := planFor(t, featLoadPM(90, time.Now().Add(-poolLoadFresh-time.Second)), peers, 400)
	if shareOf(stale, peers[0]) != shareOf(idle, peers[0]) {
		t.Fatalf("stale load changed the share: %d vs %d", shareOf(stale, peers[0]), shareOf(idle, peers[0]))
	}
}

// Row (ageing): a machine slow for 2 h, then no runs for 2 days -> the next
// plan does not use the slow rate.
func TestFeatA_SlowSpellForgottenAfterTwoIdleDays(t *testing.T) {
	hw := featHW()
	st := newTestPoolStats(t, filepath.Join(t.TempDir(), "poolstats.json"))
	at := featT0
	for i := 0; i < 5; i++ { // normal: 100 items/s on C and D
		st.observe("C", "f", 100, 1, 1, at.Add(time.Duration(i)*time.Second), hw)
		st.observe("D", "f", 100, 1, 1, at.Add(time.Duration(i)*time.Second), hw)
	}
	for run := 0; run < 4; run++ { // 2 h slow on C: runs every 30 min at 10 items/s
		rt := at.Add(time.Hour + time.Duration(run)*30*time.Minute)
		for i := 0; i < 4; i++ {
			st.observe("C", "f", 10, 1, 1, rt.Add(time.Duration(i)*time.Second), hw)
		}
	}
	slowEnd := at.Add(3 * time.Hour)
	if r, _, _ := st.prior("C", "f", slowEnd, hw); r > 30 {
		t.Fatalf("slow spell not learned: %v", r)
	}
	// D keeps running normally; two days later C's prior is near normal.
	for i := 0; i < 3; i++ {
		st.observe("D", "f", 100, 1, 1, slowEnd.Add(48*time.Hour+time.Duration(i)*time.Second), hw)
	}
	r, _, ok := st.prior("C", "f", slowEnd.Add(48*time.Hour+time.Minute), hw)
	if !ok || r < 80 {
		t.Fatalf("2 days later C's prior = %v,%v; the slow rate still decides", r, ok)
	}
	// With nothing to decay toward, a 2-day-old rate is not used at all.
	st2 := newTestPoolStats(t, filepath.Join(t.TempDir(), "poolstats.json"))
	for i := 0; i < 4; i++ {
		st2.observe("C", "f", 10, 1, 1, at.Add(time.Duration(i)*time.Second), hw)
	}
	if r, _, ok := st2.prior("C", "f", at.Add(48*time.Hour), hw); ok {
		t.Fatalf("2-day-old rate %v used with no fresher evidence", r)
	}
	if _, _, ok := st2.prior("C", "f", at.Add(time.Hour), hw); !ok {
		t.Fatal("an hour-old rate must still be used")
	}
}

// Row (ageing): a single outlier sample moves the estimate little.
func TestFeatA_SingleOutlierMovesLittle(t *testing.T) {
	hw := featHW()
	for _, outlier := range []float64{10, 1000} {
		st := newTestPoolStats(t, filepath.Join(t.TempDir(), "poolstats.json"))
		for run := 0; run < 3; run++ {
			for i := 0; i < 5; i++ {
				st.observe("C", "f", 100, 1, 1, featT0.Add(time.Duration(run)*10*time.Minute+time.Duration(i)*time.Second), hw)
			}
		}
		st.observe("C", "f", int(outlier), 1, 1, featT0.Add(40*time.Minute), hw) // one-part run
		r, _, _ := st.prior("C", "f", featT0.Add(50*time.Minute), hw)
		if math.Abs(r-100)/100 > 0.05 {
			t.Fatalf("one sample at %v moved the rate to %v", outlier, r)
		}
	}
}

// Row (ageing): degraded for 3 h, then normal -> back near normal within a
// few samples.
func TestFeatA_RecoversWithinFewSamples(t *testing.T) {
	hw := featHW()
	st := newTestPoolStats(t, filepath.Join(t.TempDir(), "poolstats.json"))
	for i := 0; i < 5; i++ {
		st.observe("C", "f", 100, 1, 1, featT0.Add(time.Duration(i)*time.Second), hw)
	}
	for run := 0; run < 6; run++ { // 3 h at 10% speed
		rt := featT0.Add(10*time.Minute + time.Duration(run)*30*time.Minute)
		for i := 0; i < 4; i++ {
			st.observe("C", "f", 10, 1, 1, rt.Add(time.Duration(i)*time.Second), hw)
		}
	}
	back := featT0.Add(4 * time.Hour)
	for i := 0; i < 3; i++ {
		st.observe("C", "f", 100, 1, 1, back.Add(time.Duration(i)*time.Second), hw)
	}
	if r, _, _ := st.prior("C", "f", back.Add(5*time.Second), hw); math.Abs(r-100)/100 > 0.2 {
		t.Fatalf("3 normal samples after a slow spell: rate %v, want ~100", r)
	}
	// And the next run starts from the recovered rate.
	if r, _, _ := st.prior("C", "f", back.Add(time.Hour), hw); math.Abs(r-100)/100 > 0.2 {
		t.Fatalf("next run starts from %v, want ~100", r)
	}
}

// Row (ageing): an entry older than its max age is ignored and dropped.
func TestFeatA_EntryPastMaxAgeIgnored(t *testing.T) {
	hw := featHW()
	st := newTestPoolStats(t, filepath.Join(t.TempDir(), "poolstats.json"))
	st.observe("C", "f", 100, 1, 1, featT0, hw)
	st.observe("D", "f", 100, 1, 1, featT0, hw)
	if _, _, ok := st.prior("C", "f", featT0.Add(poolStatsMaxAge+time.Hour), hw); ok {
		t.Fatal("entry past max age used")
	}
	if _, ok := st.entries[poolStatKey("C", "f")]; ok {
		t.Fatal("entry past max age kept")
	}
}

// Rows (ageing, in-daemon ring): one outlier among steady samples moves the
// fit little; three agreeing fresh samples after a slow spell dominate;
// samples past the ring's max age are not used.
func TestFeatA_RingIsRobustAndAges(t *testing.T) {
	now := featT0
	m := newRateModel()
	m.now = func() time.Time { return now }
	for i := 0; i < obsWindow-1; i++ {
		m.observe("p", 100, time.Second)
	}
	m.observe("p", 100, 10*time.Second) // one outlier
	if r, _, _ := m.fit("p"); math.Abs(r-100)/100 > 0.1 {
		t.Fatalf("one outlier moved the ring rate to %v", r)
	}
	m2 := newRateModel()
	m2.now = func() time.Time { return now }
	for i := 0; i < obsWindow; i++ {
		m2.observe("p", 100, 10*time.Second) // slow spell
	}
	for i := 0; i < 3; i++ {
		m2.observe("p", 100, time.Second)
	}
	if r, _, _ := m2.fit("p"); math.Abs(r-100)/100 > 0.2 {
		t.Fatalf("3 fresh samples after a slow spell: rate %v, want ~100", r)
	}
	now = now.Add(rateObsMaxAge + time.Minute)
	if _, _, ok := m2.fit("p"); ok {
		t.Fatal("samples past the ring's max age still fitted")
	}
}
