package daemonapi

// Pool speed stats kept across runs (C22; U18 calls from pool.go). Keyed by
// machine key and function fingerprint, never by address: an internet peer's
// address is a forwarder port that changes. Design and constants: research R8
// "Recommended design" steps 1-3.
//
// DECIDED: hand-rolled. Dask's and Ray's runtime stats live inside their
// schedulers and are not usable as libraries (R8 "Reuse comparison").

import (
	"encoding/json"
	"errors"
	"io/fs"
	"math"
	"net"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/rs/zerolog/log"

	"github.com/pipedpeer/pipedpeer/internal/userdir"
)

const (
	poolStatsAlpha = 0.22 // 2/(N+1), N = 8: today's obsWindow
	poolStatsBeta  = 0.25 // deviation gain (RFC 6298 RTTVAR)
	// A measured rate's weight against the cold prior halves every 12 h: a
	// co-tenant or a throttled spell lasts hours, so yesterday's number is
	// worth a quarter by the next morning and nothing after two idle days.
	poolStatsHalfLife = 12 * time.Hour
	// With no cold prior to decay toward, a rate older than this is not used
	// (the plan falls back to the probe or the core-count guess)...
	poolStatsNoColdAge = 24 * time.Hour
	// ...and any entry this old is dropped: no learned value lives forever.
	poolStatsMaxAge = 7 * 24 * time.Hour
	// Shared (second-hand) entries are trusted for less long.
	poolSharedMaxAge = 3 * 24 * time.Hour
	// A run's first part may reset a prior that is older than this (Dask's
	// 2x rule); a fresher measured prior is only moved by agreeing samples.
	poolStatsFreshSeed = poolStatsHalfLife
	// Per-sample influence is clipped at poolStatsClip deviations; poolStatsShiftN
	// agreeing samples beyond poolStatsShiftDev deviations are a level shift.
	poolStatsClip     = 2.0
	poolStatsShiftDev = 3.0
	poolStatsShiftN   = 2
	// The deviation never drops below this share of the rate, so ordinary
	// noise does not count as a shift.
	poolStatsDevFloor = 0.05
	// Weight of the persisted rate, in parts, when a run folds in (aged).
	poolStatsFoldPseudo = 2.0
	poolStatsMaxKeys    = 1000
	poolSharedMaxSend   = 500
	// A shared rate more than this factor away from this daemon's own
	// measurement of the same machine and function is not used: first-hand
	// data outvotes second-hand. Nothing else vetoes a peer's measurement;
	// an estimate scaled from another machine is a guess, not a check
	// (review r2 M-c: a GPU box measured at 5000 items/s was planned at the
	// 150 a CPU box scaled to). Past poolSharedMaxRate items/s an entry is
	// not accepted at all (no Python function runs a billion items a second).
	poolSharedPlausible = 10.0
	poolSharedMaxRate   = 1e9
	// The speed index stays in this band. It is a safety bound, not a
	// model: an unbounded index once compounded to +Inf (review H1), but a
	// 64-core box running 4-item parts uses 1/16 of its cores x MHz, and a
	// container at a tenth of the host's CPU reports the host's cores, so
	// real mixes reach 1/16 and below (review r2 L-a).
	poolSpeedMin      = 0.01
	poolSpeedMax      = 100.0
	poolStatsOverhead = 0.05 // assumed dispatch floor until o is measured
	// A run is the stretch of parts with no gap longer than this; the next
	// part after a longer gap starts a new run and folds the last one in.
	poolStatsRunGap  = 5 * time.Minute
	poolStatsSaveLag = 2 * time.Second
	poolStatsAnyFn   = "*" // per-machine entry holding the speed index
)

// poolHW is what invalidates an entry: a different CPU makes every measured
// rate meaningless.
type poolHW struct {
	Model string  `json:"cpu_model"`
	Cores int     `json:"cpu_cores"`
	MHz   float64 `json:"cpu_mhz"`
}

func (h poolHW) score() float64 { return float64(h.Cores) * h.MHz }

// same ignores clock jitter: some kernels report the current, not the
// rated, frequency.
func (h poolHW) same(o poolHW) bool {
	if h.Model != o.Model || h.Cores != o.Cores {
		return false
	}
	if h.MHz == 0 || o.MHz == 0 {
		return h.MHz == o.MHz
	}
	return math.Abs(h.MHz-o.MHz) <= 0.1*math.Max(h.MHz, o.MHz)
}

type poolStatEntry struct {
	R     float64 `json:"r"`     // items/s, persisted across runs
	Dev   float64 `json:"dev_r"` // mean deviation of r
	O     float64 `json:"o"`     // warm per-part overhead, s
	N     int     `json:"n"`
	TLast int64   `json:"t_last"` // unix s
	HW    poolHW  `json:"hw"`
	// The run in progress; folded into R/O when the next run starts.
	RunR float64 `json:"run_r,omitempty"`
	RunO float64 `json:"run_o,omitempty"`
	RunN int     `json:"run_n,omitempty"`
	// TR is when R was last folded (unix s): its age decides its weight.
	TR int64 `json:"t_r,omitempty"`
	// RunFresh: the run was seeded from a measured rate younger than
	// poolStatsFreshSeed, so its first part may not reset it.
	RunFresh bool `json:"run_fresh,omitempty"`
	// RunShift: the run saw a level shift; its rate replaces R on fold.
	RunShift bool `json:"run_shift,omitempty"`
	// ShiftR/ShiftN: consecutive samples beyond poolStatsShiftDev
	// deviations on the same side, and their mean.
	ShiftR float64 `json:"shift_r,omitempty"`
	ShiftN int     `json:"shift_n,omitempty"`
	// S is the machine's speed index (only on the poolStatsAnyFn entry):
	// measured rate over what cores x MHz predicts from other machines.
	S float64 `json:"s,omitempty"`
}

func (e *poolStatEntry) live(now time.Time) bool {
	return e.RunN > 0 && now.Unix()-e.TLast <= int64(poolStatsRunGap/time.Second)
}

// fold ends the last run. The persisted rate counts as poolStatsFoldPseudo
// parts, halved per half-life of age, against the run's parts: a one-part
// run moves a fresh rate by a third at most (it was already clipped inside
// the run), a long run or an old rate lets the run decide, and a run that
// saw a level shift replaces the rate.
func (e *poolStatEntry) fold() {
	if e.RunN == 0 {
		return
	}
	if e.R == 0 || e.RunShift {
		e.R, e.O = e.RunR, e.RunO
	} else {
		age := time.Duration(max(0, e.TLast-e.TR)) * time.Second
		pw := poolStatsFoldPseudo * ageWeight(age, poolStatsHalfLife)
		nw := float64(e.RunN)
		e.R = (pw*e.R + nw*e.RunR) / (pw + nw)
		e.O = (pw*e.O + nw*e.RunO) / (pw + nw)
	}
	e.TR = e.TLast
	e.RunR, e.RunO, e.RunN = 0, 0, 0
	e.RunFresh, e.RunShift, e.ShiftR, e.ShiftN = false, false, 0, 0
}

// ageWeight is 2^(-age/halfLife): 1 when new, 1/2 after one half-life.
func ageWeight(age, halfLife time.Duration) float64 {
	if age <= 0 {
		return 1
	}
	return math.Exp2(-age.Hours() / halfLife.Hours())
}

// aged is the persisted rate as seen at now: blended toward cold by age,
// or, with no cold prior, used only while younger than poolStatsNoColdAge.
// e must be folded.
func (e *poolStatEntry) aged(now time.Time, cold float64, coldOK bool) (float64, bool) {
	if e.R <= 0 {
		return 0, false
	}
	age := now.Sub(time.Unix(e.rTime(), 0))
	if coldOK {
		w := ageWeight(age, poolStatsHalfLife)
		return w*e.R + (1-w)*cold, true
	}
	if age > poolStatsNoColdAge {
		return 0, false
	}
	return e.R, true
}

// rTime is when R was measured: TR, or TLast for files written before TR.
func (e *poolStatEntry) rTime() int64 {
	if e.TR > 0 {
		return e.TR
	}
	return e.TLast
}

// rate is the best current estimate: the live run's, else the persisted one.
func (e *poolStatEntry) rate(now time.Time) float64 {
	if e.live(now) {
		return e.RunR
	}
	return e.R
}

func poolStatKey(machine, fn string) string { return machine + "\x00" + fn }

// finitePos: a usable rate, never NaN or an infinity.
func finitePos(x float64) bool { return x > 0 && !math.IsInf(x, 0) && !math.IsNaN(x) }

func finite(xs ...float64) bool {
	for _, x := range xs {
		if math.IsNaN(x) || math.IsInf(x, 0) {
			return false
		}
	}
	return true
}

// finite reports whether every number in e can be persisted and planned with.
func (e *poolStatEntry) finite() bool {
	return finite(e.R, e.Dev, e.O, e.RunR, e.RunO, e.ShiftR, e.S)
}

// isNodeKey: a node id, not an address fallback key (pm.key falls back to
// the peer's address, which on another machine names another node).
func isNodeKey(m string) bool {
	if m == "" || net.ParseIP(strings.Trim(m, "[]")) != nil {
		return false
	}
	_, _, err := net.SplitHostPort(m)
	return err != nil
}

type poolStatsStore struct {
	path    string
	mu      sync.Mutex
	entries map[string]*poolStatEntry
	timer   *time.Timer
	// shared holds what trusted peers measured (A2), keyed like entries,
	// persisted next to path as poolshared.json. Only a prior: consulted
	// for a (node, fn) only while this daemon has no usable rate of its own
	// for it, and never blended into one.
	shared     map[string]*poolStatEntry
	sharedPath string
	// capOf is a machine's probed capacity (poolprobe.go), nil when no
	// probe cache is bound (tests): cold priors then scale by cores x MHz.
	capOf func(machine string) (float64, bool)
	// self is this daemon's node id: its speed index is 1 by definition,
	// the anchor every other machine's index is relative to (review r2
	// L-i). "" (tests) leaves every index free.
	self string
}

// One store per file: tests run several Servers in one process.
var poolStatsStores sync.Map // path -> *poolStatsStore

func openPoolStats(path string) *poolStatsStore {
	if v, ok := poolStatsStores.Load(path); ok {
		return v.(*poolStatsStore)
	}
	st := &poolStatsStore{path: path, entries: map[string]*poolStatEntry{},
		sharedPath: filepath.Join(filepath.Dir(path), "poolshared.json"), shared: map[string]*poolStatEntry{}}
	st.entries = readPoolStatsFile(path)
	st.shared = readPoolStatsFile(st.sharedPath)
	clampFuture(st.entries, time.Now(), path)
	clampFuture(st.shared, time.Now(), st.sharedPath)
	v, _ := poolStatsStores.LoadOrStore(path, st)
	return v.(*poolStatsStore)
}

func readPoolStatsFile(path string) map[string]*poolStatEntry {
	m := map[string]*poolStatEntry{}
	b, err := os.ReadFile(path)
	switch {
	case errors.Is(err, fs.ErrNotExist):
	case err != nil:
		log.Warn().Err(err).Str("path", path).Msg("pool stats unreadable; starting without priors")
	default:
		if err := json.Unmarshal(b, &m); err != nil {
			log.Warn().Err(err).Str("path", path).Msg("pool stats corrupt; starting without priors")
			m = map[string]*poolStatEntry{}
		}
	}
	return m
}

// dropNonFinite removes entries holding NaN or an infinity, which JSON
// cannot carry and no plan may use; st.mu held.
func dropNonFinite(m map[string]*poolStatEntry, path string) {
	for k, e := range m {
		if e != nil && e.finite() {
			continue
		}
		machine, fn := splitPoolStatKey(k)
		log.Error().Str("path", path).Str("machine", machine).Str("fn", fn).
			Msg("pool stats: entry holds a non-finite value; not persisting it and dropping it")
		delete(m, k)
	}
}

func (st *poolStatsStore) save() error {
	st.mu.Lock()
	dropNonFinite(st.entries, st.path)
	dropNonFinite(st.shared, st.sharedPath)
	b, err := json.Marshal(st.entries)
	var sb []byte
	if err == nil {
		sb, err = json.Marshal(st.shared)
	}
	st.mu.Unlock()
	if err != nil {
		return err
	}
	if err := writeFileAtomic(st.path, b); err != nil {
		return err
	}
	return writeFileAtomic(st.sharedPath, sb)
}

// writeFileAtomic writes b to path through a temp file and a rename.
func writeFileAtomic(path string, b []byte) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	f, err := os.CreateTemp(dir, "."+filepath.Base(path)+"-*")
	if err != nil {
		return err
	}
	if _, err := f.Write(b); err != nil {
		f.Close()
		os.Remove(f.Name())
		return err
	}
	if err := f.Close(); err != nil {
		os.Remove(f.Name())
		return err
	}
	return os.Rename(f.Name(), path)
}

// saveSoon batches the writes of one map's parts into one; st.mu held.
func (st *poolStatsStore) saveSoon() {
	if st.timer != nil {
		return
	}
	st.timer = time.AfterFunc(poolStatsSaveLag, func() {
		st.mu.Lock()
		st.timer = nil
		st.mu.Unlock()
		if err := st.save(); err != nil {
			log.Warn().Err(err).Str("path", st.path).Msg("could not save pool stats")
		}
	})
}

// get returns the entry, dropping it when the machine's hardware changed
// or it is past poolStatsMaxAge; st.mu held.
func (st *poolStatsStore) get(machine, fn string, cur poolHW, curOK bool, now time.Time) *poolStatEntry {
	k := poolStatKey(machine, fn)
	e := st.entries[k]
	if e != nil && curOK && !e.HW.same(cur) {
		log.Info().Str("machine", machine).Str("fn", fn).Str("was", e.HW.Model).Str("now", cur.Model).
			Msg("pool stats: hardware changed, dropping measured rate")
		delete(st.entries, k)
		return nil
	}
	if e != nil && now.Sub(time.Unix(e.TLast, 0)) > poolStatsMaxAge {
		log.Info().Str("machine", machine).Str("fn", fn).Time("last", time.Unix(e.TLast, 0)).
			Msg("pool stats: measured rate past its max age, dropping it")
		delete(st.entries, k)
		return nil
	}
	return e
}

// put inserts e, evicting the least recently used entry over the bound; st.mu held.
func (st *poolStatsStore) put(machine, fn string, e *poolStatEntry) {
	k := poolStatKey(machine, fn)
	if _, ok := st.entries[k]; !ok && len(st.entries) >= poolStatsMaxKeys {
		// ponytail: O(n) scan per insert at 1000 keys; a heap if the bound grows.
		var oldK string
		var oldT int64 = math.MaxInt64
		for kk, ee := range st.entries {
			if ee.TLast < oldT {
				oldK, oldT = kk, ee.TLast
			}
		}
		delete(st.entries, oldK)
	}
	st.entries[k] = e
}

// hwBest is the freshest other machine's entry for fn that a cold prior
// can scale from; st.mu held.
func (st *poolStatsStore) hwBest(machine, fn string, cur poolHW, now time.Time, hwOf func(string) (poolHW, bool)) (*poolStatEntry, string, bool) {
	if cur.score() <= 0 {
		return nil, "", false
	}
	var best *poolStatEntry
	var bestM string
	for k, e := range st.entries {
		m, f := splitPoolStatKey(k)
		if f != fn || m == machine || e.HW.score() <= 0 || e.rate(now) <= 0 {
			continue
		}
		if now.Sub(time.Unix(e.TLast, 0)) > poolStatsNoColdAge {
			continue // too old to scale from
		}
		if h, ok := hwOf(m); ok && !e.HW.same(h) {
			continue // that machine changed; its entry goes on its next use
		}
		if !finitePos(e.rate(now)) {
			continue
		}
		// This node first (its index is the fixed 1), else the freshest:
		// a reference that switches machine part by part made the index
		// jitter (review r2 L-i).
		if best == nil || (m == st.self && bestM != st.self) || (bestM != st.self && e.TLast > best.TLast) {
			best, bestM = e, m
		}
	}
	return best, bestM, best != nil
}

// hwScaled is the best other machine's rate for fn scaled to machine by
// cores x MHz and that other machine's speed index, without machine's own:
// what machine would do if it were average. st.mu held.
func (st *poolStatsStore) hwScaled(machine, fn string, cur poolHW, now time.Time, hwOf func(string) (poolHW, bool)) (float64, string, bool) {
	best, bestM, ok := st.hwBest(machine, fn, cur, now, hwOf)
	if !ok {
		return 0, "", false
	}
	return best.rate(now) * cur.score() / best.HW.score() / st.speed(bestM, now), bestM, true
}

// hwPrior is the cold-start rate for fn on machine: the same function's
// rate on another machine, scaled by both machines' probed capacities when
// both were probed, else by cores x MHz and both speed indexes. st.mu held.
func (st *poolStatsStore) hwPrior(machine, fn string, cur poolHW, now time.Time, hwOf func(string) (poolHW, bool)) (float64, bool) {
	best, bestM, ok := st.hwBest(machine, fn, cur, now, hwOf)
	if !ok {
		return 0, false
	}
	if st.capOf != nil {
		// Both machines probed: their measured capacities replace the
		// cores x MHz guess and the speed index it needs.
		cm, okM := st.capOf(machine)
		cb, okB := st.capOf(bestM)
		if okM && okB && cm > 0 && cb > 0 {
			return best.rate(now) * cm / cb, true
		}
	}
	r, _, _ := st.hwScaled(machine, fn, cur, now, hwOf)
	r *= st.speed(machine, now)
	return r, finitePos(r)
}

// speed is the machine's speed index, decaying toward 1 (this node's
// level) with age; this node's own is 1.
func (st *poolStatsStore) speed(machine string, now time.Time) float64 {
	if machine != "" && machine == st.self {
		return 1
	}
	if e := st.entries[poolStatKey(machine, poolStatsAnyFn)]; e != nil && finitePos(e.S) {
		w := ageWeight(now.Sub(time.Unix(e.TLast, 0)), poolStatsHalfLife)
		return 1 + (e.S-1)*w
	}
	return 1
}

// coldPrior is the prior for fn on machine when this daemon has no
// measurement of its own: a trusted peer's (A2), aged toward the scaled
// rate of another machine, else that scaled rate. st.mu held.
func (st *poolStatsStore) coldPrior(machine, fn string, cur poolHW, curOK bool, now time.Time, hwOf func(string) (poolHW, bool)) (float64, bool) {
	hw, hwOK := st.hwPrior(machine, fn, cur, now, hwOf)
	k := poolStatKey(machine, fn)
	se := st.shared[k]
	if se == nil {
		return hw, hwOK
	}
	if curOK && se.HW.Cores > 0 && !se.HW.same(cur) {
		log.Info().Str("machine", machine).Str("fn", fn).Msg("pool stats: shared entry is for other hardware; dropping it")
		delete(st.shared, k)
		return hw, hwOK
	}
	age := now.Sub(time.Unix(se.TLast, 0))
	if age > poolSharedMaxAge {
		delete(st.shared, k)
		return hw, hwOK
	}
	if own, bad := st.ownConflict(k, se, now); bad {
		log.Warn().Str("machine", machine).Str("fn", fn).Float64("shared", se.R).Float64("own", own).
			Msg("pool stats: shared rate disagrees over 10x with this node's own measurement of the same machine; dropping it")
		delete(st.shared, k)
		return hw, hwOK
	}
	if hwOK {
		w := ageWeight(age, poolStatsHalfLife)
		return w*se.R + (1-w)*hw, true
	}
	if age > poolStatsNoColdAge {
		return 0, false
	}
	return se.R, true
}

// ownConflict reports whether a shared entry for key k is more than
// poolSharedPlausible from this daemon's own measurement of the same machine
// and function on the same hardware, at any age up to poolStatsMaxAge; own
// is that measurement. st.mu held.
func (st *poolStatsStore) ownConflict(k string, se *poolStatEntry, now time.Time) (own float64, bad bool) {
	e := st.entries[k]
	if e == nil || now.Sub(time.Unix(e.TLast, 0)) > poolStatsMaxAge {
		return 0, false
	}
	if e.HW.Cores > 0 && se.HW.Cores > 0 && !e.HW.same(se.HW) {
		return 0, false
	}
	own = e.R
	if e.RunN > 0 {
		own = e.RunR // the newest run, folded or not
	}
	if !finitePos(own) {
		return 0, false
	}
	return own, se.R > own*poolSharedPlausible || se.R < own/poolSharedPlausible
}

// clampFuture dates now any entry stamped more than a minute ahead of now:
// written before the local clock stepped back, it would otherwise stay
// fresh for the step's length on top (review r2 L-h).
func clampFuture(m map[string]*poolStatEntry, now time.Time, path string) {
	lim, n := now.Add(time.Minute).Unix(), 0
	for _, e := range m {
		if e.TLast > lim {
			e.TLast = now.Unix()
			n++
		}
		if e.TR > lim {
			e.TR = now.Unix()
		}
	}
	if n > 0 {
		log.Warn().Int("entries", n).Str("path", path).Msg("pool stats: entries stamped in the future (local clock stepped back?); dated now")
	}
}

func splitPoolStatKey(k string) (machine, fn string) {
	for i := 0; i < len(k); i++ {
		if k[i] == 0 {
			return k[:i], k[i+1:]
		}
	}
	return k, ""
}

func (st *poolStatsStore) prior(machine, fn string, now time.Time, hwOf func(string) (poolHW, bool)) (float64, float64, bool) {
	cur, curOK := hwOf(machine)
	st.mu.Lock()
	defer st.mu.Unlock()
	cold, coldOK := st.coldPrior(machine, fn, cur, curOK, now, hwOf)
	e := st.get(machine, fn, cur, curOK, now)
	if e == nil {
		if !coldOK {
			return 0, 0, false
		}
		return cold, poolStatsOverhead, true
	}
	if e.live(now) {
		return e.RunR, e.RunO, true
	}
	e.fold()
	o := e.O
	if o <= 0 {
		o = poolStatsOverhead
	}
	// This daemon's own rate ages toward what its own measurements scale
	// to, never toward a peer's shared entry (review M1); a shared entry is
	// used only once the own rate is no longer usable.
	hw, hwOK := st.hwPrior(machine, fn, cur, now, hwOf)
	r, ok := e.aged(now, hw, hwOK)
	if !ok {
		return cold, poolStatsOverhead, coldOK
	}
	return r, o, true
}

// stalePrior is this daemon's own rate for fn on machine at any age up to
// poolStatsMaxAge, with its age weight (1 new, 1/2 per poolStatsHalfLife):
// what the plan blends with the join probe's prior once prior() no longer
// uses it (review M9). ok=false with no own entry.
func (st *poolStatsStore) stalePrior(machine, fn string, now time.Time, hwOf func(string) (poolHW, bool)) (r, o, w float64, ok bool) {
	cur, curOK := hwOf(machine)
	st.mu.Lock()
	defer st.mu.Unlock()
	e := st.get(machine, fn, cur, curOK, now)
	if e == nil {
		return 0, 0, 0, false
	}
	if e.live(now) {
		o = e.RunO
		if o <= 0 {
			o = poolStatsOverhead // a run with no overhead measured yet
		}
		return e.RunR, o, 1, finitePos(e.RunR)
	}
	// Fold a copy: a read path never writes the store (review r2 L-j).
	c := *e
	c.fold()
	if !finitePos(c.R) {
		return 0, 0, 0, false
	}
	o = c.O
	if o <= 0 {
		o = poolStatsOverhead
	}
	return c.R, o, ageWeight(now.Sub(time.Unix(c.rTime(), 0)), poolStatsHalfLife), true
}

func (st *poolStatsStore) observe(machine, fn string, items int, computeSec, elapsedSec float64, now time.Time, hwOf func(string) (poolHW, bool)) {
	if items <= 0 || computeSec <= 0 {
		return
	}
	x := float64(items) / computeSec
	ov := math.Max(0, elapsedSec-computeSec)
	if !finitePos(x) || !finite(ov) {
		log.Warn().Str("machine", machine).Str("fn", fn).Int("items", items).Float64("compute_s", computeSec).
			Float64("elapsed_s", elapsedSec).Msg("pool stats: part timing gives a non-finite rate; not recorded")
		return
	}
	cur, curOK := hwOf(machine)
	st.mu.Lock()
	defer st.mu.Unlock()
	cold, coldOK := st.coldPrior(machine, fn, cur, curOK, now, hwOf)
	hw, hwOK := st.hwPrior(machine, fn, cur, now, hwOf)
	e := st.get(machine, fn, cur, curOK, now)
	if e == nil {
		e = &poolStatEntry{}
		st.put(machine, fn, e)
	}
	if !e.live(now) {
		e.fold()
		// Seed the run with the aged prior as one pseudo-observation: the
		// own rate aged toward the hardware prior (never a shared entry,
		// M1), else the cold prior.
		e.RunR, e.RunO = 0, e.O
		if r, ok := e.aged(now, hw, hwOK); ok {
			e.RunR = r
			e.RunFresh = now.Sub(time.Unix(e.rTime(), 0)) < poolStatsFreshSeed
		} else if coldOK {
			e.RunR = cold
		}
	}
	e.update(x, ov)
	e.RunN++
	e.N++
	e.TLast = now.Unix()
	if curOK {
		e.HW = cur
	}
	if machine == st.self && st.self != "" {
		// This node's index is the anchor (1): not learned.
	} else if base, _, ok := st.hwScaled(machine, fn, cur, now, hwOf); ok && finitePos(base) {
		// Speed index: what this machine does beyond its cores x MHz. The
		// reference never contains this machine's own index, so the index
		// settles at the measured ratio (an EWMA with a fixed point); a
		// reference that did contain it multiplied it by the same factor on
		// every part (review H1).
		ratio := math.Max(poolSpeedMin, math.Min(poolSpeedMax, x/base))
		se := st.get(machine, poolStatsAnyFn, cur, curOK, now)
		if se == nil {
			se = &poolStatEntry{S: 1}
			st.put(machine, poolStatsAnyFn, se)
		}
		s := st.speed(machine, now) // aged before it learns
		s = (1-poolStatsAlpha)*s + poolStatsAlpha*ratio
		se.S = math.Max(poolSpeedMin, math.Min(poolSpeedMax, s))
		se.TLast = now.Unix()
		if curOK {
			se.HW = cur
		}
	}
	if !e.finite() {
		log.Error().Str("machine", machine).Str("fn", fn).Msg("pool stats: update gave a non-finite value; dropping the entry")
		delete(st.entries, poolStatKey(machine, fn))
	}
	st.saveSoon()
}

// update folds one sample x (items/s) and overhead ov into the run in
// progress. A sample beyond poolStatsShiftDev deviations moves the rate by
// poolStatsClip deviations at most, so one outlier moves it little;
// poolStatsShiftN such samples on the same side are a level shift (a
// co-tenant came or went) and the rate jumps to them, deviation reset.
func (e *poolStatEntry) update(x, ov float64) {
	if e.Dev == 0 {
		e.Dev = x / 2 // RFC 6298 initial RTTVAR
	}
	if e.RunR <= 0 || (e.RunN == 0 && !e.RunFresh && (x > 2*e.RunR || x < e.RunR/2)) {
		// No prior, or the run's first part is 2x off a guess or an old
		// rate (Dask's reset rule).
		e.RunR, e.RunO = x, ov
		e.ShiftN = 0
		return
	}
	dev := math.Max(e.Dev, poolStatsDevFloor*e.RunR)
	d := x - e.RunR
	a := math.Max(poolStatsAlpha, 1/float64(e.RunN+2))
	if math.Abs(d) > poolStatsShiftDev*dev {
		if e.ShiftN > 0 && (e.ShiftR > e.RunR) == (x > e.RunR) {
			e.ShiftR = (e.ShiftR*float64(e.ShiftN) + x) / float64(e.ShiftN+1)
			e.ShiftN++
		} else {
			e.ShiftR, e.ShiftN = x, 1
		}
		if e.ShiftN >= poolStatsShiftN {
			e.Dev = math.Max(poolStatsDevFloor*e.ShiftR, math.Abs(x-e.ShiftR))
			e.RunR, e.RunO = e.ShiftR, ov
			e.RunShift = true
			e.ShiftN = 0
			return
		}
		e.RunR += a * math.Copysign(poolStatsClip*dev, d)
		e.RunO = (1-a)*e.RunO + a*ov
		return
	}
	e.ShiftN = 0
	e.Dev = (1-poolStatsBeta)*e.Dev + poolStatsBeta*math.Abs(d)
	e.RunR += a * math.Max(-poolStatsClip*dev, math.Min(poolStatsClip*dev, d))
	e.RunO = (1-a)*e.RunO + a*ov
}

// poolSharedEntry is one (node, fn) summary as daemons exchange it (A2).
// TLast is when the sender last measured it; receivers keep it, so an
// entry ages from its measurement, never from its arrival.
type poolSharedEntry struct {
	Node  string  `json:"node"`
	Fn    string  `json:"fn"`
	R     float64 `json:"r"`
	Dev   float64 `json:"dev_r"`
	N     int     `json:"n"`
	TLast int64   `json:"t_last"`
	HW    poolHW  `json:"hw"`
}

// sharedSummary is what this daemon measured itself, newest first, at most
// max entries younger than poolSharedMaxAge. Entries received from peers
// are never passed on.
func (st *poolStatsStore) sharedSummary(now time.Time, max int) []poolSharedEntry {
	st.mu.Lock()
	defer st.mu.Unlock()
	var out []poolSharedEntry
	for k, e := range st.entries {
		m, f := splitPoolStatKey(k)
		if f == poolStatsAnyFn || e.N == 0 || now.Sub(time.Unix(e.TLast, 0)) > poolSharedMaxAge {
			continue
		}
		if !isNodeKey(m) {
			continue // an address key: on the receiver it names another node (M8)
		}
		r := e.rate(now)
		if !finitePos(r) || !finite(e.Dev) {
			continue
		}
		out = append(out, poolSharedEntry{Node: m, Fn: f, R: r, Dev: e.Dev, N: e.N, TLast: e.TLast, HW: e.HW})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].TLast > out[j].TLast })
	if len(out) > max {
		out = out[:max]
	}
	return out
}

// mergeShared takes a trusted peer's summary: per (node, fn) the newest
// entry wins, entries past poolSharedMaxAge or malformed are skipped. skew
// is the sender's clock minus this one's (measured at the pull); every
// timestamp is moved back by it, so a sender whose clock runs ahead does
// not win "newest" with old data and one whose clock is behind does not
// lose fresh data (review M3). A timestamp still in the future is clamped
// to now. It returns how many were kept; the rest are counted in the log.
func (st *poolStatsStore) mergeShared(from string, es []poolSharedEntry, skew time.Duration, now time.Time) int {
	st.mu.Lock()
	defer st.mu.Unlock()
	kept, bad, stale, conflict := 0, 0, 0, 0
	shift := int64(skew / time.Second)
	for _, se := range es {
		if !isNodeKey(se.Node) || se.Fn == "" || se.Fn == poolStatsAnyFn || !finitePos(se.R) || se.R > poolSharedMaxRate ||
			!finite(se.Dev) || se.Dev < 0 || se.N <= 0 {
			bad++
			continue
		}
		t := min(se.TLast-shift, now.Unix())
		if now.Sub(time.Unix(t, 0)) > poolSharedMaxAge {
			stale++
			continue
		}
		k := poolStatKey(se.Node, se.Fn)
		if old := st.shared[k]; old != nil && old.TLast >= t {
			continue
		}
		if _, bad := st.ownConflict(k, &poolStatEntry{R: se.R, HW: se.HW}, now); bad {
			conflict++
			continue
		}
		if _, ok := st.shared[k]; !ok && len(st.shared) >= poolStatsMaxKeys {
			var oldK string
			var oldT int64 = math.MaxInt64
			for kk, ee := range st.shared {
				if ee.TLast < oldT {
					oldK, oldT = kk, ee.TLast
				}
			}
			delete(st.shared, oldK)
		}
		st.shared[k] = &poolStatEntry{R: se.R, Dev: se.Dev, N: se.N, TLast: t, TR: t, HW: se.HW}
		kept++
	}
	if bad > 0 {
		log.Warn().Str("from", from).Int("skipped", bad).Msg("pool stats: malformed, address-keyed or implausible shared entries skipped")
	}
	if stale > 0 {
		log.Info().Str("from", from).Int("skipped", stale).Dur("clock_skew", skew).
			Msg("pool stats: shared entries past their max age skipped")
	}
	if conflict > 0 {
		log.Info().Str("from", from).Int("skipped", conflict).
			Msg("pool stats: shared entries over 10x from this node's own measurement of the same machine skipped")
	}
	if kept > 0 {
		st.saveSoon()
	}
	return kept
}

func (s *Server) poolStats() *poolStatsStore {
	st := openPoolStats(filepath.Join(userdir.Data(), "poolstats.json"))
	st.mu.Lock()
	if st.capOf == nil {
		st.capOf = s.poolProbeCap
	}
	if st.self == "" {
		st.self = s.nodeID
	}
	st.mu.Unlock()
	return st
}

// SavePoolStats writes pending pool stats now (daemon stop), instead of
// losing the last poolStatsSaveLag of a map. No-op when nothing was opened.
func (s *Server) SavePoolStats() {
	v, ok := poolStatsStores.Load(filepath.Join(userdir.Data(), "poolstats.json"))
	if !ok {
		return
	}
	st := v.(*poolStatsStore)
	st.mu.Lock()
	if st.timer != nil {
		st.timer.Stop()
		st.timer = nil
	}
	st.mu.Unlock()
	if err := st.save(); err != nil {
		log.Warn().Err(err).Str("path", st.path).Msg("could not save pool stats on stop")
	}
}

// poolHWOf reads a machine's CPU from its heartbeat capabilities: this
// daemon's own, else the node store's copy. Stats are keyed by node id
// (identity key fingerprint) only, as the run record is: a second key for
// the same machine would split its stats.
func (s *Server) poolHWOf(nodeID string) (poolHW, bool) {
	s.selfMu.RLock()
	caps := s.selfCaps
	s.selfMu.RUnlock()
	if nodeID == s.nodeID {
		if h, ok := capsHW(caps); ok {
			return h, true
		}
	}
	if s.store == nil {
		return poolHW{}, false
	}
	nodes, err := s.store.ListAll()
	if err != nil {
		log.Warn().Err(err).Str("node", nodeID).Msg("pool stats: node store unreadable; no hardware check")
		return poolHW{}, false
	}
	for _, n := range nodes {
		if n.NodeID != nodeID || n.CapsJSON == "" {
			continue
		}
		var c map[string]string
		if err := json.Unmarshal([]byte(n.CapsJSON), &c); err != nil {
			log.Warn().Err(err).Str("peer", n.NodeID).Msg("pool stats: stored capabilities unreadable")
			continue
		}
		return capsHW(c)
	}
	return poolHW{}, false
}

func capsHW(c map[string]string) (poolHW, bool) {
	cores, err := strconv.Atoi(c["cpu_cores"])
	if err != nil || cores <= 0 {
		return poolHW{}, false
	}
	// Absent on some VMs: 0 disables the cores x MHz prior.
	var mhz float64
	if v := c["cpu_mhz"]; v != "" {
		if mhz, err = strconv.ParseFloat(v, 64); err != nil {
			log.Warn().Err(err).Str("cpu_mhz", v).Msg("pool stats: unreadable cpu_mhz; no cores x MHz prior")
			mhz = 0
		}
	}
	return poolHW{Model: c["cpu_model"], Cores: cores, MHz: mhz}, true
}

// poolPrior returns what earlier parts and runs measured for fn on machine
// (a node id, never a heartbeat machine key),
// or a cores x MHz estimate from another machine that ran fn.
func (s *Server) poolPrior(machine, fn string) (itemsPerSec, overheadSec float64, ok bool) {
	return s.poolStats().prior(machine, fn, time.Now(), s.poolHWOf)
}

// poolStale is this node's own rate for fn on machine at any age up to
// the stats' max age, with its age weight (see stalePrior).
func (s *Server) poolStale(machine, fn string) (r, o, w float64, ok bool) {
	return s.poolStats().stalePrior(machine, fn, time.Now(), s.poolHWOf)
}

// poolObserve records one completed warm part (the first part per node and
// function is cold and must not be passed in).
func (s *Server) poolObserve(machine, fn string, items int, computeSec, elapsedSec float64) {
	s.poolStats().observe(machine, fn, items, computeSec, elapsedSec, time.Now(), s.poolHWOf)
}
