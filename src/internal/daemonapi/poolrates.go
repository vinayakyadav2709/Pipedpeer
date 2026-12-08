package daemonapi

import (
	"context"
	"fmt"
	"log"
	"math"
	"runtime"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/pipedpeer/pipedpeer/internal/runrec"
	"github.com/pipedpeer/pipedpeer/internal/schedule"
)

// rateModel learns how fast each peer actually is, from the parts already
// dispatched to it.
//
// Nothing else in the system knows this. A peer's advertised core count says
// nothing about how loaded it is, how fast the link to it is, or how much of
// a chunk's cost is per-item work rather than a fixed round trip - and those
// are exactly the numbers that decide whether sending it work helps. The
// dispatch loop already times every part, so the measurements are free.
//
// Two observations of different sizes separate the fixed cost from the
// per-item one: elapsed = setup + items/rate is a straight line in items, and
// its intercept is the round trip. That distinction matters because it is the
// difference between "this peer is slow, give it less" and "this peer cannot
// start before we finish, do not use it".
type rateModel struct {
	mu     sync.Mutex
	byPeer map[string]*peerObs
	now    func() time.Time // time.Now; tests move it
	pruned time.Time        // last sweep of peers whose samples all aged out
}

// obsWindow is small on purpose. A peer's speed changes when something else
// starts running on it, and a long memory would keep sending work to a
// machine that was fast ten minutes ago.
const obsWindow = 8

// Ageing of the in-daemon window: a sample's weight halves every
// rateObsHalfLife and it is dropped after rateObsMaxAge, so a peer measured
// before lunch is planned from the cross-run stats (aged on their own), not
// from this window. rateShiftN newest samples that all sit more than
// rateShiftRatio off the older ones' fit are a level shift: the older ones
// go, so a few fresh samples decide after a slow spell ends.
const (
	rateObsHalfLife = 10 * time.Minute
	rateObsMaxAge   = time.Hour
	rateShiftN      = 3
	rateShiftRatio  = 1.5
)

type obs struct {
	items float64
	sec   float64
}

// peerObs is a peer's window, oldest first; at[i] is when ring[i] came.
type peerObs struct {
	ring []obs
	at   []time.Time
}

func newRateModel() *rateModel {
	return &rateModel{byPeer: map[string]*peerObs{}, now: time.Now}
}

func (m *rateModel) clock() time.Time {
	if m.now == nil {
		return time.Now()
	}
	return m.now()
}

// observe records that a peer took d to handle items.
func (m *rateModel) observe(peer string, items int, d time.Duration) {
	if items <= 0 || d <= 0 {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	p := m.byPeer[peer]
	if p == nil {
		m.prune()
		p = &peerObs{}
		m.byPeer[peer] = p
	}
	p.ring = append(p.ring, obs{items: float64(items), sec: d.Seconds()})
	p.at = append(p.at, m.clock())
	if len(p.ring) > obsWindow {
		p.ring, p.at = p.ring[1:], p.at[1:]
	}
	if n := len(p.ring); n > rateShiftN {
		old := p.ring[:n-rateShiftN]
		rate, setup, ok := fitLine(old)
		if ok && rate > 0 {
			up, down := 0, 0
			for _, o := range p.ring[n-rateShiftN:] {
				pred := setup + o.items/rate
				switch {
				case o.sec > rateShiftRatio*pred:
					up++
				case o.sec*rateShiftRatio < pred:
					down++
				}
			}
			if up == rateShiftN || down == rateShiftN {
				log.Printf("[pool] %s: last %d parts agree on a new speed; dropping %d older samples", peer, rateShiftN, len(old))
				p.ring = append([]obs(nil), p.ring[n-rateShiftN:]...)
				p.at = append([]time.Time(nil), p.at[n-rateShiftN:]...)
			}
		}
	}
}

// prune drops peers whose newest sample is past rateObsMaxAge (fit ignores
// them anyway), at most once per quarter of that age, so a long-lived
// daemon running many scripts keeps one key per live (peer, function)
// only (review L1); m.mu held.
func (m *rateModel) prune() {
	now := m.clock()
	if now.Sub(m.pruned) < rateObsMaxAge/4 {
		return
	}
	m.pruned = now
	for k, p := range m.byPeer {
		if len(p.at) == 0 || now.Sub(p.at[len(p.at)-1]) > rateObsMaxAge {
			delete(m.byPeer, k)
		}
	}
}

// fit returns the measured per-item rate and fixed cost for a peer, and
// whether there is enough evidence to use them: samples weighted by age,
// none older than rateObsMaxAge.
func (m *rateModel) fit(peer string) (rate, setup float64, ok bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	p := m.byPeer[peer]
	if p == nil || len(p.ring) == 0 {
		return 0, 0, false
	}
	now := m.clock()
	newest := p.at[len(p.at)-1]
	var os []obs
	var ws []float64
	for i, o := range p.ring {
		if now.Sub(p.at[i]) > rateObsMaxAge {
			continue
		}
		os = append(os, o)
		// Relative to the newest sample, in whole seconds: parts of one
		// burst weigh exactly 1, so a fresh window fits as it always did.
		ws = append(ws, ageWeight(newest.Sub(p.at[i]).Truncate(time.Second), rateObsHalfLife))
	}
	return fitLineW(os, ws)
}

// fitLine solves sec = setup + items/rate by least squares.
//
// Falls back to a rate-only estimate when the observations do not separate
// the two - all the same size, or a fit that comes out non-physical. A
// negative intercept is not evidence of a negative round trip, it is noise,
// and clamping it to zero is better than either believing it or throwing the
// measurement away.
func fitLine(os []obs) (rate, setup float64, ok bool) {
	return fitLineW(os, nil)
}

// fitLineW is fitLine with a weight per observation (nil = all 1), made
// robust: with 4 or more samples, residuals beyond 4 robust deviations
// (1.4826 x median |residual|) get Tukey's bisquare weight, i.e. a single
// outlier stops counting instead of dragging the line.
func fitLineW(os []obs, ws []float64) (rate, setup float64, ok bool) {
	rate, setup, ok = fitLineOnce(os, ws)
	if !ok || len(os) < 4 {
		return rate, setup, ok
	}
	for iter := 0; iter < 5; iter++ {
		res := make([]float64, len(os))
		abs := make([]float64, len(os))
		for i, o := range os {
			res[i] = o.sec - (setup + o.items/rate)
			abs[i] = math.Abs(res[i])
		}
		sort.Float64s(abs)
		scale := 1.4826 * abs[len(abs)/2]
		if scale <= 1e-12 {
			return rate, setup, ok
		}
		rw := make([]float64, len(os))
		for i := range os {
			w := 1.0
			if ws != nil {
				w = ws[i]
			}
			if u := res[i] / (4 * scale); math.Abs(u) < 1 {
				rw[i] = w * (1 - u*u) * (1 - u*u)
			}
		}
		r2, s2, ok2 := fitLineOnce(os, rw)
		if !ok2 {
			return rate, setup, ok
		}
		if math.Abs(r2-rate) <= 1e-9*rate && math.Abs(s2-setup) <= 1e-9 {
			return r2, s2, true
		}
		rate, setup = r2, s2
	}
	return rate, setup, ok
}

// fitLineOnce is one weighted least-squares solve.
func fitLineOnce(os []obs, ws []float64) (rate, setup float64, ok bool) {
	if len(os) == 0 {
		return 0, 0, false
	}
	var n, sx, sy, sxx, sxy float64
	var cnt int
	for i, o := range os {
		w := 1.0
		if ws != nil {
			w = ws[i]
		}
		if w <= 0 {
			continue
		}
		cnt++
		n += w
		sx += w * o.items
		sy += w * o.sec
		sxx += w * o.items * o.items
		sxy += w * o.items * o.sec
	}
	mean := func() (float64, float64, bool) {
		// items per second over the whole sample, treating the round trip as
		// part of the per-item cost. Less precise, never wrong by much.
		if sy <= 0 {
			return 0, 0, false
		}
		return sx / sy, 0, true
	}
	if cnt < 2 {
		return mean()
	}
	denom := n*sxx - sx*sx
	if denom <= 1e-9*n*sxx { // every observation the same size: no spread to fit
		return mean()
	}
	slope := (n*sxy - sx*sy) / denom
	intercept := (sy - slope*sx) / n
	if slope <= 0 {
		return mean()
	}
	if intercept < 0 {
		intercept = 0
	}
	return 1 / slope, intercept, true
}

// devices builds the scheduler's view of a set of peers, plus this node when
// it is taking a share. Peers with no measurement yet are given a prior from
// their advertised core count, so a cluster does not have to be warmed up
// before it can be used - the prior is replaced by measurement as soon as the
// first part comes back.
func (m *rateModel) devices(peers []string, cores func(string) int, localRate float64, includeLocal bool) []schedule.Device {
	var out []schedule.Device
	if includeLocal && localRate > 0 {
		out = append(out, schedule.Device{
			ID: "local", Node: "local", Kind: schedule.CPU,
			Rate: localRate, MemBytes: 1 << 62,
		})
	}
	for _, p := range peers {
		rate, setup, ok := m.fit(p)
		if !ok {
			// No history. Assume the peer is worth roughly its core count
			// relative to ours, and a round trip that is small but not free,
			// so a first dispatch is neither refused nor oversized.
			//
			// An unknown core count means "assume it is like us", not "assume
			// it is a single core". The pessimistic reading is
			// self-fulfilling: it sizes the peer's share below the floor, the
			// share is dropped, nothing is ever sent there, and so nothing is
			// ever measured. A peer that is in fact slower is corrected after
			// its first part comes back.
			rate, setup = coresPrior(cores(p), localRate)
		}
		out = append(out, schedule.Device{
			ID: p, Node: p, Kind: schedule.CPU,
			Rate: rate, SetupSec: setup, MemBytes: 1 << 62,
		})
	}
	return out
}

// coresPrior is the core-count guess for a peer with no measurement.
func coresPrior(c int, localRate float64) (rate, setup float64) {
	if c <= 0 {
		c = localCores()
	}
	rate = localRate * float64(c) / float64(max(1, localCores()))
	if rate <= 0 {
		rate = float64(c)
	}
	return rate, 0.05
}

// localCores is this node's core count, the denominator for the core-count
// prior above.
func localCores() int { return runtime.NumCPU() }

// localDeviceID marks the scheduler's entry for this node.
const localDeviceID = "local"

// planShares decides how a chunk's items are divided between this node and
// its peers.
//
// There is deliberately no minimum share here. An absolute floor looks
// prudent and is not: on a 16-item chunk it dropped a peer owed 7 items,
// which the measurements said would nearly halve the time. The cost of asking
// a peer at all is already priced, as that peer's fitted setup term, so the
// model refuses the shares that are not worth a round trip and keeps the ones
// that are.

func (pm *poolManager) planShares(ch *chunk, peers []string, includeLocal bool) []schedule.Share {
	devices := pm.devicesFor(peers, ch.fnFP, includeLocal)
	if splitPolicy() == "headcount" {
		shares := headcountShares(len(ch.items), devices)
		if len(shares) > 0 {
			log.Printf("[pool] plan (headcount): %s", describeShares(shares))
		}
		return shares
	}
	plan := schedule.Compute(schedule.Options{Items: len(ch.items)}, devices)

	for _, r := range plan.Rejected {
		// Loud: a peer silently missing from a plan looks exactly like a peer
		// the daemon never knew about, and telling those two apart after the
		// fact is what cost this project months once already.
		log.Printf("[pool] not using %s: %s", r.Device.ID, r.Reason)
	}
	if len(plan.Shares) > 0 {
		log.Printf("[pool] plan: %s (predicted %.2fs, best single device %.2fs)",
			describeShares(plan.Shares), plan.Makespan, plan.Alone)
		ch.prov.notePlan(plan.Makespan, plan.Alone, len(plan.Shares))
	}
	return plan.Shares
}

func describeShares(shares []schedule.Share) string {
	var b strings.Builder
	for i, s := range shares {
		if i > 0 {
			b.WriteString(", ")
		}
		fmt.Fprintf(&b, "%s=%d", s.Device.ID, s.Items)
	}
	return b.String()
}

// localRate is localAnchor with no peers to scale from.
func (pm *poolManager) localRate(fn string) float64 {
	return pm.localAnchor(nil, fn, false)
}

// localAnchor is this node's rate for fn, the one every other device in a
// plan is scaled from (the probe ratio and the core-count prior multiply
// it). Only ratios decide the split, but every device of one plan must be in
// the same unit (review r2 M-d: a peer's stale 50,000 items/s blended with
// a local 8 "cores" gave it 99.7% of the items between equal machines). In
// order: this window's fit; the cross-run stats for this node; this node's
// own older rate, blended by its age weight with what the peers' measured
// rates scale to here; that scaled rate alone; and only when nothing in the
// plan was measured in items/s, the core count (then every device is in
// core units). logIt logs a rate scaled from peers (the plan path).
func (pm *poolManager) localAnchor(peers []string, fn string, logIt bool) float64 {
	if rate, _, ok := pm.rates.fit(rateKey(localDeviceID, fn)); ok && finitePos(rate) {
		return rate
	}
	if pm.priorFn != nil && fn != "" && pm.selfID != "" {
		if r, _, ok := pm.priorFn(pm.selfID, fn); ok && finitePos(r) {
			return r
		}
	}
	var staleR, staleW float64
	if pm.staleFn != nil && fn != "" && pm.selfID != "" {
		if r, _, w, ok := pm.staleFn(pm.selfID, fn); ok && finitePos(r) && w > 0 && w <= 1 {
			staleR, staleW = r, w
		}
	}
	scaled, n := pm.localFromPeers(peers, fn)
	switch {
	case n > 0 && staleW > 0:
		return staleW*staleR + (1-staleW)*scaled
	case n > 0:
		if logIt {
			log.Printf("[pool] %s: nothing measured on this node yet; planning it at %.3g items/s, scaled from %d peer(s)", fn, scaled, n)
		}
		return scaled
	case staleW > 0:
		return staleR
	}
	return float64(localCores())
}

// localFromPeers is what the peers' measured rates for fn (this window's
// fit, the cross-run stats, or their own older rate) say this node does:
// each divided by that peer's capacity over this node's (probe ratio, else
// core counts), the median over peers. n = 0 when no peer has one.
func (pm *poolManager) localFromPeers(peers []string, fn string) (rate float64, n int) {
	if fn == "" {
		return 0, 0
	}
	var est []float64
	for _, p := range peers {
		key := pm.key(p)
		r, ok := pm.peerItemsRate(key, fn)
		if !ok {
			continue
		}
		c := float64(max(1, pm.peerCores(p))) / float64(max(1, localCores()))
		if pm.probeFn != nil {
			if ratio, _, ok := pm.probeFn(p, key); ok && finitePos(ratio) {
				c = ratio
			}
		}
		if v := r / c; finitePos(v) {
			est = append(est, v)
		}
	}
	if len(est) == 0 {
		return 0, 0
	}
	slices.Sort(est)
	m := est[len(est)/2]
	if len(est)%2 == 0 {
		m = (est[len(est)/2-1] + m) / 2
	}
	return m, len(est)
}

// peerItemsRate is any items/s this node has for fn on the node keyed key:
// this window's fit, the cross-run stats, or its own older rate.
func (pm *poolManager) peerItemsRate(key, fn string) (float64, bool) {
	if r, _, ok := pm.rates.fit(rateKey(key, fn)); ok && finitePos(r) {
		return r, true
	}
	if pm.priorFn != nil {
		if r, _, ok := pm.priorFn(key, fn); ok && finitePos(r) {
			return r, true
		}
	}
	if pm.staleFn != nil {
		if r, _, w, ok := pm.staleFn(key, fn); ok && finitePos(r) && w > 0 {
			return r, true
		}
	}
	return 0, false
}

// devicesFor is rateModel.devices for a map of function fn, with what the
// plain model lacks (R5 step 2, R8 step 3): each peer is measured under its
// node id, never its address; an unmeasured peer starts from what earlier
// runs saw for fn on that node (poolPrior) before falling back to the
// core-count guess; and the work a node already holds is added to its setup,
// so the split equalises real finish times across chunks in flight instead of
// treating every node as idle.
func (pm *poolManager) devicesFor(peers []string, fn string, includeLocal bool) []schedule.Device {
	local := pm.localAnchor(peers, fn, true)
	devs := pm.rates.devices(nil, pm.peerCores, local, includeLocal)
	now := time.Now()
	for _, p := range peers {
		rate, setup, measured := pm.peerRateWith(p, fn, local)
		if !measured {
			rate *= pm.loadFactor(p, now)
		}
		devs = append(devs, schedule.Device{
			ID: p, Node: p, Kind: schedule.CPU,
			Rate: rate, SetupSec: setup + pm.book.backlog(pm.key(p), now), MemBytes: 1 << 62,
		})
	}
	// Last guard before schedule.Compute: no NaN or infinity reaches it.
	return slices.DeleteFunc(devs, func(d schedule.Device) bool {
		if finitePos(d.Rate) && finite(d.SetupSec) {
			return false
		}
		log.Printf("[pool] not planning %s: rate %v, setup %v are not finite", d.ID, d.Rate, d.SetupSec)
		return true
	})
}

// peerRate is a peer's items/s and fixed seconds per request for fn: this
// run's measurements, else an earlier run's (poolPrior), else the core-count
// prior rateModel.devices uses.
func (pm *poolManager) peerRate(peer, fn string) (rate, setup float64) {
	rate, setup, _ = pm.peerRateSrc(peer, fn)
	return rate, setup
}

// peerRateSrc is peerRate plus whether the rate was measured in this
// daemon's window (then it already reflects the peer's load). The order:
// this window's fit, the cross-run stats (own, shared, scaled), the join
// probe's capacity ratio times this node's rate, the core-count guess.
//
// Every source is checked for a finite positive rate and a finite setup; a
// NaN or an infinity from any of them is logged and the next source used,
// so none reaches schedule.Compute.
func (pm *poolManager) peerRateSrc(peer, fn string) (rate, setup float64, measured bool) {
	return pm.peerRateWith(peer, fn, pm.localAnchor([]string{peer}, fn, false))
}

// peerRateWith is peerRateSrc with this node's rate for the plan given
// (localAnchor), so every device of one plan is in one unit.
func (pm *poolManager) peerRateWith(peer, fn string, local float64) (rate, setup float64, measured bool) {
	key := pm.key(peer)
	usable := func(src string, r, s float64) bool {
		if finitePos(r) && finite(s) && s >= 0 {
			return true
		}
		log.Printf("[pool] %s: %s gave rate %v, setup %v; not planning with it", key, src, r, s)
		return false
	}
	if r, o, ok := pm.rates.fit(rateKey(key, fn)); ok && usable("this window's fit", r, o) {
		return r, o, true
	}
	if pm.priorFn != nil && fn != "" {
		if r, o, ok := pm.priorFn(key, fn); ok && r != 0 && usable("cross-run stats", r, o) {
			return r, o, false
		}
	}
	var probeR, probeS float64
	probeOK := false
	if pm.probeFn != nil {
		if ratio, s, ok := pm.probeFn(peer, key); ok && ratio != 0 && usable("join probe", local*ratio, s) {
			probeR, probeS, probeOK = local*ratio, s, true
		}
	}
	if probeOK {
		// An own rate too old for the stats' prior still says more than
		// the probe alone: blend it in by its age weight (review M9).
		if pm.staleFn != nil && fn != "" {
			if r, o, w, ok := pm.staleFn(key, fn); ok && usable("aged own rate", r, o) && w > 0 && w <= 1 {
				return w*r + (1-w)*probeR, w*o + (1-w)*probeS, false
			}
		}
		return probeR, probeS, false
	}
	r, s := coresPrior(pm.peerCores(peer), local)
	return r, s, false
}

// poolLoadFresh is how old a peer's heartbeat load may be and still shape a
// plan. The poller refreshes it every 10 s (daemon_cmd.go), so 15 s keeps
// the newest sample usable without trusting a missed round.
const poolLoadFresh = 15 * time.Second

// loadFactor discounts an unmeasured peer by its latest heartbeat CPU load
// (FEAT A3). Under the kernel's fair share, a busy core gives a new worker
// about half of itself, so the expected speed is 1 - busy/2. A stale
// sample, or a peer already holding parts of ours (its load is then partly
// our own work), is not discounted; racing remains the backstop.
func (pm *poolManager) loadFactor(peer string, now time.Time) float64 {
	if pm.loadFn == nil {
		return 1
	}
	pct, at, ok := pm.loadFn(peer)
	if !ok {
		return 1
	}
	if age := now.Sub(at); age > poolLoadFresh {
		log.Printf("[pool] load of %s is %.0fs old; not used", peer, age.Seconds())
		return 1
	}
	if pm.book.held(pm.key(peer)) > 0 {
		return 1
	}
	busy := math.Max(0, math.Min(1, pct/100))
	f := 1 - busy/2
	if f < 1 {
		log.Printf("[pool] %s is %.0f%% busy: planning it at %.2fx", peer, pct, f)
	}
	return f
}

// expectedSec predicts how long n items of fn take on peer ("" = this node),
// fixed cost included; 0 when nothing is known.
func (pm *poolManager) expectedSec(peer, fn string, n int) float64 {
	if peer == "" {
		if r, o, ok := pm.rates.fit(rateKey(localDeviceID, fn)); ok && r > 0 {
			return o + float64(n)/r
		}
		if pm.priorFn != nil && fn != "" && pm.selfID != "" {
			if r, o, ok := pm.priorFn(pm.selfID, fn); ok && r > 0 {
				return o + float64(n)/r
			}
		}
		return 0
	}
	r, o := pm.peerRate(peer, fn)
	if r <= 0 {
		return 0
	}
	return o + float64(n)/r
}

// depth is how many parts peer should hold at once: one running plus enough
// to cover its lead time (its fixed cost per request and, when measured, a
// part's payload over the link), against parts sized so that cost is under
// 10% (schedule.PartSec). 2 on any LAN or Wi-Fi link, 3 at most.
func (pm *poolManager) depth(peer, fn string) int {
	_, setup := pm.peerRate(peer, fn)
	return schedule.Depth(setup, schedule.PartSec(setup, 0))
}

// observeStats feeds one completed part to the cross-run stats, skipping each
// (node, fn)'s first part since this daemon started: it carries closure fetch
// and worker spawn, not the function's speed.
func (pm *poolManager) observeStats(node, fn string, items int, computeSec, elapsedSec float64) {
	if pm.observeFn == nil || fn == "" || node == "" || items <= 0 {
		return
	}
	if pm.firstPart(node, fn) {
		return
	}
	pm.observeFn(node, fn, items, computeSec, elapsedSec)
}

// observeLost records a part peer did not finish (a backup copy here won, or
// the requester left first) as taking d: a lower bound on its real time.
// Only wins used to be measured, so a peer slow enough that every part lost
// was never measured at all, kept its fast prior and kept getting the biggest
// share of every chunk (M2 spread: a 10x-slow peer got 7 of 9 items). The
// bound is used only once it passes the prediction, so it can only make the
// estimate slower: a part cancelled early says nothing about the peer.
func (pm *poolManager) observeLost(peer, fn string, items int, d time.Duration, expected float64) {
	if expected <= 0 || d.Seconds() <= expected {
		return
	}
	key := pm.key(peer)
	log.Printf("[pool] %s did not finish %d items in %.1fs (expected %.1fs); counting that as its time", key, items, d.Seconds(), expected)
	pm.observeRate(key, fn, items, d)
	pm.observeStats(key, fn, items, d.Seconds(), d.Seconds())
}

// step is one daemon-side run-record step of the node that ran the part (a
// peer's node id for a remote part, this node's for a local one), for the
// part's receipt: "where it ran" in every view is read from Machine.
func (pm *poolManager) step(node, name string, start time.Time, d time.Duration, part int) runrec.Step {
	return runrec.Step{Machine: node, Node: node, Chunk: part, Name: name,
		StartNS: start.UnixNano(), DurNS: d.Nanoseconds()}
}

// pacing answers how the shim should pace a map on storePath (the additive
// /v1/pool/stats fields): the sum of the peers' depths, the target length of
// one part and the peers' cores. With no peer the
// shim keeps one chunk in flight.
func (pm *poolManager) pacing(storePath, submitter string) map[string]int64 {
	pm.mu.Lock()
	var peers []string
	if pm.peerFn != nil {
		peers = pm.peerFn(storePath, submitter, nil)
	}
	pm.mu.Unlock()
	var inflight, cores int64
	part := 0.25
	for _, p := range peers {
		_, setup := pm.peerRate(p, "")
		inflight += int64(schedule.Depth(setup, schedule.PartSec(setup, 0)))
		part = max(part, schedule.PartSec(setup, 0))
		c := pm.peerCores(p)
		if c <= 0 {
			c = localCores()
		}
		cores += int64(c)
	}
	return map[string]int64{
		"peers":    int64(len(peers)),
		"inflight": max(inflight, 1),
		"part_ms":  int64(part * 1000),
		"cores":    cores,
	}
}

// flightBook is what every node holds right now: each part running on it and
// how long it was predicted to take. The split reads it as backlog (a busy
// node starts late); the gate reads it as depth.
type flightBook struct {
	mu    sync.Mutex
	next  int64
	nodes map[string]*nodeFlights
	wake  chan struct{} // closed and replaced whenever a part leaves any node
}

type nodeFlights struct {
	busy map[int64]flight
}

type flight struct {
	start time.Time
	pred  float64
}

func (b *flightBook) node(key string) *nodeFlights {
	if b.nodes == nil {
		b.nodes = map[string]*nodeFlights{}
	}
	n := b.nodes[key]
	if n == nil {
		n = &nodeFlights{busy: map[int64]flight{}}
		b.nodes[key] = n
	}
	return n
}

// backlog is the predicted seconds of work key still holds.
func (b *flightBook) backlog(key string, now time.Time) float64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	n := b.nodes[key]
	if n == nil {
		return 0
	}
	var pred, el []float64
	for _, f := range n.busy {
		pred = append(pred, f.pred)
		el = append(el, now.Sub(f.start).Seconds())
	}
	return schedule.Backlog(pred, el)
}

// held is how many parts key holds right now.
func (b *flightBook) held(key string) int {
	b.mu.Lock()
	defer b.mu.Unlock()
	if n := b.nodes[key]; n != nil {
		return len(n.busy)
	}
	return 0
}

// acquire waits until key holds fewer than depth parts (or ctx ends), then
// books one predicted to take pred seconds. release frees it; calling it
// again is harmless.
func (b *flightBook) acquire(ctx context.Context, key string, depth int, pred float64) (release func(), err error) {
	_, release, err = b.acquireFirst(ctx, []slot{{key: key, depth: depth, pred: pred}})
	return release, err
}

// rateKey is the rate ring for node key running function fn.
//
// One ring per node used to serve every function, and the daemon's rings
// outlive a job: a script of tiny items, or one slow first start, made the
// fastest node look slow to the next script (fedora 2 of 18 items, the phone
// 16). Speed is a property of node and function together, the same pairing
// poolstats keeps across runs.
func rateKey(key, fn string) string {
	if fn == "" {
		return key
	}
	return key + "\x00" + fn
}

// observeRate records that node key took d for items of function fn: in fn's
// own ring, which decides fn's splits, and in the node-wide ring, which only
// paces (a node's round trip does not depend on the function).
func (pm *poolManager) observeRate(key, fn string, items int, d time.Duration) {
	pm.rates.observe(rateKey(key, fn), items, d)
	if fn != "" {
		pm.rates.observe(key, items, d)
	}
}
