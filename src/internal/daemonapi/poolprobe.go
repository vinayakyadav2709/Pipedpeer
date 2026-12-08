package daemonapi

// Join probe (FEAT A1): the first time a submitter sees a peer, or after the
// peer's hardware changes, it asks the peer for a short CPU calibration and
// times a link probe. The result is a prior for every function on that peer
// until real parts are measured: the peer's capacity over this node's,
// times this node's rate for the function. Cached per node id for
// poolProbeFresh, still used up to poolProbeMaxAge while a refresh fails.
//
// The calibration is a fixed integer loop, timed single-threaded (one core's
// speed) and on every usable core at once (what the machine delivers under
// its cgroup quota and cpuset, including slower core classes and SMT).
// Usable cores come from cpu.max, never the host's count: a container capped
// at 1 CPU on a 16-core host reports 1.
//
// DECIDED: hand-rolled. A calibration loop is a few lines; benchmark
// libraries (testing.B, perflock) measure code, not a machine's capacity
// under its quota, and pull test harnesses into the daemon.

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"math/rand"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rs/zerolog/log"

	"github.com/pipedpeer/pipedpeer/internal/cgroups"
	"github.com/pipedpeer/pipedpeer/internal/heartbeat"
	"github.com/pipedpeer/pipedpeer/internal/userdir"
)

const (
	// poolProbeVersion is the probe and history wire version; a peer that
	// answers another one is not used (logged), never misread.
	poolProbeVersion = 1
	// Capacity is a hardware property, but a probe taken while the peer
	// was busy reads low: refresh daily, keep using a stale one for a week
	// at most while refreshes fail.
	poolProbeFresh  = 24 * time.Hour
	poolProbeMaxAge = 7 * 24 * time.Hour
	// A failed probe is retried after this, doubling per consecutive
	// failure up to poolProbeRetryMax: a peer whose probe cannot succeed
	// costs a few attempts a day, not one every 10 minutes for ever.
	poolProbeRetry    = 10 * time.Minute
	poolProbeRetryMax = 24 * time.Hour
	// A probe taken while the peer was busier than this (CPU percent: the
	// higher of its windowed reading before the calibration and the share
	// of the calibration's own time other work took) reads low. It never
	// replaces an idle probe that read more, it is used only while there is
	// none, and its refreshes back off like failures (review r2 M-a).
	poolProbeBusyPct = 50.0
	// A peer whose one-core speed is more than this factor from this
	// node's is not believed: the plan falls back to the core-count prior.
	// A Pi Zero next to a current desktop is about 25x per core and a
	// container at a small cpu.max reads lower still, so only a ratio no
	// real pair of machines gives is refused (review r2 L-b).
	poolProbeCoreRatioMax = 100.0
	// Link probe: one transfer of up to this size, and the largest a peer
	// serves. The transfer has its own deadline (poolProbeLinkTimeout);
	// what arrived by then gives the bandwidth, from poolProbeLinkMin bytes.
	poolProbeLinkBytes = 1 << 20
	poolProbeLinkMin   = 16 << 10
	poolProbeBlobMax   = 4 << 20
	// Timeout of the calibration request alone.
	poolProbeTimeout = 5 * time.Second
	// A peer reuses its calibration for this long, so several submitters
	// joining at once do not each cost it a second of CPU.
	poolProbeReuse = time.Minute
	// Shared history is pulled from each trusted peer this often.
	poolSharedPullEvery = 10 * time.Minute
	poolSharedMaxBody   = 1 << 20
)

// poolProbe is one probe result as the peer reports it, plus what the
// submitter measured of the link (RTTSec, LinkBps) and when (At, unix s).
type poolProbe struct {
	Version     int     `json:"version"`
	Node        string  `json:"node"`
	UsableCores float64 `json:"usable_cores"`
	HostCores   int     `json:"host_cores"`
	Ops         float64 `json:"ops_per_sec"`  // all usable cores together
	OpsPerCore  float64 `json:"ops_per_core"` // one core
	HW          poolHW  `json:"hw"`
	RTTSec      float64 `json:"rtt_s,omitempty"`
	LinkBps     float64 `json:"link_bytes_per_sec,omitempty"`
	Busy        float64 `json:"busy_pct,omitempty"` // peer CPU busy when it calibrated
	// RTTUnknown: the round trip could not be measured this time; RTTSec
	// is then the last measured one (0 if never), and the probe is
	// refreshed like a busy one (review r2 L-c).
	RTTUnknown bool  `json:"rtt_unknown,omitempty"`
	At         int64 `json:"at"`
	// The link transfer as it arrived, for the link estimate (feedLink);
	// not persisted.
	linkN int64
	linkD time.Duration
}

// soft: a probe that reads low (busy) or lacks its round trip; it is used
// while nothing better is cached and refreshed on the failure back-off.
func (p *poolProbe) soft() bool { return p.Busy > poolProbeBusyPct || p.RTTUnknown }

// feedLink gives the probe's link transfer to the link estimate the gate
// and the compression choice read (observeLink), when node itself answered
// the probe and the transfer completed (review r2 L-d).
func (p poolProbe) feedLink(node string) {
	if p.Node != node || !isNodeKey(node) || p.linkN <= 0 || p.linkD <= 0 {
		return
	}
	observeLink(node, p.linkN, p.linkD)
}

// probeUsableCores is the CPU this process may use: the cpuset count
// (numCPU, which follows sched affinity), capped by the tightest cpu.max
// quota on its cgroup chain under root.
func probeUsableCores(root, cg string, numCPU int) float64 {
	if cg == "" {
		cg = "/"
	}
	q := cpuLimitCores(root, cg)
	if q > 0 && q < float64(numCPU) {
		return q
	}
	return float64(numCPU)
}

var probeSink atomic.Uint64

// probeSpin runs the calibration loop for d and returns loops per second.
func probeSpin(d time.Duration) float64 {
	x := uint64(88172645463325252)
	n := 0
	start := time.Now()
	deadline := start.Add(d)
	for {
		for i := 0; i < 4096; i++ {
			x ^= x << 13
			x ^= x >> 7
			x ^= x << 17
		}
		n += 4096
		if !time.Now().Before(deadline) {
			break
		}
	}
	probeSink.Store(x)
	return float64(n) / time.Since(start).Seconds()
}

// calibrate is measureCalibration without the busy reading.
func calibrate(usable float64) (ops, perCore float64) {
	ops, perCore, _ = measureCalibration(usable)
	return ops, perCore
}

// calibrateFn is the calibration selfProbeNow runs; tests replace it.
var calibrateFn = measureCalibration

// measureCalibration measures one core (best of 3 x 50 ms) and all usable
// cores together (best of 2 x 150 ms): about 0.45 s of wall time. Best-of
// keeps a brief co-tenant from setting the number.
//
// busy is how much of the all-core rounds other work took (the lower of
// the two rounds), from the CPU time each calibration thread got against
// the wall time: a calibration that overlaps a job, including this node's
// own pool parts started by the same plan, is labelled busy even when the
// CPU was idle before it began (review r2 M-b). 0 where thread CPU time
// cannot be read (logged).
func measureCalibration(usable float64) (ops, perCore, busy float64) {
	for i := 0; i < 3; i++ {
		perCore = math.Max(perCore, probeSpin(50*time.Millisecond))
	}
	k := max(1, int(math.Ceil(usable)))
	slots := math.Min(math.Min(float64(k), usable), float64(runtime.GOMAXPROCS(0)))
	busy = -1
	for round := 0; round < 2; round++ {
		var wg sync.WaitGroup
		var mu sync.Mutex
		var sum, cpu float64
		cpuOK := true
		start := time.Now()
		for i := 0; i < k; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				runtime.LockOSThread() // thread CPU time is this goroutine's
				defer runtime.UnlockOSThread()
				c0, ok0 := threadCPU()
				r := probeSpin(150 * time.Millisecond)
				c1, ok1 := threadCPU()
				mu.Lock()
				sum += r
				if ok0 && ok1 {
					cpu += (c1 - c0).Seconds()
				} else {
					cpuOK = false
				}
				mu.Unlock()
			}()
		}
		wg.Wait()
		ops = math.Max(ops, sum)
		if !cpuOK {
			continue
		}
		if b, ok := contentionBusy(cpu, time.Since(start).Seconds(), slots); ok && (busy < 0 || b < busy) {
			busy = b
		}
	}
	if busy < 0 {
		log.Debug().Str("os", runtime.GOOS).Msg("pool probe: thread CPU time unreadable; busy label from the CPU reading before the calibration only")
		busy = 0
	}
	// The quota is enforced per 100 ms period, so a short burst can beat
	// it; never claim more than one core's speed times the usable cores.
	return math.Min(ops, perCore*usable), perCore, busy
}

// contentionBusy is the share of a calibration's time other work took, in
// percent: 100 x (1 - CPU seconds the calibration threads got / (wall
// seconds x slots)), slots being the cores they could use at once.
// ok=false without a wall time or slots.
func contentionBusy(cpuSec, wallSec, slots float64) (float64, bool) {
	if !finitePos(wallSec) || !finitePos(slots) || !finite(cpuSec) || cpuSec < 0 {
		return 0, false
	}
	return 100 * math.Max(0, math.Min(1, 1-cpuSec/(wallSec*slots))), true
}

// poolProbeLinkTimeout bounds the link transfer; a variable so tests can
// shorten it.
var poolProbeLinkTimeout = 3 * time.Second

// probeFail is a node's run of consecutive probe failures.
type probeFail struct {
	at time.Time
	n  int
}

// backoff is how long after the last failure the next attempt waits.
func (f probeFail) backoff() time.Duration {
	d := poolProbeRetry
	for i := 1; i < f.n && d < poolProbeRetryMax; i++ {
		d *= 2
	}
	return min(d, poolProbeRetryMax)
}

// freshFor is how long a probe is used before a refresh is due.
func (p *poolProbe) freshFor() time.Duration {
	if p.soft() {
		return poolProbeRetry
	}
	return poolProbeFresh
}

// check refuses an answer that cannot be a capacity of node: another wire
// version, another node (an address reused by another machine, review L3),
// no or non-finite capacity, or more than its usable cores times one core
// (review M4).
func (p *poolProbe) check(node string) error {
	switch {
	case p.Version != poolProbeVersion:
		return fmt.Errorf("probe version %d, this build speaks %d", p.Version, poolProbeVersion)
	case p.Node != node:
		return fmt.Errorf("probe answered by node %q, asked %q", p.Node, node)
	case !finitePos(p.Ops) || !finitePos(p.OpsPerCore) || !finitePos(p.UsableCores):
		return fmt.Errorf("probe reported no capacity")
	case p.HostCores > 0 && p.UsableCores > float64(p.HostCores)+1e-9:
		return fmt.Errorf("probe reports %.1f usable cores of %d", p.UsableCores, p.HostCores)
	case p.Ops > 1.05*p.OpsPerCore*p.UsableCores:
		return fmt.Errorf("probe capacity %.3g is more than %.1f cores x one core's %.3g", p.Ops, p.UsableCores, p.OpsPerCore)
	case !finite(p.RTTSec, p.LinkBps, p.Busy):
		return fmt.Errorf("probe holds a non-finite value")
	}
	return nil
}

// probeRatio is p's capacity over self's, or ok=false when either is
// unusable or p's one-core speed is beyond poolProbeCoreRatioMax of this
// node's (a bad or hostile answer, or a self probe taken under load).
func probeRatio(self, p poolProbe) (float64, bool) {
	if !finitePos(self.Ops) || !finitePos(self.OpsPerCore) || !finitePos(p.Ops) || !finitePos(p.OpsPerCore) {
		return 0, false
	}
	if c := p.OpsPerCore / self.OpsPerCore; c > poolProbeCoreRatioMax || c < 1/poolProbeCoreRatioMax {
		log.Warn().Str("peer", p.Node).Float64("one_core_ratio", c).
			Msg("pool probe: peer's one-core speed is implausible against this node's; planning with the core-count prior")
		return 0, false
	}
	return p.Ops / self.Ops, true
}

// probeCache is the submitter's record of probed nodes, one per file.
type probeCache struct {
	path     string
	mu       sync.Mutex
	entries  map[string]*poolProbe
	failed   map[string]probeFail
	inflight map[string]chan struct{}
	// saveMu orders encode-and-write, so a slower writer never renames an
	// older encoding over a newer one (review L4).
	saveMu sync.Mutex
	write  func(path string, b []byte) error // writeFileAtomic; tests delay it
}

var probeCaches sync.Map // path -> *probeCache

func newProbeCache(path string) *probeCache {
	pc := &probeCache{path: path, entries: map[string]*poolProbe{}, failed: map[string]probeFail{}, inflight: map[string]chan struct{}{}}
	b, err := os.ReadFile(path)
	switch {
	case os.IsNotExist(err):
	case err != nil:
		log.Warn().Err(err).Str("path", path).Msg("pool probe cache unreadable; probing peers again")
	default:
		if err := json.Unmarshal(b, &pc.entries); err != nil {
			log.Warn().Err(err).Str("path", path).Msg("pool probe cache corrupt; probing peers again")
			pc.entries = map[string]*poolProbe{}
		}
	}
	return pc
}

func openProbeCache(path string) *probeCache {
	if v, ok := probeCaches.Load(path); ok {
		return v.(*probeCache)
	}
	v, _ := probeCaches.LoadOrStore(path, newProbeCache(path))
	return v.(*probeCache)
}

// usable is node's cached probe if it is within poolProbeMaxAge and for the
// hardware the node reports now; pc.mu held.
func (pc *probeCache) usable(node string, now time.Time, cur poolHW, curOK bool) (*poolProbe, bool) {
	e := pc.entries[node]
	if e == nil {
		return nil, false
	}
	if now.Sub(time.Unix(e.At, 0)) > poolProbeMaxAge {
		return nil, false
	}
	if curOK && e.HW.Cores > 0 && !e.HW.same(cur) {
		return nil, false
	}
	return e, true
}

// state is node's usable probe, if any, and whether a new probe is due:
// none fresh (a busy one is fresh for poolProbeRetry only) and no failure
// still inside its back-off; pc.mu held.
func (pc *probeCache) state(node string, now time.Time, cur poolHW, curOK bool) (e *poolProbe, ok, due bool) {
	e, ok = pc.usable(node, now, cur, curOK)
	// A probe stamped more than a minute ahead of now was taken before the
	// local clock stepped back: refreshed, not fresh for the step's length
	// on top (review r2 L-h). The failure back-off runs on the monotonic
	// clock (f.at holds time.Now's reading) and needs no such check.
	if ok {
		if age := now.Sub(time.Unix(e.At, 0)); age >= -time.Minute && age < e.freshFor() {
			return e, true, false
		}
	}
	if f, failed := pc.failed[node]; failed && now.Sub(f.at) < f.backoff() {
		return e, ok, false
	}
	return e, ok, true
}

// prune forgets probes past poolProbeMaxAge and failure records past the
// longest back-off (review L1); pc.mu held.
func (pc *probeCache) prune(now time.Time) {
	for k, e := range pc.entries {
		if now.Sub(time.Unix(e.At, 0)) > poolProbeMaxAge {
			delete(pc.entries, k)
		}
	}
	for k, f := range pc.failed {
		if now.Sub(f.at) > poolProbeRetryMax {
			delete(pc.failed, k)
		}
	}
}

// cached is node's usable probe without probing.
func (pc *probeCache) cached(node string, now time.Time, cur poolHW, curOK bool) (poolProbe, bool) {
	pc.mu.Lock()
	defer pc.mu.Unlock()
	if e, ok := pc.usable(node, now, cur, curOK); ok {
		return *e, true
	}
	return poolProbe{}, false
}

// ensure returns node's probe, running fetch when one is due (one fetch per
// node at a time). A failure is logged with the node id and leaves the
// older probe, if still usable, in use; the next attempt backs off.
func (pc *probeCache) ensure(node string, now time.Time, cur poolHW, curOK bool, fetch func() (poolProbe, error)) (poolProbe, bool) {
	pc.mu.Lock()
	e, ok, due := pc.state(node, now, cur, curOK)
	if !due {
		pc.mu.Unlock()
		if ok {
			return *e, true
		}
		return poolProbe{}, false
	}
	if ch := pc.inflight[node]; ch != nil {
		pc.mu.Unlock()
		<-ch
		return pc.cached(node, now, cur, curOK)
	}
	ch := make(chan struct{})
	pc.inflight[node] = ch
	pc.mu.Unlock()
	if ok && e.At > now.Add(time.Minute).Unix() {
		log.Info().Str("peer", node).Time("stamped", time.Unix(e.At, 0)).
			Msg("pool probe stamped in the future (local clock stepped back?); probing again")
	}

	res, err := fetch()
	if err == nil {
		err = res.check(node)
	}

	pc.mu.Lock()
	delete(pc.inflight, node)
	close(ch)
	if err != nil {
		f := pc.failed[node]
		f.at, f.n = now, f.n+1
		pc.failed[node] = f
		e, ok = pc.usable(node, now, cur, curOK)
		pc.mu.Unlock()
		ev := log.Warn().Err(err).Str("peer", node).Int("failures", f.n).Dur("next_try_in", f.backoff())
		if ok {
			ev.Time("keeping_probe_from", time.Unix(e.At, 0)).Msg("pool probe failed; keeping the older probe")
			return *e, true
		}
		ev.Msg("pool probe failed; planning with the core-count prior")
		return poolProbe{}, false
	}
	res.At = now.Unix()
	if res.HW.Cores == 0 && curOK {
		res.HW = cur
	}
	old, hadOld := pc.usable(node, now, cur, curOK)
	if hadOld && old.HW.Cores > 0 && res.HW.Cores > 0 && !old.HW.same(res.HW) {
		hadOld = false // other hardware: the old capacity says nothing now
	}
	// An RTT this probe could not measure is the last measured one, still
	// marked unknown so it is measured again soon.
	if res.RTTUnknown && hadOld && old.RTTSec > 0 {
		res.RTTSec = old.RTTSec
	}
	// A busy reading never replaces an idle one that read more: the old
	// capacity stays, the refresh backs off (review r2 M-a).
	keepOld := res.Busy > poolProbeBusyPct && hadOld && old.Busy <= poolProbeBusyPct && old.Ops >= res.Ops
	f := pc.failed[node]
	if res.soft() {
		f.at, f.n = now, f.n+1
		pc.failed[node] = f
	} else {
		delete(pc.failed, node)
	}
	out := res
	if keepOld {
		if old.RTTUnknown && !res.RTTUnknown && res.RTTSec > 0 {
			old.RTTSec, old.LinkBps, old.RTTUnknown = res.RTTSec, res.LinkBps, false
		}
		out = *old
	} else {
		pc.entries[node] = &res
	}
	pc.prune(now)
	pc.mu.Unlock()
	pc.save()
	ev := log.Info()
	if res.soft() {
		ev = log.Warn().Dur("next_try_in", f.backoff()).Bool("rtt_unknown", res.RTTUnknown)
	}
	ev = ev.Str("peer", node).Float64("usable_cores", res.UsableCores).Float64("ops_per_sec", res.Ops).
		Float64("busy_pct", res.Busy).Float64("rtt_s", res.RTTSec).Float64("link_bytes_per_sec", res.LinkBps)
	if keepOld {
		ev.Time("keeping_probe_from", time.Unix(old.At, 0)).Float64("kept_ops_per_sec", old.Ops).
			Msg("pool probe read the peer busy; keeping the older idle probe")
	} else {
		ev.Msg("pool probe")
	}
	return out, true
}

// ensureAsync is ensure for the plan path, which never waits on a probe
// (review M5): it returns what is cached at once and, when a probe is due
// and none is running, starts one in the background for the next plan.
func (pc *probeCache) ensureAsync(node string, now time.Time, cur poolHW, curOK bool, fetch func() (poolProbe, error)) (poolProbe, bool) {
	pc.mu.Lock()
	e, ok, due := pc.state(node, now, cur, curOK)
	running := pc.inflight[node] != nil
	var out poolProbe
	if ok {
		out = *e
	}
	pc.mu.Unlock()
	if due && !running {
		log.Debug().Str("peer", node).Bool("have_older", ok).Msg("pool probe started in the background; planning with what is cached")
		go pc.ensure(node, now, cur, curOK, fetch)
	}
	return out, ok
}

// save writes the cache; encode and write happen in one saveMu section.
func (pc *probeCache) save() {
	pc.saveMu.Lock()
	defer pc.saveMu.Unlock()
	pc.mu.Lock()
	b, err := json.Marshal(pc.entries)
	pc.mu.Unlock()
	if err != nil {
		log.Warn().Err(err).Str("path", pc.path).Msg("could not encode pool probe cache")
		return
	}
	write := pc.write
	if write == nil {
		write = writeFileAtomic
	}
	if err := write(pc.path, b); err != nil {
		log.Warn().Err(err).Str("path", pc.path).Msg("could not save pool probe cache")
	}
}

func (s *Server) poolProbes() *probeCache {
	return openProbeCache(filepath.Join(userdir.Data(), "poolprobe.json"))
}

// selfProbeNow is this node's own calibration (no link part). Busy is the
// higher of the CPU this machine was using before it started (the
// heartbeat's windowed reading) and the share of the calibration's own time
// other work took: a probe taken under load reads low and is refreshed
// soon (review M4, r2 M-b). One calibration runs at a time on this machine,
// whether for itself or for a peer that asked: two at once would halve each
// other (review r2 L-f).
func (s *Server) selfProbeNow() (poolProbe, error) {
	calibMu.Lock()
	defer calibMu.Unlock()
	before := heartbeat.CPUPercent()
	usable := probeUsableCores("/sys/fs/cgroup", cgroups.Self(), runtime.NumCPU())
	ops, per, during := calibrateFn(usable)
	busy := math.Max(before, during)
	s.selfMu.RLock()
	hw, _ := capsHW(s.selfCaps)
	s.selfMu.RUnlock()
	return poolProbe{Version: poolProbeVersion, Node: s.nodeID, UsableCores: usable, HostCores: runtime.NumCPU(),
		Ops: ops, OpsPerCore: per, HW: hw, Busy: busy}, nil
}

// calibMu serialises every calibration on this machine.
var calibMu sync.Mutex

var (
	peerProbeMu   sync.Mutex
	peerProbeLast poolProbe
	peerProbeAt   time.Time
)

// handlePoolProbe answers a submitter's join probe with this node's
// calibration (reused for poolProbeReuse).
func (s *Server) handlePoolProbe(w http.ResponseWriter, r *http.Request) {
	peerProbeMu.Lock()
	defer peerProbeMu.Unlock()
	if time.Since(peerProbeAt) > poolProbeReuse || peerProbeLast.Node != s.nodeID {
		p, err := s.selfProbeNow()
		if err != nil {
			log.Warn().Err(err).Msg("pool probe: calibration failed")
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		peerProbeLast, peerProbeAt = p, time.Now()
	}
	writeJSON(w, http.StatusOK, peerProbeLast)
}

var (
	probeBlobOnce sync.Once
	probeBlob     []byte
)

// handlePoolProbeBlob serves ?bytes=N (at most poolProbeBlobMax) of
// incompressible bytes for the link probe; bytes=0 is the RTT ping.
func (s *Server) handlePoolProbeBlob(w http.ResponseWriter, r *http.Request) {
	n, err := strconv.Atoi(r.URL.Query().Get("bytes"))
	if err != nil || n < 0 || n > poolProbeBlobMax {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": fmt.Sprintf("bytes must be 0..%d", poolProbeBlobMax)})
		return
	}
	probeBlobOnce.Do(func() {
		probeBlob = make([]byte, poolProbeBlobMax)
		rand.New(rand.NewSource(1)).Read(probeBlob)
	})
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Length", strconv.Itoa(n))
	if _, err := w.Write(probeBlob[:n]); err != nil {
		log.Debug().Err(err).Msg("pool probe: link probe reader left early")
	}
}

// probeGet starts one GET of path on addr under its own timeout; the
// caller reads and closes the body, then calls cancel.
func probeGet(addr, path string, timeout time.Duration) (*http.Response, context.CancelFunc, error) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+addr+path, nil)
	if err != nil {
		cancel()
		return nil, nil, err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		cancel()
		return nil, nil, err
	}
	if resp.StatusCode != http.StatusOK {
		resp.Body.Close()
		cancel()
		return nil, nil, fmt.Errorf("%s answered %s", path, resp.Status)
	}
	return resp, cancel, nil
}

// fetchPeerProbe asks the peer at addr for its calibration (the part a
// plan needs; an error fails the probe), then measures the link: three
// empty round trips (best = RTT) and one transfer of up to
// poolProbeLinkBytes under its own deadline, the bandwidth taken from what
// arrived by then. A link too slow for the transfer, or one that drops it,
// leaves RTTSec or LinkBps zero (logged) and the probe still succeeds
// (review M6): before, one 5 s deadline covered all of it, so a link under
// about 3.6 Mbit/s never got a probe and paid 2 MB every 10 minutes.
func fetchPeerProbe(addr string) (poolProbe, error) {
	var p poolProbe
	resp, cancel, err := probeGet(addr, "/v1/pool/probe", poolProbeTimeout)
	if err != nil {
		return p, err
	}
	err = json.NewDecoder(io.LimitReader(resp.Body, 64<<10)).Decode(&p)
	resp.Body.Close()
	cancel()
	if err != nil {
		return p, fmt.Errorf("probe answer unreadable: %w", err)
	}
	rtt := math.Inf(1)
	for i := 0; i < 3; i++ {
		t0 := time.Now()
		resp, cancel, err := probeGet(addr, "/v1/pool/probe/blob?bytes=0", pingTimeout)
		if err == nil {
			_, err = io.Copy(io.Discard, resp.Body)
			resp.Body.Close()
			cancel()
		}
		if err != nil {
			log.Info().Err(err).Str("peer", p.Node).Str("at", addr).Msg("pool probe: link RTT not measured; capacity kept, RTT unknown")
			p.RTTUnknown = true
			return p, nil
		}
		rtt = math.Min(rtt, time.Since(t0).Seconds())
	}
	p.RTTSec = rtt
	t0 := time.Now()
	resp, cancel, err = probeGet(addr, "/v1/pool/probe/blob?bytes="+strconv.Itoa(poolProbeLinkBytes), poolProbeLinkTimeout)
	if err != nil {
		log.Info().Err(err).Str("peer", p.Node).Str("at", addr).Msg("pool probe: link transfer failed; bandwidth unknown, capacity kept")
		return p, nil
	}
	n, rerr := io.Copy(io.Discard, io.LimitReader(resp.Body, poolProbeBlobMax))
	resp.Body.Close()
	cancel()
	if n >= poolProbeLinkMin {
		d := max(time.Since(t0)-time.Duration(rtt*float64(time.Second)), time.Millisecond)
		p.LinkBps = float64(n) / d.Seconds()
		if rerr == nil {
			p.linkN, p.linkD = n, d
		}
	}
	if rerr != nil {
		log.Info().Err(rerr).Str("peer", p.Node).Int64("bytes", n).Float64("link_bytes_per_sec", p.LinkBps).
			Msg("pool probe: link transfer cut at its deadline; bandwidth from what arrived")
	}
	return p, nil
}

// probeAsync is node's probe as the plan may use it now (addr "" = this
// node): never waits; a due probe runs in the background.
func (s *Server) probeAsync(node, addr string) (poolProbe, bool) {
	pc := s.poolProbes()
	cur, curOK := s.poolHWOf(node)
	fetch := func() (poolProbe, error) {
		p, err := fetchPeerProbe(addr)
		if err == nil {
			p.feedLink(node)
		}
		return p, err
	}
	if addr == "" {
		fetch = s.selfProbeNow
	}
	return pc.ensureAsync(node, time.Now(), cur, curOK, fetch)
}

// poolProbeCap is machine's probed capacity (loops/s), for cold priors.
func (s *Server) poolProbeCap(machine string) (float64, bool) {
	cur, curOK := s.poolHWOf(machine)
	p, ok := s.poolProbes().cached(machine, time.Now(), cur, curOK)
	return p.Ops, ok && finitePos(p.Ops)
}

// poolProbeRatio is the plan's prior for a peer nothing has measured: its
// probed capacity over this node's, and a fixed cost of the dispatch floor
// plus the probed round trip. It never waits (review M5): with no probe
// cached yet it starts one and the plan uses the core-count prior. A peer
// known only by its address is not probed: a probe is keyed by node id.
func (s *Server) poolProbeRatio(peer, key string) (ratio, setup float64, ok bool) {
	if !isNodeKey(key) {
		return 0, 0, false
	}
	self, okS := s.probeAsync(s.nodeID, "")
	p, okP := s.probeAsync(key, peer)
	if !okS || !okP {
		return 0, 0, false
	}
	r, ok := probeRatio(self, p)
	if !ok {
		return 0, 0, false
	}
	return r, poolStatsOverhead + p.RTTSec, true
}

// handlePoolHistory serves this node's own pool measurements (A2) to a
// trusted peer; the auth middleware in front of every route is the trust.
// now is this node's clock, so the receiver can correct for skew.
func (s *Server) handlePoolHistory(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{
		"version": poolProbeVersion,
		"node":    s.nodeID,
		"now":     time.Now().Unix(),
		"entries": s.poolStats().sharedSummary(time.Now(), poolSharedMaxSend),
	})
}

// historySkew is the sender's clock minus this one's, from the sender's
// now and the middle of the request; under 2 s (the timestamps' one-second
// resolution plus the trip) it is taken as none, and an answer without now
// gives none.
func historySkew(senderNow int64, start, end time.Time) time.Duration {
	if senderNow <= 0 {
		return 0
	}
	mid := start.Add(end.Sub(start) / 2)
	skew := time.Unix(senderNow, 0).Sub(mid)
	if skew > -2*time.Second && skew < 2*time.Second {
		return 0
	}
	return skew.Truncate(time.Second)
}

// pullPoolHistory fetches one peer's summary and merges it as priors.
func (s *Server) pullPoolHistory(node, addr string) {
	start := time.Now()
	resp, cancel, err := probeGet(addr, "/v1/pool/history", poolProbeTimeout)
	if err != nil {
		log.Warn().Err(err).Str("peer", node).Msg("pool history: peer unreachable or refused (older build?); keeping what we have")
		return
	}
	defer cancel()
	defer resp.Body.Close()
	var body struct {
		Version int               `json:"version"`
		Node    string            `json:"node"`
		Now     int64             `json:"now"`
		Entries []poolSharedEntry `json:"entries"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, poolSharedMaxBody)).Decode(&body); err != nil {
		log.Warn().Err(err).Str("peer", node).Msg("pool history: answer unreadable")
		return
	}
	end := time.Now()
	if body.Version != poolProbeVersion {
		log.Warn().Str("peer", node).Int("version", body.Version).Int("want", poolProbeVersion).Msg("pool history: other wire version; ignored")
		return
	}
	if len(body.Entries) > poolSharedMaxSend {
		body.Entries = body.Entries[:poolSharedMaxSend]
	}
	skew := historySkew(body.Now, start, end)
	if skew < -time.Minute || skew > time.Minute {
		log.Info().Str("peer", node).Dur("clock_skew", skew).Msg("pool history: peer clock differs; correcting its timestamps")
	}
	kept := s.poolStats().mergeShared(node, body.Entries, skew, end)
	log.Debug().Str("peer", node).Int("received", len(body.Entries)).Int("kept", kept).Msg("pool history merged")
}

var (
	poolLearnMu   sync.Mutex
	poolLearnPull = map[string]time.Time{} // self node + peer node -> last pull
)

// pullDue reports whether the history pull keyed k is due at now, and marks
// it pulled when it is. Pull times older than two pull periods are
// forgotten (their pull is due anyway), so the map holds current peers only
// (review L1).
func pullDue(k string, now time.Time) bool {
	poolLearnMu.Lock()
	defer poolLearnMu.Unlock()
	for kk, t := range poolLearnPull {
		if now.Sub(t) > 2*poolSharedPullEvery {
			delete(poolLearnPull, kk)
		}
	}
	due := now.Sub(poolLearnPull[k]) >= poolSharedPullEvery
	if due {
		poolLearnPull[k] = now
	}
	return due
}

// poolLearnPeers runs after each poll round: it probes peers this node has
// not probed (or whose probe is due), probes this node once, and pulls
// shared history from each healthy peer every poolSharedPullEvery. All in
// the background; only when pool spill is on.
func (s *Server) poolLearnPeers(healths map[string]*PeerHealth) {
	if s.pool == nil || s.pool.coresFn == nil {
		return
	}
	s.probeAsync(s.nodeID, "")
	now := time.Now()
	for _, ph := range healths {
		if ph == nil || ph.Status != "healthy" || ph.NodeID == "" || ph.Host == "" || ph.Port == 0 || !ph.takesPoolWork() {
			continue
		}
		node, addr := ph.NodeID, peerAddr(ph.Host, ph.Port)
		s.probeAsync(node, addr)
		if pullDue(s.nodeID+"\x00"+node, now) {
			go s.pullPoolHistory(node, addr)
		}
	}
}
