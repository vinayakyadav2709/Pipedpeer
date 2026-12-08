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
	// A failed probe is retried after this, not on every plan.
	poolProbeRetry = 10 * time.Minute
	// How long a plan waits for a probe already running (or started for
	// it) before it plans with the older prior.
	poolProbePlanWait = 1500 * time.Millisecond
	// Link probe: one transfer of this size, and the largest a peer serves.
	poolProbeLinkBytes = 2 << 20
	poolProbeBlobMax   = 4 << 20
	poolProbeTimeout   = 5 * time.Second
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
	At          int64   `json:"at"`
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

// calibrate measures one core (best of 3 x 50 ms) and all usable cores
// together (best of 2 x 150 ms): about 0.45 s of wall time. Best-of keeps a
// brief co-tenant from setting the number.
func calibrate(usable float64) (ops, perCore float64) {
	for i := 0; i < 3; i++ {
		perCore = math.Max(perCore, probeSpin(50*time.Millisecond))
	}
	k := max(1, int(math.Ceil(usable)))
	for round := 0; round < 2; round++ {
		var wg sync.WaitGroup
		var mu sync.Mutex
		var sum float64
		for i := 0; i < k; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				r := probeSpin(150 * time.Millisecond)
				mu.Lock()
				sum += r
				mu.Unlock()
			}()
		}
		wg.Wait()
		ops = math.Max(ops, sum)
	}
	// The quota is enforced per 100 ms period, so a short burst can beat
	// it; never claim more than one core's speed times the usable cores.
	return math.Min(ops, perCore*usable), perCore
}

// probeCache is the submitter's record of probed nodes, one per file.
type probeCache struct {
	path     string
	mu       sync.Mutex
	entries  map[string]*poolProbe
	failed   map[string]time.Time
	inflight map[string]chan struct{}
}

var probeCaches sync.Map // path -> *probeCache

func newProbeCache(path string) *probeCache {
	pc := &probeCache{path: path, entries: map[string]*poolProbe{}, failed: map[string]time.Time{}, inflight: map[string]chan struct{}{}}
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

// cached is node's usable probe without probing.
func (pc *probeCache) cached(node string, now time.Time, cur poolHW, curOK bool) (poolProbe, bool) {
	pc.mu.Lock()
	defer pc.mu.Unlock()
	if e, ok := pc.usable(node, now, cur, curOK); ok {
		return *e, true
	}
	return poolProbe{}, false
}

// ensure returns node's probe, running fetch when there is none younger
// than poolProbeFresh for its current hardware (one fetch per node at a
// time; a failed one is retried after poolProbeRetry). A failure is logged
// with the node id and leaves the older probe, if still usable, in use.
func (pc *probeCache) ensure(node string, now time.Time, cur poolHW, curOK bool, fetch func() (poolProbe, error)) (poolProbe, bool) {
	pc.mu.Lock()
	e, ok := pc.usable(node, now, cur, curOK)
	if ok && now.Sub(time.Unix(e.At, 0)) < poolProbeFresh {
		pc.mu.Unlock()
		return *e, true
	}
	if t, failed := pc.failed[node]; failed && now.Sub(t) < poolProbeRetry {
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

	res, err := fetch()

	pc.mu.Lock()
	delete(pc.inflight, node)
	close(ch)
	if err == nil && res.Version != poolProbeVersion {
		err = fmt.Errorf("probe version %d, this build speaks %d", res.Version, poolProbeVersion)
	}
	if err == nil && !(res.Ops > 0) {
		err = fmt.Errorf("probe reported no capacity")
	}
	if err != nil {
		pc.failed[node] = now
		e, ok = pc.usable(node, now, cur, curOK)
		pc.mu.Unlock()
		ev := log.Warn().Err(err).Str("peer", node)
		if ok {
			ev.Time("keeping_probe_from", time.Unix(e.At, 0)).Msg("pool probe failed; keeping the older probe")
			return *e, true
		}
		ev.Msg("pool probe failed; planning with the core-count prior")
		return poolProbe{}, false
	}
	delete(pc.failed, node)
	res.At = now.Unix()
	if res.HW.Cores == 0 && curOK {
		res.HW = cur
	}
	pc.entries[node] = &res
	b, merr := json.Marshal(pc.entries)
	pc.mu.Unlock()
	if merr != nil {
		log.Warn().Err(merr).Str("path", pc.path).Msg("could not encode pool probe cache")
	} else if werr := writeFileAtomic(pc.path, b); werr != nil {
		log.Warn().Err(werr).Str("path", pc.path).Msg("could not save pool probe cache")
	}
	log.Info().Str("peer", node).Float64("usable_cores", res.UsableCores).Float64("ops_per_sec", res.Ops).
		Float64("rtt_s", res.RTTSec).Float64("link_bytes_per_sec", res.LinkBps).Msg("pool probe")
	return res, true
}

func (s *Server) poolProbes() *probeCache {
	return openProbeCache(filepath.Join(userdir.Data(), "poolprobe.json"))
}

// selfProbe is this node's own calibration (no link part).
var selfProbeMu sync.Mutex

func (s *Server) selfProbeNow() (poolProbe, error) {
	usable := probeUsableCores("/sys/fs/cgroup", cgroups.Self(), runtime.NumCPU())
	ops, per := calibrate(usable)
	s.selfMu.RLock()
	hw, _ := capsHW(s.selfCaps)
	s.selfMu.RUnlock()
	return poolProbe{Version: poolProbeVersion, Node: s.nodeID, UsableCores: usable, HostCores: runtime.NumCPU(),
		Ops: ops, OpsPerCore: per, HW: hw}, nil
}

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

// fetchPeerProbe asks the peer at addr for its calibration, then times
// three empty round trips (best = RTT) and one poolProbeLinkBytes transfer.
func fetchPeerProbe(addr string) (poolProbe, error) {
	var p poolProbe
	ctx, cancel := context.WithTimeout(context.Background(), poolProbeTimeout)
	defer cancel()
	client := &http.Client{}
	get := func(path string) ([]byte, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+addr+path, nil)
		if err != nil {
			return nil, err
		}
		resp, err := client.Do(req)
		if err != nil {
			return nil, err
		}
		defer resp.Body.Close()
		b, err := io.ReadAll(io.LimitReader(resp.Body, poolProbeBlobMax+1))
		if err != nil {
			return nil, err
		}
		if resp.StatusCode != http.StatusOK {
			return nil, fmt.Errorf("%s answered %s", path, resp.Status)
		}
		return b, nil
	}
	b, err := get("/v1/pool/probe")
	if err != nil {
		return p, err
	}
	if err := json.Unmarshal(b, &p); err != nil {
		return p, fmt.Errorf("probe answer unreadable: %w", err)
	}
	rtt := math.Inf(1)
	for i := 0; i < 3; i++ {
		t0 := time.Now()
		if _, err := get("/v1/pool/probe/blob?bytes=0"); err != nil {
			return p, fmt.Errorf("link probe: %w", err)
		}
		rtt = math.Min(rtt, time.Since(t0).Seconds())
	}
	t0 := time.Now()
	blob, err := get("/v1/pool/probe/blob?bytes=" + strconv.Itoa(poolProbeLinkBytes))
	if err != nil {
		return p, fmt.Errorf("link probe: %w", err)
	}
	p.RTTSec = rtt
	p.LinkBps = float64(len(blob)) / math.Max(time.Since(t0).Seconds()-rtt, 1e-3)
	return p, nil
}

// ensureProbe probes node (at addr; "" = this node) if needed, waiting at
// most wait for the answer; past that the probe goes on in the background
// and the cached probe, if any, is returned.
func (s *Server) ensureProbe(node, addr string, wait time.Duration) (poolProbe, bool) {
	pc := s.poolProbes()
	cur, curOK := s.poolHWOf(node)
	fetch := func() (poolProbe, error) { return fetchPeerProbe(addr) }
	if addr == "" {
		fetch = func() (poolProbe, error) {
			selfProbeMu.Lock()
			defer selfProbeMu.Unlock()
			return s.selfProbeNow()
		}
	}
	type res struct {
		p  poolProbe
		ok bool
	}
	done := make(chan res, 1)
	go func() {
		p, ok := pc.ensure(node, time.Now(), cur, curOK, fetch)
		done <- res{p, ok}
	}()
	select {
	case r := <-done:
		return r.p, r.ok
	case <-time.After(wait):
		log.Info().Str("peer", node).Dur("waited", wait).Msg("pool probe still running; planning with what is cached")
		return pc.cached(node, time.Now(), cur, curOK)
	}
}

// poolProbeCap is machine's probed capacity (loops/s), for cold priors.
func (s *Server) poolProbeCap(machine string) (float64, bool) {
	cur, curOK := s.poolHWOf(machine)
	p, ok := s.poolProbes().cached(machine, time.Now(), cur, curOK)
	return p.Ops, ok && p.Ops > 0
}

// poolProbeRatio is the plan's prior for a peer nothing has measured: its
// probed capacity over this node's, and a fixed cost of the dispatch floor
// plus the probed round trip.
func (s *Server) poolProbeRatio(peer, key string) (ratio, setup float64, ok bool) {
	self, okS := s.ensureProbe(s.nodeID, "", poolProbePlanWait)
	p, okP := s.ensureProbe(key, peer, poolProbePlanWait)
	if !okS || !okP || self.Ops <= 0 || p.Ops <= 0 {
		return 0, 0, false
	}
	return p.Ops / self.Ops, poolStatsOverhead + p.RTTSec, true
}

// handlePoolHistory serves this node's own pool measurements (A2) to a
// trusted peer; the auth middleware in front of every route is the trust.
func (s *Server) handlePoolHistory(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{
		"version": poolProbeVersion,
		"node":    s.nodeID,
		"entries": s.poolStats().sharedSummary(time.Now(), poolSharedMaxSend),
	})
}

// pullPoolHistory fetches one peer's summary and merges it as priors.
func (s *Server) pullPoolHistory(node, addr string) {
	ctx, cancel := context.WithTimeout(context.Background(), poolProbeTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+addr+"/v1/pool/history", nil)
	if err != nil {
		log.Warn().Err(err).Str("peer", node).Msg("pool history: bad request")
		return
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		log.Warn().Err(err).Str("peer", node).Msg("pool history: peer unreachable; keeping what we have")
		return
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		log.Warn().Str("peer", node).Str("status", resp.Status).Msg("pool history: peer refused (older build?); keeping what we have")
		return
	}
	var body struct {
		Version int               `json:"version"`
		Node    string            `json:"node"`
		Entries []poolSharedEntry `json:"entries"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, poolSharedMaxBody)).Decode(&body); err != nil {
		log.Warn().Err(err).Str("peer", node).Msg("pool history: answer unreadable")
		return
	}
	if body.Version != poolProbeVersion {
		log.Warn().Str("peer", node).Int("version", body.Version).Int("want", poolProbeVersion).Msg("pool history: other wire version; ignored")
		return
	}
	if len(body.Entries) > poolSharedMaxSend {
		body.Entries = body.Entries[:poolSharedMaxSend]
	}
	kept := s.poolStats().mergeShared(node, body.Entries, time.Now())
	log.Debug().Str("peer", node).Int("received", len(body.Entries)).Int("kept", kept).Msg("pool history merged")
}

var (
	poolLearnMu   sync.Mutex
	poolLearnPull = map[string]time.Time{} // self node + peer node -> last pull
)

// poolLearnPeers runs after each poll round: it probes peers this node has
// not probed (or whose probe is stale), probes this node once, and pulls
// shared history from each healthy peer every poolSharedPullEvery. All in
// the background; only when pool spill is on.
func (s *Server) poolLearnPeers(healths map[string]*PeerHealth) {
	if s.pool == nil || s.pool.coresFn == nil {
		return
	}
	go s.ensureProbe(s.nodeID, "", poolProbeTimeout)
	now := time.Now()
	for _, ph := range healths {
		if ph == nil || ph.Status != "healthy" || ph.NodeID == "" || ph.Host == "" || ph.Port == 0 || !ph.takesPoolWork() {
			continue
		}
		node, addr := ph.NodeID, fmt.Sprintf("%s:%d", ph.Host, ph.Port)
		go s.ensureProbe(node, addr, poolProbeTimeout)
		k := s.nodeID + "\x00" + node
		poolLearnMu.Lock()
		due := now.Sub(poolLearnPull[k]) >= poolSharedPullEvery
		if due {
			poolLearnPull[k] = now
		}
		poolLearnMu.Unlock()
		if due {
			go s.pullPoolHistory(node, addr)
		}
	}
}
