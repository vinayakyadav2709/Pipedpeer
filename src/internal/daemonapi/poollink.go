package daemonapi

import (
	"io"
	"log"
	"math"
	"net/http"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Link estimates: how fast and how far each peer is, and how steady.
//
// Bandwidth comes from real transfers (observeLink). Round-trip time comes
// from the QUIC connection's own estimate when the peer is reached over
// internet mode (RFC 9002 smoothed RTT and mean deviation, updated on every
// acknowledgement), else from HTTP pings on the same keep-alive transport the
// pool uses (a LAN peer is plain HTTP over TCP).
//
// Nothing here remembers forever. Every sample carries its time; its weight
// halves every linkHalfLife and it is dropped at linkMaxAge, after which the
// link is unknown again and the shim measures it as it did before any
// transfer. One bad transfer moves the estimate little (each sample is
// clipped to a band around the weighted median before it is averaged), and a
// link that recovers is believed after linkRegimeN agreeing samples (the
// older ones are dropped when the newest few agree with each other and lie
// outside that band).
//
// The gate and the compression choice use a pessimistic estimate: mean
// bandwidth minus k deviations, RTT plus k deviations (k = PIPEDPEER_LINK_K,
// default 1), so a link that swings needs a bigger expected gain before work
// moves over it.

const (
	// linkWindow samples per peer and quantity.
	linkWindow = 8
	// linkHalfLife: a home link changes over minutes (Wi-Fi, other traffic
	// on the line); a sample ten minutes old counts half as much as a fresh one.
	linkHalfLife = 10 * time.Minute
	// linkMaxAge: an hour-old transfer says little about the link now, and the
	// shim's fallback probe (8 MB) costs less than a decision made on it.
	linkMaxAge = time.Hour
	// linkClip: samples are clipped to median +- linkClip spreads.
	linkClip = 2.5
	// linkMinSpread: the spread used for clipping is at least this fraction of
	// the median, so a run of identical samples does not clip normal noise.
	linkMinSpread = 0.05
	// linkRegimeN agreeing newest samples (within linkAgree of their mean)
	// outside the older samples' band replace them: the link changed.
	linkRegimeN = 3
	linkAgree   = 0.25
	// linkFloor: the pessimistic bandwidth never goes under this share of the
	// mean (a deviation as large as the mean would otherwise give zero).
	linkFloor = 0.1
	// pingEvery: how often a peer without a QUIC RTT is pinged at most.
	pingEvery   = time.Minute
	pingTimeout = 2 * time.Second
	// pingRounds: the first request may open a connection; it is not counted.
	pingRounds = 3
	// pingHealthRetry: a peer pinged on /health (an older build) is tried
	// on the ping route again this often.
	pingHealthRetry = 10 * time.Minute
)

// linkNow is the clock of every link sample (tests move it).
var linkNow = time.Now

type linkSample struct {
	v  float64
	at time.Time
}

// robustEst is a short, time-aged window of samples of one quantity.
type robustEst struct {
	s []linkSample // oldest first
}

func (e *robustEst) add(v float64, at time.Time) {
	kept := make([]linkSample, 0, linkWindow)
	for _, s := range e.s {
		if at.Sub(s.at) <= linkMaxAge {
			kept = append(kept, s)
		}
	}
	kept = append(kept, linkSample{v, at})
	if len(kept) > linkWindow {
		kept = kept[len(kept)-linkWindow:]
	}
	e.s = kept
	e.regime(at)
}

// regime drops the older samples when the newest linkRegimeN agree with each
// other and sit outside the older samples' clip band: the link changed, and
// what it was before says nothing about what it is now.
func (e *robustEst) regime(now time.Time) {
	n := len(e.s)
	if n <= linkRegimeN {
		return
	}
	last := e.s[n-linkRegimeN:]
	lo, hi, sum := math.Inf(1), math.Inf(-1), 0.0
	for _, s := range last {
		lo, hi, sum = math.Min(lo, s.v), math.Max(hi, s.v), sum+s.v
	}
	mean := sum / float64(linkRegimeN)
	if hi-lo > linkAgree*math.Abs(mean) {
		return
	}
	xs, ws := weighted(e.s[:n-linkRegimeN], now)
	if len(xs) == 0 {
		return
	}
	m, s := medianSpread(xs, ws)
	if math.Abs(mean-m) > linkClip*s {
		e.s = append([]linkSample(nil), last...)
	}
}

// weighted returns the samples younger than linkMaxAge and their recency
// weights, 2^(-age/linkHalfLife).
func weighted(ss []linkSample, now time.Time) (xs, ws []float64) {
	for _, s := range ss {
		age := now.Sub(s.at)
		if age > linkMaxAge {
			continue
		}
		if age < 0 {
			age = 0
		}
		xs = append(xs, s.v)
		ws = append(ws, math.Exp2(-age.Seconds()/linkHalfLife.Seconds()))
	}
	return xs, ws
}

// medianSpread is the weighted median and the clip spread around it: the
// weighted mean absolute deviation from the median, at least linkMinSpread
// of the median.
func medianSpread(xs, ws []float64) (m, s float64) {
	idx := make([]int, len(xs))
	total := 0.0
	for i := range idx {
		idx[i] = i
		total += ws[i]
	}
	sort.Slice(idx, func(a, b int) bool { return xs[idx[a]] < xs[idx[b]] })
	acc := 0.0
	for _, i := range idx {
		acc += ws[i]
		if acc >= total/2 {
			m = xs[i]
			break
		}
	}
	for i := range xs {
		s += ws[i] * math.Abs(xs[i]-m)
	}
	s /= total
	return m, math.Max(s, linkMinSpread*math.Abs(m))
}

// estimate is the robust mean and deviation of the samples younger than
// linkMaxAge; ok=false when there are none.
func (e *robustEst) estimate(now time.Time) (mean, dev float64, ok bool) {
	xs, ws := weighted(e.s, now)
	if len(xs) == 0 {
		return 0, 0, false
	}
	m, s := medianSpread(xs, ws)
	lo, hi := m-linkClip*s, m+linkClip*s
	total := 0.0
	for i := range xs {
		xs[i] = math.Min(math.Max(xs[i], lo), hi)
		mean += ws[i] * xs[i]
		total += ws[i]
	}
	mean /= total
	for i := range xs {
		dev += ws[i] * math.Abs(xs[i]-mean)
	}
	return mean, dev / total, true
}

// linkView is what is known about one peer's link now.
type linkView struct {
	BW, BWDev   float64 // bytes/s
	HaveBW      bool
	RTT, RTTDev time.Duration
	HaveRTT     bool
	RTTSource   string // "quic" or "ping"
}

// pessimistic is the estimate the gate plans with: bandwidth k deviations
// under the mean (never under linkFloor of it), RTT k deviations over.
func (v linkView) pessimistic(k float64) (bw float64, rtt time.Duration) {
	bw = math.Max(v.BW-k*v.BWDev, linkFloor*v.BW)
	rtt = v.RTT + time.Duration(k*float64(v.RTTDev))
	return bw, rtt
}

var linkKWarn sync.Once

// linkK is PIPEDPEER_LINK_K, the number of deviations the pessimistic
// estimate stands off the mean; 1 when unset or not a number >= 0.
func linkK() float64 {
	s := os.Getenv("PIPEDPEER_LINK_K")
	if s == "" {
		return 1
	}
	k, err := strconv.ParseFloat(s, 64)
	if err != nil || k < 0 || math.IsNaN(k) || math.IsInf(k, 0) {
		linkKWarn.Do(func() {
			log.Printf("[link] PIPEDPEER_LINK_K=%q is not a number >= 0; using 1", s)
		})
		return 1
	}
	return k
}

// rttHook reads a peer's RTT from internet mode's QUIC connection; nil
// without internet mode.
type rttHook func(nodeOrAddr string) (srtt, dev time.Duration, ok bool)

var linkRTTHook atomic.Pointer[rttHook]

func setLinkRTTHook(f rttHook) {
	if f == nil {
		linkRTTHook.Store(nil)
		return
	}
	linkRTTHook.Store(&f)
}

// SetLinkRTT installs internet mode's per-peer QUIC RTT reader (looked up by
// node id or by the peer's local forwarder address).
func (s *Server) SetLinkRTT(f func(nodeOrAddr string) (srtt, dev time.Duration, ok bool)) {
	setLinkRTTHook(f)
}

// quicRTT is the QUIC RTT of the path pool traffic to the peer takes: looked
// up by addr, the address the requests dial (a forwarder address when they
// go over internet mode). The node id is used only when no address is known:
// a peer reached over LAN TCP may also hold an internet-mode connection, and
// that path's RTT is not this one's (review L7).
func quicRTT(addr, key string) (srtt, dev time.Duration, ok bool) {
	h := linkRTTHook.Load()
	if h == nil {
		return 0, 0, false
	}
	id := addr
	if id == "" {
		id = key
	}
	if id == "" {
		return 0, 0, false
	}
	if srtt, dev, ok = (*h)(id); ok && srtt > 0 {
		return srtt, dev, true
	}
	return 0, 0, false
}

// linkEstimate is the link to the peer measured as key (addr: its address,
// when the caller has it; else the one last noted for key).
func linkEstimate(key, addr string) linkView {
	var v linkView
	now := linkNow()
	links.Lock()
	var rttMean, rttDev float64
	var havePing bool
	if l := links.m[key]; l != nil {
		v.BW, v.BWDev, v.HaveBW = l.bw.estimate(now)
		rttMean, rttDev, havePing = l.rtt.estimate(now)
		if addr == "" {
			addr = l.addr
		}
	}
	links.Unlock()
	if srtt, dev, ok := quicRTT(addr, key); ok {
		v.RTT, v.RTTDev, v.HaveRTT, v.RTTSource = srtt, dev, true, "quic"
	} else if havePing {
		v.RTT = time.Duration(rttMean * float64(time.Second))
		v.RTTDev = time.Duration(rttDev * float64(time.Second))
		v.HaveRTT, v.RTTSource = true, "ping"
	}
	return v
}

// noteLinkAddr remembers which measurement key a peer address belongs to.
func noteLinkAddr(addr, key string) {
	if addr == "" || key == "" {
		return
	}
	links.Lock()
	linkFor(key).addr = addr
	links.byAddr[addr] = key
	links.Unlock()
}

// observeRTT records one round-trip sample on the link to key.
func observeRTT(key string, d time.Duration) {
	if d <= 0 {
		return
	}
	links.Lock()
	linkFor(key).rtt.add(d.Seconds(), linkNow())
	links.Unlock()
}

// linkPinger measures a peer's RTT when QUIC has none (pingPeer by default).
// Nil turns the fallback off: the RTT is then unknown unless QUIC carries it.
var linkPinger atomic.Pointer[func(addr, key string)]

func init() { setLinkPinger(pingPeer) }

func setLinkPinger(f func(addr, key string)) {
	if f == nil {
		linkPinger.Store(nil)
		return
	}
	linkPinger.Store(&f)
}

// beginSend marks a pool request to key as in flight until the returned
// func runs. A ping never overlaps one: it would queue behind the body on
// the shared connection and measure the transfer, not the path.
func beginSend(key string) (done func()) {
	links.Lock()
	l := linkFor(key)
	l.sending++
	l.sends++
	links.Unlock()
	var once sync.Once
	return func() {
		once.Do(func() {
			links.Lock()
			linkFor(key).sending--
			links.Unlock()
		})
	}
}

// sendInFlight reports whether a pool request to key is in flight.
func sendInFlight(key string) bool {
	links.Lock()
	defer links.Unlock()
	l := links.m[key]
	return l != nil && l.sending > 0
}

// ensureRTT makes sure the link to a peer has an RTT: QUIC's when internet
// mode carries it, else a ping round in the background, at most once per
// pingEvery and only while no pool request to the peer is in flight. The
// fallback is logged once per peer.
func ensureRTT(addr, key string) {
	noteLinkAddr(addr, key)
	if _, _, ok := quicRTT(addr, key); ok {
		return
	}
	ping := linkPinger.Load()
	if ping == nil {
		return
	}
	links.Lock()
	l := linkFor(key)
	if l.sending > 0 || l.pinging || (!l.pingAt.IsZero() && linkNow().Sub(l.pingAt) < pingEvery) {
		links.Unlock()
		return
	}
	l.pinging, l.pingAt = true, linkNow()
	first := !l.saidNoQUIC
	l.saidNoQUIC = true
	links.Unlock()
	if first {
		log.Printf("[link] no QUIC RTT for %s (%s); measuring RTT with HTTP pings", key, addr)
	}
	go (*ping)(addr, key)
}

// sendCount is how many pool requests to key have started: a ping compares
// it before and after its GET to tell whether one overlapped.
func sendCount(key string) uint64 {
	links.Lock()
	defer links.Unlock()
	if l := links.m[key]; l != nil {
		return l.sends
	}
	return 0
}

// pingInFlight reports whether a ping round to key is running.
func pingInFlight(key string) bool {
	links.Lock()
	defer links.Unlock()
	l := links.m[key]
	return l != nil && l.pinging
}

// pingClient shares the default transport's keep-alive connections with
// postPeer, so a ping measures the path pool bodies take.
var pingClient = &http.Client{Timeout: pingTimeout}

// pingPath is the ping request: the link probe's empty blob, which answers
// without work. /health (which reads memory, CPU, cgroups and GPUs on every
// call, review L9) is the fallback for a peer of an older build.
const (
	pingPath       = "/v1/pool/probe/blob?bytes=0"
	pingPathHealth = "/health"
)

// pingPeer times pingRounds GETs of pingPath; the first may include a new
// connection's handshake and is not recorded, nor is a round a pool request
// to the peer overlapped (it measured the queue behind that body).
func pingPeer(addr, key string) {
	defer func() {
		links.Lock()
		if l := links.m[key]; l != nil {
			l.pinging = false
		}
		links.Unlock()
	}()
	links.Lock()
	path := pingPath
	retry := false
	if l := links.m[key]; l != nil && l.pingHealth {
		if linkNow().Sub(l.pingHealthAt) < pingHealthRetry {
			path = pingPathHealth
		} else {
			retry = true
		}
	}
	links.Unlock()
	if retry {
		log.Printf("[link] %s (%s): trying %s again (pinged on %s since it lacked it)", key, addr, pingPath, pingPathHealth)
	}
	for i := 0; i < pingRounds; i++ {
		if sendInFlight(key) {
			log.Printf("[link] ping round to %s (%s) stopped after %d of %d: a pool request is in flight; next round in %v", key, addr, i, pingRounds, pingEvery)
			return
		}
		sends := sendCount(key)
		start := time.Now()
		resp, err := pingClient.Get("http://" + addr + path)
		if err != nil {
			log.Printf("[link] ping to %s (%s) failed: %v", key, addr, err)
			return
		}
		_, err = io.Copy(io.Discard, io.LimitReader(resp.Body, 1<<20))
		resp.Body.Close()
		d := time.Since(start)
		if err != nil {
			log.Printf("[link] ping to %s (%s): reading reply: %v", key, addr, err)
			return
		}
		if resp.StatusCode == http.StatusNotFound && path == pingPath {
			log.Printf("[link] %s (%s) has no %s (older build); pinging %s instead", key, addr, pingPath, pingPathHealth)
			path = pingPathHealth
			links.Lock()
			l := linkFor(key)
			l.pingHealth, l.pingHealthAt = true, linkNow()
			links.Unlock()
			continue
		}
		if retry && path == pingPath && resp.StatusCode == http.StatusOK {
			retry = false
			log.Printf("[link] %s (%s) answers %s now; pinging there", key, addr, pingPath)
			links.Lock()
			if l := links.m[key]; l != nil {
				l.pingHealth = false
			}
			links.Unlock()
		}
		if resp.StatusCode != http.StatusOK {
			log.Printf("[link] ping to %s (%s) answered %s; no RTT this round", key, addr, resp.Status)
			return
		}
		if sendCount(key) != sends {
			log.Printf("[link] ping to %s (%s) overlapped a pool request; sample dropped", key, addr)
			continue
		}
		if i > 0 {
			observeRTT(key, d)
		}
	}
}

// linkReport is a part's link, for the run receipt: fields only when known.
type linkReport struct {
	RTTMs    *float64 `json:"rtt_ms,omitempty"`
	RTTDevMs *float64 `json:"rtt_dev_ms,omitempty"`
	BWBps    *int64   `json:"bw_bps,omitempty"`
	BWDevBps *int64   `json:"bw_dev_bps,omitempty"`
}

func (v linkView) report() *linkReport {
	if !v.HaveBW && !v.HaveRTT {
		return nil
	}
	r := &linkReport{}
	if v.HaveRTT {
		ms := math.Round(float64(v.RTT)/float64(time.Millisecond)*10) / 10
		dev := math.Round(float64(v.RTTDev)/float64(time.Millisecond)*10) / 10
		r.RTTMs, r.RTTDevMs = &ms, &dev
	}
	if v.HaveBW {
		bw, dev := int64(v.BW), int64(v.BWDev)
		r.BWBps, r.BWDevBps = &bw, &dev
	}
	return r
}

// linkReportFor is the link of a receipt part's where ("peer:<host:port>");
// nil for local work and for a peer never measured.
func linkReportFor(where string) *linkReport {
	addr, ok := strings.CutPrefix(where, "peer:")
	if !ok {
		return nil
	}
	links.Lock()
	key := links.byAddr[addr]
	links.Unlock()
	if key == "" {
		return nil
	}
	return linkEstimate(key, addr).report()
}

// linkStatsFields are the link fields of /v1/pool/stats (integers, each only
// when measured): link_bytes_per_sec and link_bytes_per_sec_dev are sums over
// peers (the shim's cost models expect the aggregate); link_rtt_us and
// link_rtt_dev_us are the median peer's RTT and its deviation. keep selects
// the peers in the pool now (nil = every measured link): a peer that left
// within the hour would otherwise still add its bandwidth, and the shim,
// dividing by the current peer count, overstate each link (review L6).
func linkStatsFields(keep func(key, addr string) bool) map[string]int64 {
	out := map[string]int64{}
	links.Lock()
	type peer struct{ key, addr string }
	var peers []peer
	for k, l := range links.m {
		if keep == nil || keep(k, l.addr) {
			peers = append(peers, peer{k, l.addr})
		}
	}
	links.Unlock()
	var sum, sumDev float64
	var haveBW bool
	var rtts []linkView
	for _, p := range peers {
		v := linkEstimate(p.key, p.addr)
		if v.HaveBW {
			sum, sumDev, haveBW = sum+v.BW, sumDev+v.BWDev, true
		}
		if v.HaveRTT {
			rtts = append(rtts, v)
		}
	}
	if haveBW {
		out["link_bytes_per_sec"] = int64(sum)
		out["link_bytes_per_sec_dev"] = int64(sumDev)
	}
	if len(rtts) > 0 {
		sort.Slice(rtts, func(a, b int) bool { return rtts[a].RTT < rtts[b].RTT })
		m := rtts[(len(rtts)-1)/2]
		out["link_rtt_us"] = m.RTT.Microseconds()
		out["link_rtt_dev_us"] = m.RTTDev.Microseconds()
	}
	return out
}
