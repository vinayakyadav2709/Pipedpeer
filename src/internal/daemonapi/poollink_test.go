package daemonapi

import (
	"bytes"
	"encoding/json"
	"log"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// Case table for FEAT-B (links): latency, bandwidth spread, time-based ageing
// and the receipt's link fields. Time is driven through linkNow.

const mbit = 1e6 / 8 // bytes/s in one Mbit/s

// fakeClock moves linkNow for one test.
func fakeClock(t *testing.T) *time.Time {
	t.Helper()
	now := time.Date(2026, 12, 9, 12, 0, 0, 0, time.UTC)
	old := linkNow
	linkNow = func() time.Time { return now }
	t.Cleanup(func() { linkNow = old })
	return &now
}

// withPinger turns the RTT ping fallback on for one test (TestMain turns it off).
func withPinger(t *testing.T) {
	t.Helper()
	setLinkPinger(pingPeer)
	t.Cleanup(func() { setLinkPinger(nil) })
}

func noRTTHook(t *testing.T) {
	t.Helper()
	setLinkRTTHook(nil)
	t.Cleanup(func() { setLinkRTTHook(nil) })
}

// transfer records one bandwidth sample of bps bytes/s on the link to key.
func transfer(key string, bps float64) {
	const n = 4 << 20
	observeLink(key, n, time.Duration(float64(n)/bps*float64(time.Second)))
}

func near(got, want, tol float64) bool { return got >= want*(1-tol) && got <= want*(1+tol) }

func TestLinkSteady(t *testing.T) {
	resetLinks(t)
	now := fakeClock(t)
	setLinkRTTHook(func(string) (time.Duration, time.Duration, bool) {
		return 20 * time.Millisecond, time.Millisecond, true
	})
	t.Cleanup(func() { setLinkRTTHook(nil) })
	for i := 0; i < 8; i++ {
		transfer("p", 100*mbit*(1+0.01*float64(i%3-1)))
		*now = now.Add(30 * time.Second)
	}
	v := linkEstimate("p", "")
	if !v.HaveBW || !near(v.BW, 100*mbit, 0.02) || v.BWDev > 0.03*v.BW {
		t.Fatalf("steady link: %+v", v)
	}
	if !v.HaveRTT || v.RTT != 20*time.Millisecond || v.RTTSource != "quic" {
		t.Fatalf("steady rtt: %+v", v)
	}
	bw, rtt := v.pessimistic(1)
	if bw < 0.95*v.BW || rtt > 22*time.Millisecond {
		t.Fatalf("pessimistic estimate moved on a steady link: %v %v", bw, rtt)
	}
}

func TestLinkAlternating(t *testing.T) {
	resetLinks(t)
	now := fakeClock(t)
	noRTTHook(t)
	for i := 0; i < 8; i++ {
		transfer("p", map[bool]float64{true: 10 * mbit, false: 100 * mbit}[i%2 == 0])
		*now = now.Add(20 * time.Second)
	}
	v := linkEstimate("p", "")
	bw, _ := v.pessimistic(1)
	if v.BWDev < 0.3*v.BW || bw > 0.5*v.BW {
		t.Fatalf("alternating link: mean %v dev %v pessimistic %v", v.BW, v.BWDev, bw)
	}
	if k0, _ := v.pessimistic(0); k0 != v.BW {
		t.Fatalf("k=0 must give the mean: %v", k0)
	}
}

func TestLinkOutlierMovesLittle(t *testing.T) {
	resetLinks(t)
	now := fakeClock(t)
	for i := 0; i < 7; i++ {
		transfer("p", 100*mbit)
		*now = now.Add(time.Minute)
	}
	transfer("p", 10*mbit) // one bad transfer
	v := linkEstimate("p", "")
	if !near(v.BW, 100*mbit, 0.06) {
		t.Fatalf("one outlier moved the mean to %v", v.BW/mbit)
	}
	if bw, _ := v.pessimistic(1); bw < 0.85*100*mbit {
		t.Fatalf("one outlier moved the pessimistic estimate to %v Mbit", bw/mbit)
	}
}

func TestLinkRecoversAfterDegradedHours(t *testing.T) {
	resetLinks(t)
	now := fakeClock(t)
	for i := 0; i < 36; i++ { // 3 h at 10% speed, a transfer every 5 min
		transfer("p", 10*mbit)
		*now = now.Add(5 * time.Minute)
	}
	for i := 0; i < 3; i++ { // normal again: three transfers a minute apart
		transfer("p", 100*mbit)
		*now = now.Add(time.Minute)
	}
	v := linkEstimate("p", "")
	if v.BW < 0.9*100*mbit || v.BWDev > 0.1*v.BW {
		t.Fatalf("3 normal samples after 3 h degraded: mean %v Mbit, dev %v", v.BW/mbit, v.BWDev/mbit)
	}
}

func TestLinkTwoLowSamplesDoNotReset(t *testing.T) {
	resetLinks(t)
	now := fakeClock(t)
	for i := 0; i < 6; i++ {
		transfer("p", 100*mbit)
		*now = now.Add(time.Minute)
	}
	transfer("p", 10*mbit)
	transfer("p", 10*mbit)
	if v := linkEstimate("p", ""); v.BW < 0.6*100*mbit {
		t.Fatalf("two low samples replaced six good ones: %v Mbit", v.BW/mbit)
	}
}

func TestLinkSlowThenIdleIsForgotten(t *testing.T) {
	resetLinks(t)
	now := fakeClock(t)
	for i := 0; i < 24; i++ { // 2 h slow
		transfer("p", 5*mbit)
		*now = now.Add(5 * time.Minute)
	}
	*now = now.Add(48 * time.Hour)
	if v := linkEstimate("p", ""); v.HaveBW {
		t.Fatalf("a 2-day-old slow link still shapes decisions: %+v", v)
	}
	if _, ok := linkStatsFields(nil)["link_bytes_per_sec"]; ok {
		t.Fatal("cluster speed reported from samples past max age")
	}
}

func TestLinkMaxAge(t *testing.T) {
	resetLinks(t)
	now := fakeClock(t)
	transfer("p", 5*mbit)
	*now = now.Add(linkMaxAge + time.Minute)
	if v := linkEstimate("p", ""); v.HaveBW {
		t.Fatalf("sample past max age used: %+v", v)
	}
	transfer("p", 100*mbit)
	if v := linkEstimate("p", ""); !near(v.BW, 100*mbit, 0.001) {
		t.Fatalf("expired sample mixed into a fresh one: %v", v.BW/mbit)
	}
}

func TestLinkFreshSampleDominatesAfterIdle(t *testing.T) {
	resetLinks(t)
	now := fakeClock(t)
	for i := 0; i < 7; i++ {
		transfer("p", 10*mbit)
	}
	*now = now.Add(45 * time.Minute)
	transfer("p", 100*mbit)
	if v := linkEstimate("p", ""); v.BW < 0.8*100*mbit {
		t.Fatalf("45-min-old samples outweigh a fresh one: %v Mbit", v.BW/mbit)
	}
}

func TestLinkSmallTransfersOnly(t *testing.T) {
	resetLinks(t)
	fakeClock(t)
	setLinkRTTHook(func(string) (time.Duration, time.Duration, bool) {
		return 30 * time.Millisecond, 2 * time.Millisecond, true
	})
	t.Cleanup(func() { setLinkRTTHook(nil) })
	observeLink("p", 100, time.Millisecond)
	f := linkStatsFields(nil)
	if _, ok := f["link_bytes_per_sec"]; ok {
		t.Fatalf("small transfer counted as bandwidth: %v", f)
	}
	if f["link_rtt_us"] != 30000 || f["link_rtt_dev_us"] != 2000 {
		t.Fatalf("rtt not reported from small-transfer peers: %v", f)
	}
}

func TestLinkPingFallbackLoggedOnce(t *testing.T) {
	resetLinks(t)
	noRTTHook(t)
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/pool/probe/blob" { // the ping route (FIX-2 L9)
			hits.Add(1)
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()
	addr := strings.TrimPrefix(srv.URL, "http://")
	var buf bytes.Buffer
	old := log.Writer()
	log.SetOutput(&buf)
	defer log.SetOutput(old)
	withPinger(t)
	ensureRTT(addr, "p")
	waitPing(t, "p")
	ensureRTT(addr, "p") // fresh: no second ping, no second line
	v := linkEstimate("p", addr)
	if !v.HaveRTT || v.RTTSource != "ping" || v.RTT <= 0 {
		t.Fatalf("ping fallback gave %+v", v)
	}
	if hits.Load() == 0 {
		t.Fatal("no ping reached the peer")
	}
	if n := strings.Count(buf.String(), "no QUIC RTT"); n != 1 {
		t.Fatalf("fallback logged %d times: %q", n, buf.String())
	}
}

// A ping never overlaps a pool request to the same peer: none starts while
// one is in flight, and one starts once it has ended.
func TestLinkNoPingDuringSend(t *testing.T) {
	resetLinks(t)
	noRTTHook(t)
	withPinger(t)
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()
	addr := strings.TrimPrefix(srv.URL, "http://")
	done := beginSend("s")
	ensureRTT(addr, "s")
	waitPing(t, "s")
	if n := hits.Load(); n != 0 {
		t.Fatalf("pinged %d times during a send", n)
	}
	done()
	ensureRTT(addr, "s")
	waitPing(t, "s")
	if hits.Load() == 0 {
		t.Fatal("no ping after the send ended")
	}
}

// With the pinger off, ensureRTT sends nothing and logs nothing.
func TestLinkPingerOff(t *testing.T) {
	resetLinks(t)
	noRTTHook(t)
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
	}))
	defer srv.Close()
	ensureRTT(strings.TrimPrefix(srv.URL, "http://"), "off")
	waitPing(t, "off")
	time.Sleep(20 * time.Millisecond)
	if n := hits.Load(); n != 0 {
		t.Fatalf("pinger off, yet %d requests reached the peer", n)
	}
}

func waitPing(t *testing.T, key string) {
	t.Helper()
	for i := 0; i < 200; i++ {
		if !pingInFlight(key) {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("ping never finished")
}

func TestLinkPingFailureLogged(t *testing.T) {
	resetLinks(t)
	noRTTHook(t)
	var buf bytes.Buffer
	old := log.Writer()
	log.SetOutput(&buf)
	defer log.SetOutput(old)
	withPinger(t)
	ensureRTT("127.0.0.1:1", "dead")
	waitPing(t, "dead")
	if !strings.Contains(buf.String(), "dead") || !strings.Contains(buf.String(), "ping") {
		t.Fatalf("failed ping not logged with the peer: %q", buf.String())
	}
	if v := linkEstimate("dead", "127.0.0.1:1"); v.HaveRTT {
		t.Fatalf("failed ping produced an RTT: %+v", v)
	}
}

func TestLinkReceiptPart(t *testing.T) {
	resetLinks(t)
	fakeClock(t)
	setLinkRTTHook(func(string) (time.Duration, time.Duration, bool) {
		return 40 * time.Millisecond, 5 * time.Millisecond, true
	})
	t.Cleanup(func() { setLinkRTTHook(nil) })
	noteLinkAddr("10.0.0.2:4243", "p")
	transfer("p", 100*mbit)
	p := &provenance{}
	p.record("peer:10.0.0.2:4243", 3, 12)
	p.record("peer:10.0.0.9:4243", 3, 12) // never measured
	p.record("local", 3, 12)
	b, _ := json.Marshal(p.snapshot())
	var parts []map[string]any
	if err := json.Unmarshal(b, &parts); err != nil {
		t.Fatal(err)
	}
	l, ok := parts[0]["link"].(map[string]any)
	if !ok || l["rtt_ms"] != 40.0 || l["rtt_dev_ms"] != 5.0 || l["bw_bps"] == nil {
		t.Fatalf("measured peer part: %s", b)
	}
	if _, ok := l["bw_dev_bps"]; !ok {
		t.Fatalf("bw deviation missing: %s", b)
	}
	if _, ok := parts[1]["link"]; ok {
		t.Fatalf("unmeasured peer carries link fields: %s", b)
	}
	if _, ok := parts[2]["link"]; ok {
		t.Fatalf("local part carries link fields: %s", b)
	}
}

func TestLinkStatsFieldsSumAndMedian(t *testing.T) {
	resetLinks(t)
	fakeClock(t)
	noRTTHook(t)
	transfer("p", 10*mbit)
	transfer("q", 20*mbit)
	f := linkStatsFields(nil)
	if !near(float64(f["link_bytes_per_sec"]), 30*mbit, 0.01) {
		t.Fatalf("cluster bandwidth is not the sum of peers: %v", f)
	}
	if _, ok := f["link_bytes_per_sec_dev"]; !ok {
		t.Fatalf("deviation not reported: %v", f)
	}
	if _, ok := f["link_rtt_us"]; ok {
		t.Fatalf("rtt reported with no measurement: %v", f)
	}
}
