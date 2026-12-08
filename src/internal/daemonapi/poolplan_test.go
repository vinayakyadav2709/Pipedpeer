package daemonapi

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"
)

// The plan a chunk was divided by rides in the frames receipt as
// plan_pred_s / plan_alone_s / plan_devices, so a run's receipt says what the
// daemon predicted beside what happened. Omitted, not zero, when no plan was
// computed (headcount split, no peers, an older daemon).

// shimReceiptHeader decodes a frames header line the way the shim does
// (transfer.py reads json.loads(first line)["receipt"]).
type shimReceiptHeader struct {
	ResultsFrames int                        `json:"results_frames"`
	Receipt       map[string]json.RawMessage `json:"receipt"`
}

func decodeHeader(t *testing.T, line []byte) shimReceiptHeader {
	t.Helper()
	var h shimReceiptHeader
	if err := json.Unmarshal(bytes.TrimSpace(line), &h); err != nil {
		t.Fatalf("header %q: %v", line, err)
	}
	return h
}

func TestPlanRidesInFramesReceipt(t *testing.T) {
	p := &provenance{}
	p.record("peer:10.0.0.2:4242", 12, 40)
	p.notePlan(2.5, 6.0, 3)
	h := decodeHeader(t, poolFramesHeaderPlan(12, "node-a", p.snapshot(), p.plan()))
	var pred, alone float64
	var devs int
	for k, dst := range map[string]any{"plan_pred_s": &pred, "plan_alone_s": &alone, "plan_devices": &devs} {
		raw, ok := h.Receipt[k]
		if !ok {
			t.Fatalf("receipt lacks %s: %v", k, h.Receipt)
		}
		if err := json.Unmarshal(raw, dst); err != nil {
			t.Fatal(err)
		}
	}
	if pred != 2.5 || alone != 6.0 || devs != 3 {
		t.Fatalf("plan = %v %v %v", pred, alone, devs)
	}
}

func TestNoPlanNoPlanKeys(t *testing.T) {
	p := &provenance{}
	p.record("local", 4, 10)
	line := poolFramesHeaderPlan(4, "node-a", p.snapshot(), p.plan())
	if strings.Contains(string(line), "plan_") {
		t.Fatalf("plan keys without a plan: %s", line)
	}
	// The old entry point stays, and writes no plan either.
	if strings.Contains(string(poolFramesHeader(4, "node-a", p.snapshot())), "plan_") {
		t.Fatal("poolFramesHeader wrote plan keys")
	}
}

func TestMicroChunkPlansAdd(t *testing.T) {
	p := &provenance{}
	p.notePlan(1.0, 3.0, 2)
	p.notePlan(1.5, 4.0, 3)
	got := p.plan()
	if got.PredS != 2.5 || got.AloneS != 7.0 || got.Devices != 3 {
		t.Fatalf("plan = %+v", got)
	}
	var nilProv *provenance
	nilProv.notePlan(1, 1, 1) // must not panic
	if nilProv.plan() != (provPlan{}) {
		t.Fatal("nil provenance has a plan")
	}
}

func TestRelabelKeepsPlan(t *testing.T) {
	p := &provenance{}
	p.record("local", 5, 10)
	p.notePlan(0.8, 2.0, 2)
	body := append(poolFramesHeaderPlan(5, "peer-node", p.snapshot(), p.plan()), []byte("FRAMES")...)
	out := relabelForwardedReceipt(body, "10.0.0.9:4242")
	nl := bytes.IndexByte(out, '\n')
	h := decodeHeader(t, out[:nl])
	if _, ok := h.Receipt["plan_pred_s"]; !ok {
		t.Fatalf("relabel dropped the plan: %s", out[:nl])
	}
	if !strings.Contains(string(h.Receipt["parts"]), "peer:10.0.0.9:4242") {
		t.Fatalf("not relabelled: %s", out[:nl])
	}
	if string(out[nl+1:]) != "FRAMES" {
		t.Fatal("frames changed")
	}
}

func TestPlanSharesNotesPlan(t *testing.T) {
	t.Setenv(splitEnv, "measured")
	pm := newPoolManager()
	ch := &chunk{items: make([]json.RawMessage, 40), prov: &provenance{}}
	shares := pm.planShares(ch, []string{"10.0.0.2:4242", "10.0.0.3:4242"}, true)
	if len(shares) == 0 {
		t.Fatal("no shares")
	}
	got := ch.prov.plan()
	if got.PredS <= 0 || got.AloneS <= 0 || got.Devices != len(shares) {
		t.Fatalf("plan = %+v, shares %d", got, len(shares))
	}
}

func TestHeadcountSplitHasNoPlan(t *testing.T) {
	t.Setenv(splitEnv, "headcount")
	pm := newPoolManager()
	ch := &chunk{items: make([]json.RawMessage, 40), prov: &provenance{}}
	pm.planShares(ch, []string{"10.0.0.2:4242"}, true)
	if ch.prov.plan() != (provPlan{}) {
		t.Fatalf("headcount wrote a plan: %+v", ch.prov.plan())
	}
}
