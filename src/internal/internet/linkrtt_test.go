package internet

import "testing"

func TestLinkRTT(t *testing.T) {
	m := &Manager{peers: map[string]*peerLink{
		"n1": {addr: "127.0.0.1:5001", conn: liveConn(t)},
		"n2": {addr: "127.0.0.1:5002"}, // no connection yet
	}}
	for _, id := range []string{"n1", "127.0.0.1:5001"} {
		if srtt, _, ok := m.LinkRTT(id); !ok || srtt <= 0 {
			t.Fatalf("LinkRTT(%q) = %v, %v on a live connection", id, srtt, ok)
		}
	}
	for _, id := range []string{"n2", "127.0.0.1:5002", "nobody"} {
		if _, _, ok := m.LinkRTT(id); ok {
			t.Fatalf("LinkRTT(%q) reported an RTT without a connection", id)
		}
	}
}
