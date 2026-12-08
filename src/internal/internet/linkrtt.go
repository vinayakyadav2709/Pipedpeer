package internet

import "time"

// LinkRTT is the QUIC connection's own round-trip estimate for a peer, named
// by node id or by its local forwarder address: RFC 9002 smoothed RTT and
// mean deviation, updated on every acknowledgement, so it follows the path
// within a few packets and never outlives the connection. ok=false when the
// peer has no live connection or no RTT sample yet.
func (m *Manager) LinkRTT(nodeOrAddr string) (srtt, dev time.Duration, ok bool) {
	m.mu.Lock()
	link := m.peers[nodeOrAddr]
	if link == nil {
		for _, l := range m.peers {
			if l.addr == nodeOrAddr {
				link = l
				break
			}
		}
	}
	var st struct{ srtt, dev time.Duration }
	if link != nil && link.conn != nil {
		cs := link.conn.ConnectionStats()
		st.srtt, st.dev = cs.SmoothedRTT, cs.MeanDeviation
	}
	m.mu.Unlock()
	if st.srtt <= 0 {
		return 0, 0, false
	}
	return st.srtt, st.dev, true
}
