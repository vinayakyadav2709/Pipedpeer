package daemonapi

import (
	"fmt"
	"maps"
	"net"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/rs/zerolog/log"

	"github.com/pipedpeer/pipedpeer/internal/nodestore"
	"github.com/pipedpeer/pipedpeer/internal/tlsid"
)

// AddPeer registers the peer internet mode put in front of host:port (a local
// forwarder) as a verified internet path of whichever node answers there.
// A peer that does not answer yet is retried by every poll.
func (s *Server) AddPeer(host string, port int) error {
	if s.store == nil {
		return fmt.Errorf("node store unavailable")
	}
	addr := net.JoinHostPort(host, strconv.Itoa(port))
	since := s.pathGeneration()
	h, err := probeHealth(host, port)
	if err != nil {
		log.Warn().Err(err).Str("at", addr).Msg("internet peer not answering yet; retrying shortly, then every poll")
		s.pathMu.Lock()
		if s.removedAt[addr] > since {
			s.pathMu.Unlock()
			return nil // removed while we probed
		}
		s.pendingMu.Lock()
		if s.pending == nil {
			s.pending = map[string]struct{}{}
		}
		s.pending[addr] = struct{}{}
		s.pendingMu.Unlock()
		s.pathMu.Unlock()
		// A fresh link's first probe often meets a forwarder still settling
		// (EOF, no answer); waiting a whole poll for it cost 10 s per join.
		go s.retrySoon(addr, since)
		return nil
	}
	if _, err := s.adoptPath(h.NodeID, nodestore.PathInternet, host, port, since); err != nil {
		return err
	}
	// Poll now rather than at the next sweep: a peer not yet marked healthy is
	// invisible to closure broadcast and to spill.
	go s.pollAllNodes()
	return nil
}

// adoptPath records host:port as a verified path of nodeID, unless RemovePeer
// dropped that address after generation since.
func (s *Server) adoptPath(nodeID string, kind nodestore.PathKind, host string, port int, since uint64) (bool, error) {
	ok, err := s.verifyPath(nodeID, kind, host, port, since)
	if err != nil {
		return false, fmt.Errorf("verify path %s:%d for %s: %w", host, port, nodeID, err)
	}
	if !ok {
		log.Info().Str("peer", nodeID).Str("at", net.JoinHostPort(host, strconv.Itoa(port))).
			Msg("path removed while it was being checked; not re-adding it")
	}
	return ok, nil
}

func (s *Server) pathGeneration() uint64 {
	s.pathMu.Lock()
	defer s.pathMu.Unlock()
	return s.pathGen
}

// verifyPath is PathOK plus the pin, skipped (false) when the address was
// removed after generation since. Under pathMu, so a removal cannot land
// between the check and the write.
func (s *Server) verifyPath(nodeID string, kind nodestore.PathKind, host string, port int, since uint64) (bool, error) {
	addr := net.JoinHostPort(host, strconv.Itoa(port))
	s.pathMu.Lock()
	defer s.pathMu.Unlock()
	if s.removedAt[addr] > since {
		return false, nil
	}
	if err := s.store.PathOK(nodeID, kind, host, port); err != nil {
		return false, err
	}
	tlsid.Expect(addr, nodeID)
	return true, nil
}

// RemovePeer forgets the internet path at host:port, for when internet mode's
// forwarder goes away. Only that path: the node keeps any other.
func (s *Server) RemovePeer(host string, port int) error {
	if s.store == nil {
		return fmt.Errorf("node store unavailable")
	}
	addr := net.JoinHostPort(host, strconv.Itoa(port))
	s.pathMu.Lock()
	defer s.pathMu.Unlock()
	s.pathGen++
	if s.removedAt == nil {
		s.removedAt = map[string]uint64{}
	}
	s.removedAt[addr] = s.pathGen
	s.pendingMu.Lock()
	delete(s.pending, addr)
	s.pendingMu.Unlock()

	nodes, err := s.store.ListAll()
	if err != nil {
		return err
	}
	for _, n := range nodes {
		paths, err := s.store.Paths(n.NodeID)
		if err != nil {
			return fmt.Errorf("paths of %s: %w", n.NodeID, err)
		}
		for _, p := range paths {
			if p.Host == host && p.Port == port {
				if err := s.store.DropPath(n.NodeID, host, port); err != nil {
					return err
				}
			}
		}
	}
	// The forwarder port goes back to the pool; the next peer behind it is
	// another node.
	tlsid.Forget(addr)
	return nil
}

// StartPeerPoller launches a background goroutine that discovers nodes on the
// LAN and polls every known node's paths.
func (s *Server) StartPeerPoller(interval time.Duration) {
	s.peersMu.Lock()
	s.peerHealths = make(map[string]*PeerHealth)
	s.stopPoller = make(chan struct{})
	s.peersMu.Unlock()

	go func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		// The known peers first, so a job submitted in the first second
		// after a restart finds them; then the full cycle with discovery,
		// which reuses those answers instead of asking each peer again.
		_, tried := s.pollKnown()
		s.pollCycle(tried)

		for {
			select {
			case <-ticker.C:
				s.pollAllNodes()
			case <-s.stopPoller:
				return
			}
		}
	}()
}

// SetSelfInfo tells the daemon how to describe itself in the node store, so
// this machine is a placement candidate for every peer that polls it and shows
// up in its own node list. host is the start-time guess; each poll publishes
// the address the kernel would route to the known peers instead.
func (s *Server) SetSelfInfo(host string, daemonPort int, caps map[string]string) {
	s.selfMu.Lock()
	s.selfIP = host
	s.selfPort = daemonPort
	s.selfCaps = caps
	s.selfMu.Unlock()
}

// pollAllNodes is one refresh cycle of cluster membership:
//
//	discover on the LAN → record self → check every peer's paths → gossip → prune.
//
// Everything the orchestrator later reads from /v1/nodes is written here.
func (s *Server) pollAllNodes() { s.pollCycle(nil) }

// pollCycle is pollAllNodes reusing tried: what a poll of the known nodes
// just answered, per node id, for every node whose paths have not changed
// since (a discovered new address is still asked).
func (s *Server) pollCycle(tried map[string]polledNode) {
	defer s.markFirstPollDone()
	if s.store == nil {
		return
	}

	// 1. LAN discovery adds candidates only. A sighting never replaces a
	//    working path and never refreshes a row (E4, E5e): the path checks
	//    below decide.
	s.hookMu.RLock()
	discover := s.discoverFn
	s.hookMu.RUnlock()
	if discover != nil {
		for _, d := range discover() {
			if d.NodeID == "" || d.NodeID == s.nodeID || d.Host == "" || d.DaemonPort == 0 {
				continue
			}
			if err := s.store.SeePath(d.NodeID, nodestore.PathLAN, d.Host, d.DaemonPort); err != nil {
				log.Warn().Err(err).Str("peer", d.NodeID).Str("host", d.Host).Msg("could not record discovered address")
			}
		}
	}

	// 2. Record self. Self is always a placement candidate, so it belongs in
	//    the same table as everyone else rather than being special-cased.
	s.upsertSelf()

	// 3. Internet forwarders whose peer had not answered yet.
	s.retryPending()

	// 4. Check every known peer concurrently.
	nodes, err := s.store.ListAll()
	if err != nil {
		log.Warn().Err(err).Msg("node store unreadable; skipping this poll")
		return
	}

	finalHealths, _ := s.checkPeers(nodes, tried)

	s.peersMu.Lock()
	prev := s.peerHealths
	s.peerHealths = finalHealths
	s.peersMu.Unlock()
	hostnames := make(map[string]string, len(nodes))
	for _, n := range nodes {
		hostnames[n.NodeID] = n.Hostname
	}
	logPeerChanges(prev, finalHealths, hostnames)

	// 5. Learn moved peers' addresses from the healthy ones.
	s.maybePullGossip(finalHealths)

	// 6. Forget nodes and paths gone long enough (rules in nodestore).
	if err := s.store.PruneStale(); err != nil {
		log.Warn().Err(err).Msg("could not prune stale nodes")
	}

	// 7. Keep the list of signing keys this cluster uses current, so nix can
	//    require a signature and still accept peer closures.
	s.refreshTrustedKeys()

	// 8. Seed active job closures to healthy peers that joined since upload.
	s.seedJoiningPeers()

	// 9. Probe new peers and pull their pool history (background).
	s.poolLearnPeers(finalHealths)
}

// polledNode is one node's poll result and the paths it was polled on.
type polledNode struct {
	ph    *PeerHealth
	row   *nodestore.Node
	paths string
}

// pathsKey names a node's current paths, to tell whether a poll result
// still stands.
func (s *Server) pathsKey(nodeID string) string {
	paths, err := s.store.Paths(nodeID)
	if err != nil {
		return "" // pollOne reads them again and logs
	}
	keys := make([]string, 0, len(paths))
	for _, p := range paths {
		keys = append(keys, string(p.Kind)+"/"+net.JoinHostPort(p.Host, strconv.Itoa(p.Port)))
	}
	slices.Sort(keys)
	return strings.Join(keys, ",")
}

// pollShared is pollOne joined with any poll of the same node already
// running (singleflight), so concurrent cycles ask a peer once; each
// caller gets its own copy of the result.
func (s *Server) pollShared(node nodestore.Node) polledNode {
	v, _, _ := s.pollFlight.Do(node.NodeID, func() (any, error) {
		paths := s.pathsKey(node.NodeID)
		ph, row := s.pollOne(node)
		return polledNode{ph: ph, row: row, paths: paths}, nil
	})
	r := v.(polledNode)
	if r.ph != nil {
		c := *r.ph
		r.ph = &c
	}
	return r
}

// checkPeers polls every node but this one concurrently, records the ones
// that answered as healthy together, and returns every peer's state by
// address and each node's poll by node id. A node in reuse whose paths are
// unchanged is not asked again.
func (s *Server) checkPeers(nodes []nodestore.Node, reuse map[string]polledNode) (map[string]*PeerHealth, map[string]polledNode) {
	var wg sync.WaitGroup
	var mu sync.Mutex
	found := make(map[string]*PeerHealth)
	byNode := make(map[string]polledNode)
	var healthy []nodestore.Node

	for _, n := range nodes {
		if n.NodeID == s.nodeID {
			continue // self is refreshed directly, not over the network
		}
		wg.Add(1)
		go func(node nodestore.Node) {
			defer wg.Done()
			r, ok := reuse[node.NodeID]
			if ok && r.ph != nil && r.paths == s.pathsKey(node.NodeID) {
				c := *r.ph
				r.ph, r.row = &c, nil // already marked healthy by the poll that made it
			} else {
				r = s.pollShared(node)
			}
			if r.ph == nil {
				return
			}
			mu.Lock()
			found[net.JoinHostPort(r.ph.Host, strconv.Itoa(r.ph.Port))] = r.ph
			byNode[node.NodeID] = r
			if r.row != nil {
				healthy = append(healthy, *r.row)
			}
			mu.Unlock()
		}(n)
	}
	wg.Wait()
	if len(healthy) > 0 {
		if err := s.store.MarkHealthy(healthy...); err != nil {
			log.Warn().Err(err).Int("peers", len(healthy)).Msg("could not record healthy peers")
		}
	}
	return found, byNode
}

// pollKnownNodes checks the peers the node store already names, without LAN
// discovery, and adds them to the live peer list; it returns how many
// answered. A daemon that has just started knows its peers from its last run,
// and asking them takes milliseconds, where a full cycle first listens for
// discovery replies for a fixed second. Every first run after a restart used
// to wait out that second before its script started
// (docs/benchmarks/run-overhead.md). It never replaces a state the full
// cycle already wrote: that cycle owns the list.
func (s *Server) pollKnownNodes() int {
	n, _ := s.pollKnown()
	return n
}

// pollKnown is pollKnownNodes plus each node's poll by node id, for the
// full cycle that may follow to reuse (review M10).
func (s *Server) pollKnown() (int, map[string]polledNode) {
	if s.store == nil {
		return 0, nil
	}
	nodes, err := s.store.ListAll()
	if err != nil {
		log.Warn().Err(err).Msg("node store unreadable; finding peers by a full poll instead")
		return 0, nil
	}
	found, byNode := s.checkPeers(nodes, nil)
	answered := 0
	hostnames := make(map[string]string, len(nodes))
	for _, n := range nodes {
		hostnames[n.NodeID] = n.Hostname
	}
	s.peersMu.Lock()
	prev := maps.Clone(s.peerHealths)
	if s.peerHealths == nil {
		s.peerHealths = make(map[string]*PeerHealth)
	}
	for addr, ph := range found {
		if ph.Status == "healthy" {
			answered++
		}
		if _, ok := s.peerHealths[addr]; !ok {
			s.peerHealths[addr] = ph
		}
	}
	next := maps.Clone(s.peerHealths)
	s.peersMu.Unlock()
	logPeerChanges(prev, next, hostnames)
	return answered, byNode
}

// retryPending polls the forwarders AddPeer could not identify yet.
func (s *Server) retryPending() {
	since := s.pathGeneration()
	s.pendingMu.Lock()
	addrs := make([]string, 0, len(s.pending))
	for a := range s.pending {
		addrs = append(addrs, a)
	}
	s.pendingMu.Unlock()
	for _, a := range addrs {
		s.tryPending(a, since)
	}
}

// retrySoonDelays are AddPeer's quick retries before the poll takes over.
var retrySoonDelays = []time.Duration{500 * time.Millisecond, time.Second, 2 * time.Second}

// retrySoon retries one pending forwarder after each of retrySoonDelays, and
// polls at once when it answers. It stops when the address is no longer
// pending (answered, or RemovePeer dropped it).
func (s *Server) retrySoon(addr string, since uint64) {
	for _, d := range retrySoonDelays {
		time.Sleep(d)
		s.pendingMu.Lock()
		_, still := s.pending[addr]
		s.pendingMu.Unlock()
		if !still {
			return
		}
		if s.tryPending(addr, since) {
			s.pollAllNodes()
			return
		}
	}
}

// tryPending probes one pending forwarder and, when it answers, records the
// path (subject to the removal check) and takes it off the pending list.
func (s *Server) tryPending(a string, since uint64) bool {
	host, portStr, err := net.SplitHostPort(a)
	if err != nil {
		return false // only ever written by JoinHostPort
	}
	port, _ := strconv.Atoi(portStr)
	h, err := probeHealth(host, port)
	if err != nil {
		return false // logged once by AddPeer; still pending
	}
	ok, err := s.adoptPath(h.NodeID, nodestore.PathInternet, host, port, since)
	if err != nil {
		log.Warn().Err(err).Str("at", a).Msg("internet peer answered but its path could not be stored")
		return false
	}
	s.pendingMu.Lock()
	delete(s.pending, a)
	s.pendingMu.Unlock()
	if ok {
		log.Info().Str("peer", h.NodeID).Str("at", a).Msg("internet peer answered")
	}
	return ok
}

func (s *Server) markFirstPollDone() { s.firstPollDone.Store(true) }

func (s *Server) isFirstPollDone() bool { return s.firstPollDone.Load() }
