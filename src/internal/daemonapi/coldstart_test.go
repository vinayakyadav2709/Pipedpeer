package daemonapi

import (
	"archive/tar"
	"bytes"
	"encoding/json"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pipedpeer/pipedpeer/internal/nodestore"
)

// The first run after a daemon restart paid about 1 s before its script
// started (docs/benchmarks/run-overhead.md): the upload found the in-memory
// peer list empty and ran a whole poll cycle, whose LAN discovery listens for
// a fixed second, although the node store already named every peer. These
// cases pin the cheap path: the known peers are asked directly, and a peer is
// still asked what it holds, so one that lost its store gets the closure.

// slowDiscovery stands in for discovery.Discover's fixed listen window.
const slowDiscovery = time.Second

// coldPeer is a fake peer: /health as nodeID, /v1/store from has, and
// /v1/store/import counted (and remembered, so a second ask sees it held).
type coldPeer struct {
	host    string
	port    int
	mu      sync.Mutex
	has     map[string]bool
	imports atomic.Int32
}

func newColdPeer(t *testing.T, nodeID string, holds ...string) *coldPeer {
	t.Helper()
	p := &coldPeer{has: map[string]bool{}}
	for _, h := range holds {
		p.has[h] = true
	}
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/health":
			_ = json.NewEncoder(w).Encode(healthResponse{Status: "ok", NodeID: nodeID,
				Capabilities: map[string]string{"hostname": nodeID + "-host"}})
		case "/v1/store":
			p.mu.Lock()
			held := p.has[r.URL.Query().Get("path")]
			p.mu.Unlock()
			writeJSON(w, http.StatusOK, map[string]bool{"cached": held})
		case "/v1/store/import":
			p.imports.Add(1)
			writeJSON(w, http.StatusOK, map[string]bool{"imported": true})
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(ts.Close)
	p.host, p.port = splitAddr(t, ts.Listener.Addr().String())
	return p
}

// coldServer is a freshly started daemon: node store on disk (persisted from
// its last run), peer list in memory empty, first poll cycle not finished.
func coldServer(t *testing.T, id string) (*Server, *atomic.Int32) {
	t.Helper()
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	oldSU := systemUntrusted
	systemUntrusted = func(keys []string) ([]string, bool, error) { return nil, false, nil }
	t.Cleanup(func() { systemUntrusted = oldSU })
	s := nodeTestServer(t, id)
	t.Cleanup(s.StopWarmWorkers)
	var discovers atomic.Int32
	s.SetDiscoverFn(func() []NodeDiscovered {
		discovers.Add(1)
		time.Sleep(slowDiscovery)
		return nil
	})
	return s, &discovers
}

func knowPeer(t *testing.T, s *Server, id string, p *coldPeer) {
	t.Helper()
	if err := s.store.SeePath(id, nodestore.PathLAN, p.host, p.port); err != nil {
		t.Fatal(err)
	}
}

func cachedNar(t *testing.T, s *Server, name string) string {
	t.Helper()
	sp := filepath.Join(t.TempDir(), "nix", "store", name)
	if _, err := s.narCache.store(sp, bytes.NewReader([]byte(sp+"\n"))); err != nil {
		t.Fatal(err)
	}
	return sp
}

func waitImports(p *coldPeer, want int32) int32 {
	deadline := time.Now().Add(3 * time.Second)
	for p.imports.Load() < want && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	return p.imports.Load()
}

func TestColdStartCaseTable(t *testing.T) {
	// Cheap enough that a cold upload is within noise of a warm one, and
	// well under the discovery window it used to wait out.
	const quick = 400 * time.Millisecond

	t.Run("R1 cold after restart, known peer holds the closure", func(t *testing.T) {
		s, discovers := coldServer(t, "me")
		sp := cachedNar(t, s, "r1-env")
		peer := newColdPeer(t, "peerA", sp)
		knowPeer(t, s, "peerA", peer)

		start := time.Now()
		lines := s.broadcastClosure(sp)
		took := time.Since(start)
		if took >= quick {
			t.Errorf("cold upload broadcast took %s, want < %s (no discovery wait)", took, quick)
		}
		if n := discovers.Load(); n != 0 {
			t.Errorf("discovery ran %d times before the upload answered, want 0 (peer already known)", n)
		}
		if n := peer.imports.Load(); n != 0 {
			t.Errorf("peer holding the closure was sent it %d times, want 0", n)
		}
		if len(lines) != 0 {
			t.Errorf("want no warning lines, got %q", lines)
		}
		if got, _ := s.healthyPeers(); len(got) != 1 {
			t.Errorf("healthy peers after the cold upload = %d, want 1", len(got))
		}
	})

	t.Run("R2 cold after restart, known peer lost its store", func(t *testing.T) {
		s, discovers := coldServer(t, "me")
		sp := cachedNar(t, s, "r2-env")
		peer := newColdPeer(t, "peerA") // holds nothing: its store was wiped
		knowPeer(t, s, "peerA", peer)

		start := time.Now()
		_ = s.broadcastClosure(sp)
		took := time.Since(start)
		if n := waitImports(peer, 1); n != 1 {
			t.Errorf("peer that lost its store was sent the closure %d times, want 1", n)
		}
		if took >= quick {
			t.Errorf("cold upload broadcast took %s, want < %s", took, quick)
		}
		if n := discovers.Load(); n != 0 {
			t.Errorf("discovery ran %d times, want 0", n)
		}
	})

	t.Run("R3 cold after restart, every known peer unreachable: discovery still runs", func(t *testing.T) {
		s, discovers := coldServer(t, "me")
		sp := cachedNar(t, s, "r3-env")
		host, port := deadAddr(t)
		if err := s.store.SeePath("gone", nodestore.PathLAN, host, port); err != nil {
			t.Fatal(err)
		}
		_ = s.broadcastClosure(sp)
		if n := discovers.Load(); n != 1 {
			t.Errorf("discovery ran %d times, want 1 (no known peer answered, so look on the LAN)", n)
		}
		if !s.isFirstPollDone() {
			t.Errorf("want the full poll recorded as done")
		}
	})

	t.Run("R4 fresh install, nothing known: discovery runs once", func(t *testing.T) {
		s, discovers := coldServer(t, "me")
		sp := cachedNar(t, s, "r4-env")
		_ = s.broadcastClosure(sp)
		if n := discovers.Load(); n != 1 {
			t.Errorf("discovery ran %d times, want 1", n)
		}
	})

	t.Run("R5 warm repeat: no poll, no send", func(t *testing.T) {
		s, discovers := coldServer(t, "me")
		sp := cachedNar(t, s, "r5-env")
		peer := newColdPeer(t, "peerA", sp)
		knowPeer(t, s, "peerA", peer)
		s.pollAllNodes() // the background poller's first cycle
		discovers.Store(0)

		for run := 1; run <= 2; run++ {
			start := time.Now()
			_ = s.broadcastClosure(sp)
			if took := time.Since(start); took >= quick {
				t.Errorf("warm run %d took %s, want < %s", run, took, quick)
			}
		}
		if n := discovers.Load(); n != 0 {
			t.Errorf("discovery ran %d times on warm runs, want 0", n)
		}
		if n := peer.imports.Load(); n != 0 {
			t.Errorf("closure sent %d times on warm runs, want 0", n)
		}
	})

	t.Run("R6 changed environment after restart: the new closure is sent", func(t *testing.T) {
		s, discovers := coldServer(t, "me")
		old := cachedNar(t, s, "r6-old-env")
		sp := cachedNar(t, s, "r6-new-env")
		peer := newColdPeer(t, "peerA", old) // holds the previous environment only
		knowPeer(t, s, "peerA", peer)

		start := time.Now()
		_ = s.broadcastClosure(sp)
		took := time.Since(start)
		if n := waitImports(peer, 1); n != 1 {
			t.Errorf("new environment sent %d times, want 1", n)
		}
		if took >= quick {
			t.Errorf("took %s, want < %s", took, quick)
		}
		if n := discovers.Load(); n != 0 {
			t.Errorf("discovery ran %d times, want 0", n)
		}
	})

	t.Run("R7 changed workspace after restart: new files land, closure not resent", func(t *testing.T) {
		s, discovers := coldServer(t, "me")
		sp := cachedNar(t, s, "r7-env")
		peer := newColdPeer(t, "peerA", sp)
		knowPeer(t, s, "peerA", peer)

		for i, body := range []string{"print(1)\n", "print(2)\n"} {
			start := time.Now()
			rec := httptest.NewRecorder()
			s.handleJobUpload(rec, uploadRequest(t, sp, "task.py", body))
			took := time.Since(start)
			if rec.Code != http.StatusOK {
				t.Fatalf("upload %d: status %d: %s", i+1, rec.Code, rec.Body.String())
			}
			var resp UploadResponse
			if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
				t.Fatal(err)
			}
			s.jobsMu.Lock()
			job := s.jobs[resp.JobID]
			s.jobsMu.Unlock()
			got, err := os.ReadFile(filepath.Join(job.WorkDir, "task.py"))
			if err != nil || string(got) != body {
				t.Errorf("upload %d: workspace task.py = %q (%v), want %q", i+1, got, err, body)
			}
			if took >= quick {
				t.Errorf("upload %d took %s, want < %s", i+1, took, quick)
			}
		}
		if n := discovers.Load(); n != 0 {
			t.Errorf("discovery ran %d times, want 0", n)
		}
		if n := peer.imports.Load(); n != 0 {
			t.Errorf("closure resent %d times for a workspace change, want 0", n)
		}
	})

	t.Run("R8 poller start: known peers usable before discovery finishes", func(t *testing.T) {
		s, _ := coldServer(t, "me")
		sp := cachedNar(t, s, "r8-env")
		peer := newColdPeer(t, "peerA", sp)
		knowPeer(t, s, "peerA", peer)

		s.StartPeerPoller(time.Hour)
		t.Cleanup(func() {
			s.peersMu.Lock()
			close(s.stopPoller)
			s.peersMu.Unlock()
		})
		deadline := time.Now().Add(quick)
		for time.Now().Before(deadline) {
			if got, _ := s.healthyPeers(); len(got) == 1 {
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
		t.Errorf("no healthy peer %s after poller start, want the known peer (discovery takes %s)", quick, slowDiscovery)
	})
}

// uploadRequest is a /v1/jobs/upload body as the submitter writes it: a plain
// workspace tar with one file, then the fields; no NAR (the node caches it).
func uploadRequest(t *testing.T, storePath, name, body string) *http.Request {
	t.Helper()
	var ws bytes.Buffer
	tw := tar.NewWriter(&ws)
	if err := tw.WriteHeader(&tar.Header{Name: name, Mode: 0o644, Size: int64(len(body)), Typeflag: tar.TypeReg}); err != nil {
		t.Fatal(err)
	}
	if _, err := tw.Write([]byte(body)); err != nil {
		t.Fatal(err)
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	mp := multipart.NewWriter(&buf)
	fw, err := mp.CreateFormFile("workspace", "workspace.tar")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fw.Write(ws.Bytes()); err != nil {
		t.Fatal(err)
	}
	for k, v := range map[string]string{"store_path": storePath, "script_path": name} {
		if err := mp.WriteField(k, v); err != nil {
			t.Fatal(err)
		}
	}
	if err := mp.Close(); err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodPost, "/v1/jobs/upload", &buf)
	req.Header.Set("Content-Type", mp.FormDataContentType())
	return req
}
