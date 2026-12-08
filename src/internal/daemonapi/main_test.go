package daemonapi

import (
	"os"
	"testing"
)

// TestMain isolates the token store and turns off the RTT ping fallback.
//
// authtoken reads the operator's token from XDG_DATA_HOME, so on a machine
// where someone has actually configured one, every test that starts a server
// begins refusing its own requests with 401 — a failure about the developer's
// machine rather than the code. Tests get an empty directory and therefore no
// token; the ones that care about auth set their own.
func TestMain(m *testing.M) {
	dir, err := os.MkdirTemp("", "pipedpeer-test-xdg-*")
	if err != nil {
		panic(err)
	}
	defer os.RemoveAll(dir)
	os.Setenv("XDG_DATA_HOME", dir)
	os.Unsetenv("PIPEDPEER_TOKEN")
	// Many tests fake a peer with one catch-all handler; the background RTT
	// ping to /health would land there as a stray pool request. Tests that
	// measure pings turn it back on (withPinger).
	setLinkPinger(nil)
	os.Exit(m.Run())
}
