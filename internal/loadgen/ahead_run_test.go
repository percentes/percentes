package loadgen

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/percentes/percentes/internal/config"
	"github.com/percentes/percentes/internal/mock"
)

// streamTarget is a TLS server that answers each request with a complete
// stream. It counts its handshakes, its requests and the connections it
// has accepted and not yet closed.
type streamTarget struct {
	url                    string
	roots                  *x509.CertPool
	handshakes, hits, open atomic.Int64
}

// newStreamTarget starts a streamTarget on ln, or on a loopback port
// where ln is nil, under cert, or httptest's certificate where cert is
// nil. Each handshake waits delay before the server's first flight, and
// the nth response, 1-based, closes its connection where closes(n).
func newStreamTarget(t *testing.T, ln net.Listener, cert *tls.Certificate, delay time.Duration, closes func(n int64) bool) *streamTarget {
	t.Helper()
	s := &streamTarget{}
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := s.hits.Add(1)
		_, _ = io.Copy(io.Discard, r.Body)
		if closes != nil && closes(n) {
			w.Header().Set("Connection", "close")
		}
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, completeStream)
	}))
	if ln != nil {
		srv.Listener.Close()
		srv.Listener = ln
	}
	srv.Config.ErrorLog = log.New(io.Discard, "", 0)
	srv.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		switch state {
		case http.StateNew:
			s.open.Add(1)
		case http.StateClosed, http.StateHijacked:
			s.open.Add(-1)
		}
	}
	srv.TLS = &tls.Config{GetConfigForClient: func(*tls.ClientHelloInfo) (*tls.Config, error) {
		s.handshakes.Add(1)
		time.Sleep(delay)
		return nil, nil
	}}
	if cert != nil {
		srv.TLS.Certificates = []tls.Certificate{*cert}
	}
	srv.StartTLS()
	t.Cleanup(srv.Close)
	s.url = srv.URL
	if cert == nil {
		s.roots = x509.NewCertPool()
		s.roots.AddCert(srv.Certificate())
	}
	return s
}

// aheadLadderCfg is a ladder at endpoint of len(steps) steps at a binding
// rate of 1 request per second, each step's rate its fraction: a 1 s
// warm-up, 1 s windows and 0.5 s drains, deterministic arrivals, a 2 s
// hard timeout, and ahead connections opened ahead.
func aheadLadderCfg(endpoint string, ahead int, steps ...float64) *config.Config {
	cfg := &config.Config{Profile: config.ProfileRelease, Target: config.Target{EndpointURL: endpoint}}
	cfg.Load.ArrivalProcess = "deterministic"
	cfg.Load.Connections = 2
	cfg.Load.ConnectionsAhead = ahead
	cfg.Load.MaxTokens = 8
	cfg.Client.HTTPTimeoutS = 2
	cfg.Release = &config.Release{
		Ladder:     config.Ladder{StepFractions: steps, WarmupS: 1, StepS: 1, DrainS: 0.5},
		Shape:      config.Shape{DeadlineS: 2},
		BindingRPS: 1,
	}
	return cfg
}

func passGates(*config.Config, []Request, []cpuSample, float64, float64, int64, int64) GateReport {
	return GateReport{Pass: true}
}

// connOrigins counts requests by the origin of the connection each was
// sent on.
func connOrigins(requests []Request) (dialled, reused, ahead int) {
	for i := range requests {
		switch r := &requests[i]; {
		case r.ConnAhead:
			ahead++
		case r.ConnReused:
			reused++
		case r.ConnAcquiredNs != 0:
			dialled++
		}
	}
	return dialled, reused, ahead
}

// A ladder against a server whose handshake takes 300 ms, every other
// response closing its connection. The fill does not hold the epoch back:
// the first request, due at the epoch, dials for itself and waits out the
// handshake. Every later request is sent on a connection opened ahead
// that it took after its dispatch, or on a reused one, and none waits for
// a handshake. The server sees the pool's set-ups and that one dial. The
// result carries the record of a pool that has closed: no slot runs at
// the run's own gate evaluation, which follows the record, or after the
// run.
func TestRunTakesConnectionsOpenedAhead(t *testing.T) {
	const delay = 300 * time.Millisecond
	s := newStreamTarget(t, nil, nil, delay, func(n int64) bool { return n%2 == 1 })
	var atGate atomic.Int64
	gates := func(*config.Config, []Request, []cpuSample, float64, float64, int64, int64) GateReport {
		atGate.Store(int64(slotGoroutines()))
		return GateReport{Pass: true}
	}
	res, err := run(context.Background(), aheadLadderCfg(s.url+"/v1/chat/completions", 4, 1, 8), &Hooks{RootCAs: s.roots}, gates)
	if err != nil {
		t.Fatal(err)
	}
	if n, after := atGate.Load(), slotGoroutines(); n != 0 || after != 0 {
		t.Errorf("%d slot goroutines at the run's gate evaluation and %d after the run", n, after)
	}
	if len(res.Requests) != 10 || s.hits.Load() != 10 {
		t.Fatalf("%d requests scheduled and %d served, want 10", len(res.Requests), s.hits.Load())
	}
	for i := range res.Requests {
		r := &res.Requests[i]
		wait := time.Duration(r.ConnAcquiredNs - r.DispatchNs)
		if r.Outcome != OutcomeCompleted {
			t.Fatalf("request %d: %v/%q %q", i, r.Outcome, r.ErrClass, r.ErrText)
		}
		if i == 0 {
			if r.ConnAhead || r.ConnReused || wait < delay {
				t.Errorf("request 0: ahead %v, reused %v, connection %v after dispatch; want its own dial of at least %v", r.ConnAhead, r.ConnReused, wait, delay)
			}
			continue
		}
		if r.ConnAhead == r.ConnReused {
			t.Errorf("request %d: ahead %v and reused %v, want one of them", i, r.ConnAhead, r.ConnReused)
		}
		if wait < 0 || wait >= delay/2 {
			t.Errorf("request %d: connection %v after dispatch, want under half the %v handshake", i, wait, delay)
		}
		if setUp := time.Duration(r.ConnSetupEndNs - r.ConnSetupStartNs); r.ConnAhead && (setUp < delay || r.ConnSetupEndNs > r.ConnAcquiredNs) {
			t.Errorf("request %d: set-up of %v ending at %d ns, connection at %d ns", i, setUp, r.ConnSetupEndNs, r.ConnAcquiredNs)
		}
	}
	_, reused, ahead := connOrigins(res.Requests)
	rec := res.ConnectionsAhead
	if rec == nil {
		t.Fatal("no record of connections opened ahead")
	}
	if ahead == 0 || reused == 0 || rec.Taken < ahead {
		t.Errorf("%d requests on connections opened ahead and %d on reused ones, %d taken", ahead, reused, rec.Taken)
	}
	if rec.Started != 4+rec.Taken || rec.Failed != 0 || rec.ServerClosed != 0 || rec.Aged != 0 || rec.Stopped || len(rec.Failures) != 0 {
		t.Errorf("record %+v, want four set-ups and one more for each taken, none failed, closed or aged", rec)
	}
	if got, want := s.handshakes.Load(), int64(rec.Started+1); got != want {
		t.Errorf("the server saw %d handshakes, want the %d set-ups and the first request's dial", got, rec.Started)
	}
}

// With no load.connections_ahead a ladder opens no connection but its
// requests' own, and a run with no ladder opens none whatever the
// setting: the result has no record and no request an origin field.
func TestRunWithoutConnectionsAheadOpensNone(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		cfg  func(base string) *config.Config
		want int
	}{
		{"ladder, none declared", func(base string) *config.Config { return aheadLadderCfg(base+"/v1/chat/completions", 0, 1, 8) }, 10},
		{"no ladder, four declared", func(base string) *config.Config {
			cfg := pilotRunCfg(base, 0.5)
			cfg.Load.ConnectionsAhead = 4
			return cfg
		}, 5},
	} {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			s := newStreamTarget(t, nil, nil, 0, func(n int64) bool { return n%2 == 1 })
			res, err := run(context.Background(), tc.cfg(s.url), &Hooks{RootCAs: s.roots}, passGates)
			if err != nil {
				t.Fatal(err)
			}
			dialled, reused, ahead := connOrigins(res.Requests)
			if len(res.Requests) != tc.want || dialled+reused != tc.want || ahead != 0 || res.ConnectionsAhead != nil {
				t.Fatalf("%d requests: %d dialled, %d reused, %d ahead, record %+v", len(res.Requests), dialled, reused, ahead, res.ConnectionsAhead)
			}
			if got := s.handshakes.Load(); got != int64(dialled) {
				t.Errorf("the server saw %d handshakes for %d dialled requests", got, dialled)
			}
			b, err := json.Marshal(res)
			if err != nil {
				t.Fatal(err)
			}
			for _, key := range []string{"connections_ahead", "conn_ahead", "conn_setup_start_ns", "conn_setup_end_ns"} {
				if strings.Contains(string(b), key) {
					t.Errorf("the result carries %q", key)
				}
			}
		})
	}
}

// A run stopped while the pool holds connections returns with every slot
// ended and every connection closed at the server, and its result still
// carries the record.
func TestRunStoppedWithConnectionsHeld(t *testing.T) {
	s := newStreamTarget(t, nil, nil, 0, func(int64) bool { return true })
	cause := errors.New("stopped by the test")
	ctx, cancel := context.WithCancelCause(context.Background())
	defer cancel(nil)
	held := make(chan int64, 1)
	res, err := run(ctx, aheadLadderCfg(s.url+"/v1/chat/completions", 4, 1, 8), &Hooks{RootCAs: s.roots, OnEpoch: func(time.Time) {
		time.AfterFunc(1500*time.Millisecond, func() {
			held <- s.open.Load()
			cancel(cause)
		})
	}}, passGates)
	if !errors.Is(err, context.Canceled) || res == nil || res.Interrupted == nil || res.Interrupted.Unsent != 8 {
		t.Fatalf("err %v, result %+v", err, res)
	}
	if n := slotGoroutines(); n != 0 {
		t.Errorf("%d slot goroutines after the run", n)
	}
	if n := <-held; n != 4 {
		t.Errorf("the server held %d open connections at the stop, want the pool's 4", n)
	}
	waitFor(t, "close of every connection at the server", func() bool { return s.open.Load() == 0 })
	rec := res.ConnectionsAhead
	if rec == nil || rec.Started < 4 || rec.Failed != 0 || rec.Stopped {
		t.Errorf("record %+v, want at least four set-ups, none failed", rec)
	}
	if _, _, ahead := connOrigins(res.Requests); s.hits.Load() != 2 || rec != nil && rec.Taken < ahead {
		t.Errorf("%d requests served, want 2; %d on connections opened ahead, record %+v", s.hits.Load(), ahead, rec)
	}
}

// A run refused at its epoch leaves no slot behind and sends no request.
func TestRunLateEpochClosesThePool(t *testing.T) {
	s := newStreamTarget(t, nil, nil, 0, nil)
	res, err := run(context.Background(), aheadLadderCfg(s.url+"/v1/chat/completions", 4, 1), &Hooks{RootCAs: s.roots, LatestEpoch: time.Now().Add(-time.Second)}, passGates)
	if !errors.Is(err, ErrLateEpoch) || res != nil {
		t.Fatalf("err %v, result %+v", err, res)
	}
	if n := slotGoroutines(); n != 0 {
		t.Errorf("%d slot goroutines after the run", n)
	}
	waitFor(t, "close of every connection at the server", func() bool { return s.open.Load() == 0 })
	if n := s.hits.Load(); n != 0 {
		t.Errorf("the server saw %d requests", n)
	}
}

// The pool dials the run's address family with its requests. A host name
// served on 127.0.0.1 and on ::1 gets every connection of a family 4 run
// on 127.0.0.1 and of a family 6 run on ::1.
func TestRunConnectionsAheadWithIPFamily(t *testing.T) {
	needBoth(t)
	cert, roots, err := mock.SelfSignedCert("localhost")
	if err != nil {
		t.Fatal(err)
	}
	l4, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := l4.Addr().(*net.TCPAddr).Port
	l6, err := net.Listen("tcp6", fmt.Sprintf("[::1]:%d", port))
	if err != nil {
		l4.Close()
		t.Skipf("no ::1 listener on port %d: %v", port, err)
	}
	closes := func(int64) bool { return true }
	s4, s6 := newStreamTarget(t, l4, &cert, 0, closes), newStreamTarget(t, l6, &cert, 0, closes)
	for _, c := range []struct {
		family      int
		host        string
		same, other *streamTarget
	}{{4, "127.0.0.1", s4, s6}, {6, "::1", s6, s4}} {
		before, beforeOther := c.same.handshakes.Load(), c.other.handshakes.Load()
		cfg := aheadLadderCfg(fmt.Sprintf("https://localhost:%d/v1/chat/completions", port), 4, 2)
		cfg.Target.IPFamily = c.family
		res, err := run(context.Background(), cfg, &Hooks{RootCAs: roots}, passGates)
		if err != nil {
			t.Fatalf("ip_family %d: %v", c.family, err)
		}
		for i := range res.Requests {
			r := &res.Requests[i]
			if host, _, _ := net.SplitHostPort(r.PeerAddr); r.Outcome != OutcomeCompleted || host != c.host {
				t.Errorf("ip_family %d: request %d: %v/%q on %q, want completed on %s", c.family, i, r.Outcome, r.ErrClass, r.PeerAddr, c.host)
			}
		}
		dialled, _, ahead := connOrigins(res.Requests)
		rec := res.ConnectionsAhead
		if rec == nil || rec.Failed != 0 || ahead == 0 || rec.Taken < ahead {
			t.Fatalf("ip_family %d: record %+v, %d requests on connections opened ahead", c.family, rec, ahead)
		}
		if got, want := c.same.handshakes.Load()-before, int64(rec.Started+dialled); got != want {
			t.Errorf("ip_family %d: %d handshakes on %s, want the %d set-ups and %d dials", c.family, got, c.host, rec.Started, dialled)
		}
		if got := c.other.handshakes.Load() - beforeOther; got != 0 {
			t.Errorf("ip_family %d: %d handshakes on the other family", c.family, got)
		}
	}
}

// Against an address of the other family every set-up fails as every
// request's dial does: nothing reaches the server, and the record holds
// the failures with their times from the epoch.
func TestRunConnectionsAheadRefusedFamily(t *testing.T) {
	s := newStreamTarget(t, nil, nil, 0, nil)
	cfg := aheadLadderCfg(s.url+"/v1/chat/completions", 4, 2)
	cfg.Target.IPFamily = 6
	begin := time.Now()
	res, err := run(context.Background(), cfg, &Hooks{RootCAs: s.roots}, passGates)
	if err != nil {
		t.Fatal(err)
	}
	took := time.Since(begin)
	for i := range res.Requests {
		if r := &res.Requests[i]; r.Outcome != OutcomeErrored || r.ErrClass != ErrConnect || r.ConnAhead {
			t.Errorf("request %d: %v/%q, ahead %v", i, r.Outcome, r.ErrClass, r.ConnAhead)
		}
	}
	rec := res.ConnectionsAhead
	if rec == nil || rec.Started < 8 || rec.Failed != rec.Started || rec.Taken != 0 || rec.Stopped || len(rec.Failures) != min(rec.Failed, aheadFailureLimit) {
		t.Fatalf("record %+v, want every set-up failed, each of four slots more than once", rec)
	}
	for i, f := range rec.Failures {
		if !strings.Contains(f.ErrText, "no suitable address") || f.AtNs < -int64(time.Second) || f.AtNs > took.Nanoseconds() {
			t.Errorf("failure %d: %+v in a run of %v", i, f, took)
		}
	}
	if s.handshakes.Load() != 0 || s.hits.Load() != 0 {
		t.Errorf("the server saw %d handshakes and %d requests", s.handshakes.Load(), s.hits.Load())
	}
}

// A ladder run's pool holds load.connections_ahead connections to the
// endpoint's address, replaces each at 30 s and bounds a set-up by the
// client timeout.
func TestRunAheadPoolSettings(t *testing.T) {
	s := newStreamTarget(t, nil, nil, 0, nil)
	cfg := aheadLadderCfg(s.url+"/v1/chat/completions", 4, 1)
	p, err := runAheadPool(cfg, BuildLadder(cfg), s.roots)
	if err != nil {
		t.Fatal(err)
	}
	defer p.close()
	waitHeld(t, p, 4)
	if want := strings.TrimPrefix(s.url, "https://"); p.addr != want || p.maxAge != 30*time.Second || p.timeout != 2*time.Second || slotGoroutines() != 4 {
		t.Errorf("pool to %s with a maximum age of %v, a set-up timeout of %v and %d slots; want %s, 30s, 2s and 4", p.addr, p.maxAge, p.timeout, slotGoroutines(), want)
	}
	if c := p.counts(); c.started != 4 || c.failed != 0 {
		t.Errorf("counts %+v, want four set-ups and none failed", c)
	}
}

// A pool's record carries its counts and each failure's time from the
// epoch, negative before it; a nil pool has none.
func TestAheadPoolRecord(t *testing.T) {
	if rec := (*aheadPool)(nil).record(time.Now()); rec != nil {
		t.Fatalf("a nil pool's record is %+v", rec)
	}
	epoch := time.Now()
	p := &aheadPool{tally: aheadCounts{started: 9, failed: 2, serverClosed: 3, aged: 1, taken: 4, unanswered: 5, failures: []aheadFailure{
		{at: epoch.Add(-20 * time.Millisecond), text: "before"},
		{at: epoch.Add(3 * time.Second), text: "after"},
	}}}
	want := AheadRecord{Started: 9, Failed: 2, ServerClosed: 3, Aged: 1, Taken: 4, Unanswered: 5, Failures: []AheadFailure{{AtNs: -20e6, ErrText: "before"}, {AtNs: 3e9, ErrText: "after"}}}
	if got := p.record(epoch); !reflect.DeepEqual(*got, want) {
		t.Errorf("record %+v, want %+v", *got, want)
	}
	p.off.Store(true)
	p.tally.failures = nil
	want.Stopped, want.Failures = true, nil
	if got := p.record(epoch); !reflect.DeepEqual(*got, want) {
		t.Errorf("record of a stopped pool %+v, want %+v", *got, want)
	}
}

// dialAddr is the address the transport hands DialTLSContext for a
// request to rawURL.
func dialAddr(t *testing.T, rawURL string) string {
	t.Helper()
	var got string
	tr := NewTransport(1, nil, 0)
	tr.DialTLSContext = func(_ context.Context, _, addr string) (net.Conn, error) {
		got = addr
		return nil, errSetUp
	}
	req, err := http.NewRequest(http.MethodGet, rawURL, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tr.RoundTrip(req); !errors.Is(err, errSetUp) {
		t.Fatalf("%s: %v", rawURL, err)
	}
	return got
}

// The pool's address is the one the transport dials, however the URL
// spells its host and port.
func TestAheadAddrIsTheDialAddress(t *testing.T) {
	for rawURL, want := range map[string]string{
		"https://example.test/v1/x":           "example.test:443",
		"https://example.test:/v1/x":          "example.test:443",
		"https://example.test:8443/v1/x":      "example.test:8443",
		"https://EXAMPLE.test/v1/x":           "EXAMPLE.test:443",
		"HTTPS://example.test/v1/x":           "example.test:443",
		"https://user:pass@example.test/v1/x": "example.test:443",
		"https://example.test./v1/x?key=k":    "example.test.:443",
		"https://127.0.0.1:9/v1/x":            "127.0.0.1:9",
		"https://[::1]/v1/x":                  "[::1]:443",
		"https://[::1]:9/v1/x":                "[::1]:9",
	} {
		got, err := aheadAddr(rawURL)
		if dialled := dialAddr(t, rawURL); err != nil || got != want || got != dialled {
			t.Errorf("aheadAddr(%q) = %q, %v; want %q, and the transport dials %q", rawURL, got, err, want, dialled)
		}
	}
}

// A URL whose dial address the pool cannot name is refused, in a text
// that carries none of the URL.
func TestAheadAddrRefusals(t *testing.T) {
	for _, rawURL := range []string{
		"http://example.test/v1/x",
		"https://ex\u00e4mple.test/v1/x",
		"https:///v1/x",
		"example.test:443",
		"https://example.test:port/v1/x?key=secret",
		"",
	} {
		addr, err := aheadAddr(rawURL)
		if err == nil || addr != "" {
			t.Errorf("aheadAddr(%q) = %q, %v; want a refusal", rawURL, addr, err)
			continue
		}
		if text := err.Error(); strings.Contains(text, "example") || strings.Contains(text, "secret") {
			t.Errorf("aheadAddr(%q): the error carries the URL: %s", rawURL, text)
		}
	}
}

// A ladder that declares connections opened ahead to an endpoint the
// pool cannot name is refused before any request.
func TestRunRefusesConnectionsAheadOverHTTP(t *testing.T) {
	t.Parallel()
	var hits atomic.Int64
	srv := countingServer(t, &hits)
	res, err := run(context.Background(), aheadLadderCfg(srv.URL+"/v1/chat/completions", 4, 1), nil, passGates)
	if res != nil || err == nil || err.Error() != "loadgen: load.connections_ahead: the endpoint is not an https URL with an ASCII host" {
		t.Fatalf("result %+v, err %v", res, err)
	}
	if n := hits.Load(); n != 0 {
		t.Errorf("the server saw %d requests", n)
	}
}
