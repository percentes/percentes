package loadgen

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// A maximum age no test reaches, and a set-up timeout none does.
const (
	aheadTestAge     = time.Minute
	aheadTestTimeout = 30 * time.Second
)

// slowHandshakeServer is a TLS server whose every handshake waits delay
// before the server's first flight. It counts handshakes and requests.
func slowHandshakeServer(t *testing.T, delay time.Duration) (srv *httptest.Server, roots *x509.CertPool, handshakes, requests *atomic.Int64) {
	t.Helper()
	handshakes, requests = new(atomic.Int64), new(atomic.Int64)
	srv = httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		_, _ = io.Copy(io.Discard, r.Body)
		_, _ = io.WriteString(w, "ok")
	}))
	srv.Config.ErrorLog = log.New(io.Discard, "", 0)
	srv.TLS = &tls.Config{GetConfigForClient: func(*tls.ClientHelloInfo) (*tls.Config, error) {
		handshakes.Add(1)
		time.Sleep(delay)
		return nil, nil
	}}
	srv.StartTLS()
	t.Cleanup(srv.Close)
	roots = x509.NewCertPool()
	roots.AddCert(srv.Certificate())
	return srv, roots, handshakes, requests
}

// waitFor polls cond for up to 10 s.
func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	for end := time.Now().Add(10 * time.Second); !cond(); time.Sleep(2 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatalf("no %s after 10 s", what)
		}
	}
}

func waitHeld(t *testing.T, p *aheadPool, n int) {
	t.Helper()
	for end := time.Now().Add(10 * time.Second); p.holding() != n; time.Sleep(2 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatalf("the pool holds %d connections after 10 s, want %d; counts %+v", p.holding(), n, p.counts())
		}
	}
}

// waitWatched waits until p holds n connections, each with its slot's
// read in progress.
func waitWatched(t *testing.T, p *aheadPool, n int) {
	t.Helper()
	waitFor(t, "read on each held connection", func() bool {
		p.mu.Lock()
		defer p.mu.Unlock()
		for _, w := range p.held {
			if !w.watched {
				return false
			}
		}
		return len(p.held) == n
	})
}

// posted is one POST as its transport's trace saw it: the time from the
// call to the connection's acquisition, the connection and its write
// observation, and the number of connections the request was given.
type posted struct {
	acquire time.Duration
	write   *WriteObservation
	conn    *observedConn
	reused  bool
	conns   int
}

// roundTrip sends one POST with no GetBody through tr, as execute does.
func roundTrip(tr *http.Transport, url string) (p posted, err error) {
	body := []byte(`{"x":1}`)
	start := time.Now()
	trace := &httptrace.ClientTrace{GotConn: func(info httptrace.GotConnInfo) {
		p.acquire, p.reused = time.Since(start), info.Reused
		p.conn, _ = info.Conn.(*observedConn)
		p.write = WatchWrite(info.Conn, len(body), func() int64 { return time.Since(start).Nanoseconds() })
		p.conns++
	}}
	req, err := http.NewRequest(http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return p, err
	}
	req.GetBody = nil
	resp, err := tr.RoundTrip(req.WithContext(httptrace.WithClientTrace(req.Context(), trace)))
	if err != nil {
		return p, err
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return p, errors.New(resp.Status)
	}
	return p, nil
}

func post(t *testing.T, tr *http.Transport, url string) posted {
	t.Helper()
	p, err := roundTrip(tr, url)
	if err != nil {
		t.Fatalf("request: %v", err)
	}
	return p
}

// pairs is a set-up that hands a pool the client end of a loopback TCP
// connection and keeps the server's end.
type pairs struct {
	ln      net.Listener
	mu      sync.Mutex
	servers []net.Conn
}

func newPairs(t *testing.T) *pairs {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	s := &pairs{ln: ln}
	t.Cleanup(func() {
		ln.Close()
		s.mu.Lock()
		defer s.mu.Unlock()
		for _, srv := range s.servers {
			srv.Close()
		}
	})
	return s
}

func (s *pairs) dial() (net.Conn, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	c, err := net.Dial("tcp", s.ln.Addr().String())
	if err != nil {
		return nil, err
	}
	srv, err := s.ln.Accept()
	if err != nil {
		c.Close()
		return nil, err
	}
	s.servers = append(s.servers, srv)
	return c, nil
}

func (s *pairs) server(i int) net.Conn {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.servers[i]
}

// slotGoroutines is the number of goroutines running a pool's slot.
func slotGoroutines() int {
	buf := make([]byte, 1<<22)
	return strings.Count(string(buf[:runtime.Stack(buf, true)]), "(*aheadPool).slot(")
}

var errSetUp = errors.New("set-up refused by the test")

// A request finding no idle connection takes one whose handshake ended
// before it, so the slow handshake is not on its path. The pool writes no
// request of its own, the request's write is observed, and its connection
// carries the set-up's times.
func TestAheadPoolTakesHandshakeOffRequestPath(t *testing.T) {
	const delay = 300 * time.Millisecond
	srv, roots, handshakes, requests := slowHandshakeServer(t, delay)
	plain := NewTransport(4, roots, 0)
	p := post(t, plain, srv.URL)
	if p.acquire < delay {
		t.Fatalf("without a pool the connection came %v after the call, under the %v handshake", p.acquire, delay)
	}
	if p.conn == nil || !p.conn.setupStart.IsZero() || !p.conn.setupEnd.IsZero() {
		t.Errorf("a connection dialled for its request carries set-up times: %+v", p.conn)
	}
	plain.CloseIdleConnections()
	handshakes.Store(0)
	requests.Store(0)

	pool := newAheadPool(srv.Listener.Addr().String(), 4, aheadTestAge, aheadTestTimeout, tlsClientConfig(roots), 0)
	defer pool.close()
	tr := newTransport(4, roots, 0, pool)
	defer tr.CloseIdleConnections()
	waitHeld(t, pool, 4)
	if n := requests.Load(); n != 0 {
		t.Errorf("server saw %d HTTP requests from the pool's set-ups, want 0", n)
	}

	called := time.Now()
	p = post(t, tr, srv.URL)
	if p.acquire >= delay/2 {
		t.Errorf("connection acquired %v after the call, want under %v: the handshake was on the request's path", p.acquire, delay/2)
	}
	if p.reused || p.conns != 1 {
		t.Errorf("reused %v over %d connections, want a connection new to the transport and one of it", p.reused, p.conns)
	}
	if p.write.Nanoseconds() == 0 {
		t.Errorf("no write time on a connection opened ahead: the write observation did not see the request")
	}
	if c := p.conn; c == nil || c.setupStart.IsZero() || c.setupEnd.Before(c.setupStart) || c.setupEnd.Sub(c.setupStart) < delay || c.setupEnd.After(called) {
		t.Errorf("set-up times on the taken connection: %+v, want a set-up of at least %v ended before the call at %v", c, delay, called)
	}
	if n := requests.Load(); n != 1 {
		t.Errorf("server saw %d HTTP requests, want 1", n)
	}
	waitHeld(t, pool, 4)
	if n := handshakes.Load(); n != 5 {
		t.Errorf("server saw %d handshakes, want 5 (four slots filled, one refilled)", n)
	}
	if c := pool.counts(); c.started != 5 || c.taken != 1 || c.failed+c.serverClosed+c.aged+c.unanswered != 0 || c.stopped {
		t.Errorf("counts %+v, want 5 started and 1 taken", c)
	}
}

// A set-up that fails leaves a nil connection and an error, the pool
// keeps the failure's time and text, and nothing panics.
func TestAheadPoolFailedSetUp(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	ln.Close()
	started := time.Now()
	pool := newAheadPool(addr, 4, aheadTestAge, aheadTestTimeout, nil, 0)
	waitFor(t, "failed set-up in each of four slots", func() bool { return pool.counts().failed >= 4 })
	c := pool.counts()
	if c.started < c.failed || len(c.failures) != c.failed || c.stopped {
		t.Errorf("counts %+v, want every failure started and kept", c)
	}
	for _, f := range c.failures {
		if !strings.Contains(f.text, "connection refused") || strings.Contains(f.text, "->") || f.at.Before(started) {
			t.Errorf("failure %+v, want a refused connection with no source address, after %v", f, started)
		}
	}
	if n := pool.holding(); n != 0 {
		t.Errorf("the pool holds %d connections with nothing listening", n)
	}
	if got := pool.take(addr); got != nil {
		t.Errorf("take returned %v from a pool that holds nothing", got)
	}
	pool.close()

	if conn, err := dialTLS(context.Background(), new(net.Dialer), nil, "tcp", addr, nil); err == nil || conn != nil {
		t.Errorf("dialTLS with nothing listening returned (%v, %v), want a nil connection and an error", conn, err)
	}
	srv, _, _, _ := slowHandshakeServer(t, 0)
	if conn, err := dialTLS(context.Background(), new(net.Dialer), nil, "tcp", srv.Listener.Addr().String(), nil); err == nil || conn != nil {
		t.Errorf("dialTLS to a certificate it does not trust returned (%v, %v), want a nil connection and an error", conn, err)
	}
}

// Closing the pool during its set-ups cancels them, counts none as
// failed and leaves no goroutine.
func TestAheadPoolCloseDuringSetUp(t *testing.T) {
	const delay = time.Second
	srv, roots, handshakes, _ := slowHandshakeServer(t, delay)
	pool := newAheadPool(srv.Listener.Addr().String(), 4, aheadTestAge, aheadTestTimeout, tlsClientConfig(roots), 0)
	waitFor(t, "handshake in progress in each of four slots", func() bool { return handshakes.Load() >= 4 })
	start := time.Now()
	pool.close()
	if d := time.Since(start); d >= delay/2 {
		t.Errorf("close took %v with four %v handshakes in progress, want it not to wait for them", d, delay)
	}
	if c := pool.counts(); c.started != 4 || c.failed != 0 || len(c.failures) != 0 {
		t.Errorf("counts %+v, want 4 started and none failed", c)
	}
	if n := slotGoroutines(); n != 0 {
		t.Errorf("%d slot goroutines after close", n)
	}
}

// A connection the server closes after a request took it fails that
// request: it is given no second connection and is not sent again.
func TestAheadPoolServerCloseAfterTake(t *testing.T) {
	srv, roots, _, requests := slowHandshakeServer(t, 0)
	pool := newAheadPool(srv.Listener.Addr().String(), 1, aheadTestAge, aheadTestTimeout, tlsClientConfig(roots), 0)
	defer pool.close()
	tr := newTransport(4, roots, 0, pool)
	defer tr.CloseIdleConnections()
	waitHeld(t, pool, 1)
	dial := tr.DialTLSContext
	tr.DialTLSContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
		c, err := dial(ctx, network, addr)
		srv.CloseClientConnections()
		return c, err
	}
	p, err := roundTrip(tr, srv.URL)
	if err == nil {
		t.Errorf("the request succeeded though the server closed its connection before the write: it was sent again")
	}
	if p.conns != 1 || p.reused {
		t.Errorf("the request was given %d connections (reused %v), want 1 new to the transport", p.conns, p.reused)
	}
	if p.conn == nil || p.conn.setupStart.IsZero() || p.conn.setupEnd.IsZero() {
		t.Errorf("the failed request's connection carries no set-up times: %+v", p.conn)
	}
	if n := requests.Load(); n > 1 {
		t.Errorf("server saw %d HTTP requests, want at most 1", n)
	}
	if c := pool.counts(); c.taken != 1 {
		t.Errorf("counts %+v, want 1 taken", c)
	}
}

// Held connections the server closes are dropped once the slot's read
// returns the close, and replaced; a later request takes a replacement.
func TestAheadPoolDropsConnectionServerClosed(t *testing.T) {
	srv, roots, _, requests := slowHandshakeServer(t, 0)
	addr := srv.Listener.Addr().String()
	pool := newAheadPool(addr, 4, aheadTestAge, aheadTestTimeout, tlsClientConfig(roots), 0)
	defer pool.close()
	tr := newTransport(4, roots, 0, pool)
	defer tr.CloseIdleConnections()
	waitHeld(t, pool, 4)
	closed := map[string]bool{}
	pool.mu.Lock()
	for _, w := range pool.held {
		closed[w.LocalAddr().String()] = true
	}
	pool.mu.Unlock()
	srv.CloseClientConnections()
	waitFor(t, "drop of the four connections the server closed", func() bool { return pool.counts().serverClosed >= 4 })
	time.Sleep(100 * time.Millisecond)
	waitHeld(t, pool, 4)

	p := post(t, tr, srv.URL)
	if p.conn == nil || p.conn.setupStart.IsZero() || closed[p.conn.LocalAddr().String()] {
		t.Errorf("the request's connection %+v is not a replacement opened ahead", p.conn)
	}
	if n := requests.Load(); n != 1 {
		t.Errorf("server saw %d HTTP requests, want 1", n)
	}
	if c := pool.counts(); c.taken != 1 {
		t.Errorf("counts %+v, want 1 taken", c)
	}
}

// With nothing held, a request dials its own connection; take answers
// for the pool's address alone, and a nil pool's methods do nothing. The
// pool keeps the first 32 failures, each text as redact.ErrorText prints
// it.
func TestAheadPoolEmptyFallsToDial(t *testing.T) {
	srv, roots, handshakes, requests := slowHandshakeServer(t, 0)
	addr := srv.Listener.Addr().String()
	pool := startAheadPool(addr, 40, aheadTestAge, aheadTestTimeout, func(context.Context) (net.Conn, error) { return nil, errSetUp })
	defer pool.close()
	tr := newTransport(4, roots, 0, pool)
	defer tr.CloseIdleConnections()
	waitFor(t, "failed set-up in each of 40 slots", func() bool { return pool.counts().failed >= 40 })

	p := post(t, tr, srv.URL)
	if p.reused || p.conn == nil || !p.conn.setupStart.IsZero() || !p.conn.setupEnd.IsZero() {
		t.Errorf("reused %v, connection %+v: want one the request dialled, with no set-up times", p.reused, p.conn)
	}
	if h, r := handshakes.Load(), requests.Load(); h != 1 || r != 1 {
		t.Errorf("server saw %d handshakes and %d requests, want 1 and 1", h, r)
	}
	c := pool.counts()
	if c.taken != 0 || len(c.failures) != aheadFailureLimit {
		t.Errorf("%d taken and %d failures kept of %d, want 0 and %d", c.taken, len(c.failures), c.failed, aheadFailureLimit)
	}
	for _, f := range c.failures {
		if f.text != "*errors.errorString, text withheld" || f.at.IsZero() {
			t.Errorf("failure %+v, want the error's type alone and a time", f)
		}
	}

	held := newPairs(t)
	other := startAheadPool("a.test:443", 1, aheadTestAge, aheadTestTimeout, func(context.Context) (net.Conn, error) { return held.dial() })
	defer other.close()
	waitHeld(t, other, 1)
	if got := other.take("b.test:443"); got != nil {
		t.Errorf("take for another address returned %v", got)
	}
	var none *aheadPool
	if got := none.take(addr); got != nil {
		t.Errorf("a nil pool's take returned %v", got)
	}
	if n, c := none.holding(), none.counts(); n != 0 || c.started != 0 || c.stopped {
		t.Errorf("a nil pool holds %d with counts %+v", n, c)
	}
	none.close()
}

// A slot waits 100 ms after a failed set-up, twice as long after each
// further one up to 5 s, and 100 ms again after one that succeeds.
func TestAheadPoolBackoff(t *testing.T) {
	var d time.Duration
	var waits []time.Duration
	for d = aheadBackoffMin; len(waits) < 8; d = nextBackoff(d) {
		waits = append(waits, d)
	}
	want := []time.Duration{100 * time.Millisecond, 200 * time.Millisecond, 400 * time.Millisecond, 800 * time.Millisecond, 1600 * time.Millisecond, 3200 * time.Millisecond, 5 * time.Second, 5 * time.Second}
	for i := range want {
		if waits[i] != want[i] {
			t.Fatalf("waits %v, want %v", waits, want)
		}
	}

	// Set-ups 0 to 2 and 4 fail; 3 and 5 succeed.
	var mu sync.Mutex
	var calls []time.Time
	held := newPairs(t)
	pool := startAheadPool("a.test:443", 1, aheadTestAge, aheadTestTimeout, func(context.Context) (net.Conn, error) {
		mu.Lock()
		i := len(calls)
		calls = append(calls, time.Now())
		mu.Unlock()
		if i < 3 || i == 4 {
			return nil, errSetUp
		}
		return held.dial()
	})
	defer pool.close()
	waitHeld(t, pool, 1)
	held.server(0).Close()
	waitFor(t, "sixth set-up", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(calls) >= 6
	})
	waitHeld(t, pool, 1)
	mu.Lock()
	defer mu.Unlock()
	gap := func(i int) time.Duration { return calls[i].Sub(calls[i-1]) }
	for i, atLeast := range []time.Duration{1: 100 * time.Millisecond, 2: 200 * time.Millisecond, 3: 400 * time.Millisecond} {
		if i > 0 && gap(i) < atLeast {
			t.Errorf("set-up %d started %v after failed set-up %d, want at least %v", i, gap(i), i-1, atLeast)
		}
	}
	if g := gap(5); g < 100*time.Millisecond || g >= 600*time.Millisecond {
		t.Errorf("set-up 5 started %v after failed set-up 4, want 100 ms: the wait starts again after a set-up that succeeds", g)
	}
	if c := pool.counts(); c.started != 6 || c.failed != 4 || c.serverClosed != 1 {
		t.Errorf("counts %+v, want 6 started, 4 failed and 1 closed by the server", c)
	}
}

// A held connection at the pool's maximum age is replaced before it is
// closed, so the pool holds its four connections through the change.
func TestAheadPoolReplacesAgedConnection(t *testing.T) {
	srv, roots, handshakes, _ := slowHandshakeServer(t, 20*time.Millisecond)
	pool := newAheadPool(srv.Listener.Addr().String(), 4, 250*time.Millisecond, aheadTestTimeout, tlsClientConfig(roots), 0)
	defer pool.close()
	tr := newTransport(4, roots, 0, pool)
	defer tr.CloseIdleConnections()
	waitHeld(t, pool, 4)
	for end := time.Now().Add(1200 * time.Millisecond); time.Now().Before(end); time.Sleep(time.Millisecond) {
		if n := pool.holding(); n != 4 {
			t.Fatalf("the pool held %d connections while replacing aged ones, want 4", n)
		}
	}
	c := pool.counts()
	if c.aged < 4 || c.started < 4+c.aged || c.failed+c.serverClosed+c.taken+c.unanswered != 0 {
		t.Errorf("counts %+v after 1.2 s at a 250 ms maximum age, want at least 4 aged and a set-up for each", c)
	}
	if n := handshakes.Load(); n < 8 {
		t.Errorf("server saw %d handshakes, want at least 8", n)
	}
	if p := post(t, tr, srv.URL); p.reused || p.conn == nil || p.conn.setupStart.IsZero() {
		t.Errorf("after replacements the request's connection %+v (reused %v) is not one opened ahead", p.conn, p.reused)
	}
}

// replacing starts a one-slot pool at a 50 ms maximum age whose second
// set-up waits for release, and returns once that set-up has started: the
// first connection is held and its slot is not reading it.
func replacing(t *testing.T) (pool *aheadPool, held *pairs, release func()) {
	t.Helper()
	held = newPairs(t)
	gate, started := make(chan struct{}), make(chan struct{})
	var calls atomic.Int64
	pool = startAheadPool("a.test:443", 1, 50*time.Millisecond, aheadTestTimeout, func(ctx context.Context) (net.Conn, error) {
		if calls.Add(1) == 2 {
			close(started)
			select {
			case <-gate:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		return held.dial()
	})
	t.Cleanup(pool.close)
	select {
	case <-started:
	case <-time.After(10 * time.Second):
		t.Fatal("no second set-up after 10 s at a 50 ms maximum age")
	}
	return pool, held, func() { close(gate) }
}

// A request takes a held connection while its replacement is being set
// up; the pool then keeps the replacement and leaves the taken connection
// open, with no read deadline on it.
func TestAheadPoolTakeDuringReplacement(t *testing.T) {
	pool, held, release := replacing(t)
	c := pool.take("a.test:443")
	if c == nil {
		t.Fatalf("take returned nothing while the held connection's replacement was being set up; counts %+v", pool.counts())
	}
	if got := pool.counts(); got.taken != 1 || got.started != 2 || got.aged+got.serverClosed+got.unanswered+got.failed != 0 {
		t.Errorf("counts %+v, want 2 started and 1 taken", got)
	}
	release()
	waitHeld(t, pool, 1)
	time.Sleep(10 * aheadUnwatchedRead)
	go held.server(0).Write([]byte("x")) //nolint:errcheck
	var b [1]byte
	if n, err := c.Read(b[:]); n != 1 || err != nil {
		t.Errorf("read on the taken connection after its replacement was held: %d bytes, %v", n, err)
	}
	if got := pool.counts(); got.taken != 1 || got.serverClosed != 0 {
		t.Errorf("counts %+v, want 1 taken and none closed by the server", got)
	}
}

// A held connection the server closes while its replacement is being set
// up is not handed to a request.
func TestAheadPoolServerCloseDuringReplacement(t *testing.T) {
	pool, held, release := replacing(t)
	held.server(0).Close()
	time.Sleep(100 * time.Millisecond)
	if c := pool.take("a.test:443"); c != nil {
		t.Errorf("take returned a connection the server had closed")
	}
	if got := pool.counts(); got.taken != 0 || got.serverClosed != 1 || got.aged != 0 {
		t.Errorf("counts %+v, want 1 closed by the server and none taken or aged", got)
	}
	release()
	waitHeld(t, pool, 1)
	if c := pool.take("a.test:443"); c == nil || c.setupStart.IsZero() {
		t.Errorf("take returned %+v, want the replacement", c)
	}
}

// take returns the held connection whose set-up ended last.
func TestAheadPoolTakesTheNewest(t *testing.T) {
	held := newPairs(t)
	var calls atomic.Int64
	pool := startAheadPool("a.test:443", 3, aheadTestAge, aheadTestTimeout, func(ctx context.Context) (net.Conn, error) {
		time.Sleep(time.Duration(calls.Add(1)) * 20 * time.Millisecond)
		return held.dial()
	})
	defer pool.close()
	waitHeld(t, pool, 3)
	var ends []time.Time
	pool.mu.Lock()
	for _, w := range pool.held {
		ends = append(ends, w.end)
	}
	pool.mu.Unlock()
	if !ends[1].After(ends[0]) || !ends[2].After(ends[1]) {
		t.Fatalf("held connections are not in the order their set-ups ended: %v", ends)
	}
	if c := pool.take("a.test:443"); c == nil || !c.setupEnd.Equal(ends[2]) {
		t.Fatalf("take returned %+v, want the connection whose set-up ended at %v", c, ends[2])
	}
	waitHeld(t, pool, 3)
	if c := pool.take("a.test:443"); c == nil || !c.setupEnd.After(ends[2]) {
		t.Fatalf("take returned %+v, want the connection set up after the first take", c)
	}
}

// deafConn leaves its read in progress where take wakes it.
type deafConn struct{ net.Conn }

func (c deafConn) SetReadDeadline(d time.Time) error {
	if d.Equal(aheadWake) {
		return nil
	}
	return c.Conn.SetReadDeadline(d)
}

// take waits a bounded time for a held connection's read to end, then
// closes that connection and hands it to no request. The pool's second
// set-up waits until take has returned.
func TestAheadPoolTakeWaitIsBounded(t *testing.T) {
	held := newPairs(t)
	var calls atomic.Int64
	returned := make(chan struct{})
	pool := startAheadPool("a.test:443", 1, aheadTestAge, aheadTestTimeout, func(ctx context.Context) (net.Conn, error) {
		if calls.Add(1) > 1 {
			select {
			case <-returned:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		c, err := held.dial()
		return deafConn{c}, err
	})
	defer pool.close()
	waitWatched(t, pool, 1)
	start := time.Now()
	c := pool.take("a.test:443")
	if d := time.Since(start); c != nil || d < aheadTakeWait || d >= time.Second {
		t.Errorf("take returned %+v after %v, want nil after the %v wait", c, d, aheadTakeWait)
	}
	if got := pool.counts(); got.unanswered != 1 || got.taken != 0 || got.serverClosed != 0 {
		t.Errorf("counts %+v, want 1 unanswered", got)
	}
	close(returned)
	srv := held.server(0)
	_ = srv.SetReadDeadline(time.Now().Add(10 * time.Second))
	if _, err := srv.Read(make([]byte, 1)); err != io.EOF {
		t.Errorf("read at the server: %v, want EOF from the connection take closed", err)
	}
	waitHeld(t, pool, 1)
}

// talkingConn ends its read with a byte, as from the server, where take
// wakes it.
type talkingConn struct {
	net.Conn
	once  sync.Once
	woken chan struct{}
}

func (c *talkingConn) wake() { c.once.Do(func() { close(c.woken) }) }

func (c *talkingConn) SetReadDeadline(d time.Time) error {
	if d.Equal(aheadWake) {
		c.wake()
	}
	return nil
}

func (c *talkingConn) Read(b []byte) (int, error) {
	<-c.woken
	b[0] = 'x'
	return 1, nil
}

func (c *talkingConn) Close() error {
	c.wake()
	return c.Conn.Close()
}

// A held connection whose read ends with a byte where take wakes it is
// closed and handed to no request. The pool's second set-up ends when
// the pool closes.
func TestAheadPoolTakeDiscardsEndedRead(t *testing.T) {
	held := newPairs(t)
	var calls atomic.Int64
	pool := startAheadPool("a.test:443", 1, aheadTestAge, aheadTestTimeout, func(ctx context.Context) (net.Conn, error) {
		if calls.Add(1) > 1 {
			<-ctx.Done()
			return nil, ctx.Err()
		}
		c, err := held.dial()
		return &talkingConn{Conn: c, woken: make(chan struct{})}, err
	})
	defer pool.close()
	waitWatched(t, pool, 1)
	if c := pool.take("a.test:443"); c != nil {
		t.Errorf("take returned %+v, a connection whose read ended with a byte", c)
	}
	if got := pool.counts(); got.serverClosed+got.unanswered != 1 || got.taken != 0 {
		t.Errorf("counts %+v, want 1 connection discarded and none taken", got)
	}
	srv := held.server(0)
	_ = srv.SetReadDeadline(time.Now().Add(10 * time.Second))
	if _, err := srv.Read(make([]byte, 1)); err != io.EOF {
		t.Errorf("read at the server: %v, want EOF from the connection take closed", err)
	}
}

// A set-up that outlasts the pool's timeout fails and is tried again.
func TestAheadPoolSetUpTimesOut(t *testing.T) {
	pool := startAheadPool("a.test:443", 1, aheadTestAge, 50*time.Millisecond, func(ctx context.Context) (net.Conn, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	})
	defer pool.close()
	waitFor(t, "second set-up after one that timed out", func() bool { return pool.counts().started >= 2 })
	if c := pool.counts(); c.failed < 1 || c.failures[0].text != "timed out after 50ms" {
		t.Errorf("counts %+v, want a failure that timed out after 50ms", c)
	}
}

// panicConn panics where take wakes its read.
type panicConn struct{ net.Conn }

func (c panicConn) SetReadDeadline(d time.Time) error {
	if d.Equal(aheadWake) {
		panic("read deadline set by take")
	}
	return c.Conn.SetReadDeadline(d)
}

// A panic in a slot's goroutine or in take is recovered and turns the
// pool off: it closes what it holds, take returns nil from then on, and
// close still returns.
func TestAheadPoolPanicTurnsItOff(t *testing.T) {
	held := newPairs(t)
	var calls atomic.Int64
	inSlot := startAheadPool("a.test:443", 2, aheadTestAge, aheadTestTimeout, func(context.Context) (net.Conn, error) {
		if calls.Add(1) == 2 {
			panic("set-up")
		}
		return held.dial()
	})
	inTake := startAheadPool("a.test:443", 2, aheadTestAge, aheadTestTimeout, func(context.Context) (net.Conn, error) {
		c, err := held.dial()
		return panicConn{c}, err
	})
	waitWatched(t, inTake, 2)
	if c := inTake.take("a.test:443"); c != nil {
		t.Errorf("take returned %+v after its panic", c)
	}
	for name, pool := range map[string]*aheadPool{"slot": inSlot, "take": inTake} {
		waitFor(t, "stopped pool after a panic in "+name, func() bool { return pool.counts().stopped && pool.holding() == 0 })
		if c := pool.take("a.test:443"); c != nil {
			t.Errorf("panic in %s: take returned %+v from a pool that is off", name, c)
		}
		pool.close()
	}
	if n := slotGoroutines(); n != 0 {
		t.Errorf("%d slot goroutines after close", n)
	}
	held.mu.Lock()
	defer held.mu.Unlock()
	for i, srv := range held.servers {
		_ = srv.SetReadDeadline(time.Now().Add(10 * time.Second))
		if _, err := srv.Read(make([]byte, 1)); err != io.EOF {
			t.Errorf("connection %d of %d: read at the server: %v, want EOF from a pool that closed it", i, len(held.servers), err)
		}
	}
}

// close ends a slot that holds a connection, one in a set-up and one
// waiting after a failed set-up; a second close and a take after it do
// nothing.
func TestAheadPoolCloseEndsEveryGoroutine(t *testing.T) {
	held := newPairs(t)
	var calls atomic.Int64
	blocked := make(chan struct{})
	pool := startAheadPool("a.test:443", 3, aheadTestAge, aheadTestTimeout, func(ctx context.Context) (net.Conn, error) {
		switch calls.Add(1) {
		case 1:
			return held.dial()
		case 2:
			close(blocked)
			<-ctx.Done()
			return nil, ctx.Err()
		}
		return nil, errSetUp
	})
	waitHeld(t, pool, 1)
	<-blocked
	waitFor(t, "failed set-up", func() bool { return pool.counts().failed >= 1 })
	if n := slotGoroutines(); n != 3 {
		t.Fatalf("%d slot goroutines before close, want 3", n)
	}
	pool.close()
	if n := slotGoroutines(); n != 0 {
		t.Errorf("%d slot goroutines after close", n)
	}
	pool.close()
	if c := pool.take("a.test:443"); c != nil {
		t.Errorf("take returned %+v after close", c)
	}
	if c := pool.counts(); c.stopped || c.started < 3 {
		t.Errorf("counts %+v, want at least 3 started and the pool not stopped by a panic", c)
	}
}

// A pool of one address family sets up connections of that family alone,
// and a request to the same host and port takes one.
func TestAheadPoolDialsOnlyItsFamily(t *testing.T) {
	needBoth(t)
	hostport, roots := familyServers(t, true)
	for _, c := range []struct {
		family     int
		host, body string
	}{{4, "127.0.0.1", "4"}, {6, "::1", "6"}} {
		cfg := tlsClientConfig(roots)
		cfg.ServerName = "example.com"
		pool := newAheadPool(hostport, 4, aheadTestAge, aheadTestTimeout, cfg, c.family)
		waitHeld(t, pool, 4)
		for i := 0; i < 8; i++ {
			conn := pool.take(hostport)
			if conn == nil {
				t.Fatalf("ip_family %d: take %d returned nothing; counts %+v", c.family, i, pool.counts())
			}
			if host, _, _ := net.SplitHostPort(conn.RemoteAddr().String()); host != c.host {
				t.Errorf("ip_family %d: connection opened ahead to %s, want %s", c.family, host, c.host)
			}
			conn.Close()
			waitHeld(t, pool, 4)
		}
		tr := newTransport(4, roots, c.family, pool)
		tr.TLSClientConfig.ServerName = "example.com"
		resp, err := (&http.Client{Transport: tr}).Get("https://" + hostport + "/")
		if err != nil {
			t.Fatalf("ip_family %d: %v", c.family, err)
		}
		b, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if got := pool.counts(); string(b) != c.body || got.taken != 9 || got.failed != 0 {
			t.Errorf("ip_family %d: served by family %q with counts %+v, want %q on a ninth taken connection and no failed set-up", c.family, b, got, c.body)
		}
		tr.CloseIdleConnections()
		pool.close()
	}
}

// Requests on many goroutines, each needing a new connection, against a
// pool that replaces its connections every 30 ms: every request is served
// once, on one connection.
func TestAheadPoolConcurrentTakes(t *testing.T) {
	srv, roots, _, requests := slowHandshakeServer(t, 0)
	pool := newAheadPool(srv.Listener.Addr().String(), 4, 30*time.Millisecond, aheadTestTimeout, tlsClientConfig(roots), 0)
	defer pool.close()
	tr := newTransport(64, roots, 0, pool)
	tr.DisableKeepAlives = true
	defer tr.CloseIdleConnections()
	waitHeld(t, pool, 4)
	const workers, each = 8, 25
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < each; j++ {
				if p, err := roundTrip(tr, srv.URL); err != nil || p.conns != 1 || p.reused {
					t.Errorf("request: %v, on %d connections (reused %v)", err, p.conns, p.reused)
				}
				time.Sleep(time.Millisecond)
			}
		}()
	}
	wg.Wait()
	if n := requests.Load(); n != workers*each {
		t.Errorf("server saw %d HTTP requests, want %d", n, workers*each)
	}
	if c := pool.counts(); c.taken == 0 || c.failed != 0 || c.serverClosed != 0 || c.stopped {
		t.Errorf("counts %+v, want connections taken, no failed set-up and none closed by the server", c)
	}
}
