package loadgen

import (
	"context"
	"crypto/x509"
	"encoding/json"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// clientAddrHeader carries the client address the test server saw, which
// names the connection a request was sent on.
const clientAddrHeader = "X-Client-Addr"

// aheadStreamServer is a TLS server that answers each request with a
// one-token stream and the client address it came from. When hold is not
// nil its first request waits for hold to close, and every later
// response closes its connection.
func aheadStreamServer(t *testing.T, hold chan struct{}) (*httptest.Server, *x509.CertPool) {
	t.Helper()
	var hits atomic.Int64
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if hold != nil {
			if hits.Add(1) == 1 {
				<-hold
			} else {
				w.Header().Set("Connection", "close")
			}
		}
		_, _ = io.Copy(io.Discard, req.Body)
		w.Header().Set(clientAddrHeader, req.RemoteAddr)
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\ndata: [DONE]\n\n")
	}))
	srv.Config.ErrorLog = log.New(io.Discard, "", 0)
	srv.StartTLS()
	t.Cleanup(srv.Close)
	roots := x509.NewCertPool()
	roots.AddCert(srv.Certificate())
	return srv, roots
}

// dialLog records the connections a transport's TLS dial returned, in
// order. The second dial waits for gate to close when gate is not nil,
// and reports on waiting that it has its connection.
type dialLog struct {
	mu      sync.Mutex
	conns   []*observedConn
	gate    chan struct{}
	waiting chan struct{}
}

func (d *dialLog) watch(tr *http.Transport) {
	dial := tr.DialTLSContext
	tr.DialTLSContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
		c, err := dial(ctx, network, addr)
		if err != nil {
			return nil, err
		}
		d.mu.Lock()
		oc, _ := c.(*observedConn)
		d.conns = append(d.conns, oc)
		n := len(d.conns)
		d.mu.Unlock()
		if n == 2 && d.gate != nil {
			d.waiting <- struct{}{}
			<-d.gate
		}
		return c, nil
	}
}

func (d *dialLog) conn(i int) *observedConn {
	d.mu.Lock()
	defer d.mu.Unlock()
	if i >= len(d.conns) {
		return nil
	}
	return d.conns[i]
}

func (d *dialLog) count() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return len(d.conns)
}

// sentOn is the local address of the connection r was sent on.
func sentOn(r *Request) string {
	if v := r.Headers[clientAddrHeader]; len(v) == 1 {
		return v[0]
	}
	return ""
}

// A request sent on the connection opened ahead that it took records
// that origin and the set-up's start and end as offsets from the run
// epoch, negative for a set-up before it. The next request, which the
// idle pool gives the same connection, records reuse alone, and a
// request that dials its own connection records neither.
func TestExecuteRecordsConnectionOpenedAhead(t *testing.T) {
	srv, roots := aheadStreamServer(t, nil)

	plain := captureGen(srv, clientAddrHeader)
	plain.client.Transport = NewTransport(4, roots, 0)
	defer plain.client.Transport.(*http.Transport).CloseIdleConnections()
	own := &Request{Index: 0}
	plain.execute(own)
	if own.Outcome != OutcomeCompleted || own.ConnAcquiredNs == 0 {
		t.Fatalf("request on its own connection: %v/%q acquired at %d", own.Outcome, own.ErrClass, own.ConnAcquiredNs)
	}
	if own.ConnAhead || own.ConnReused || own.ConnSetupStartNs != 0 || own.ConnSetupEndNs != 0 {
		t.Errorf("request on a connection it dialled: ahead %v reused %v set-up %d to %d, want none", own.ConnAhead, own.ConnReused, own.ConnSetupStartNs, own.ConnSetupEndNs)
	}

	pool := newAheadPool(srv.Listener.Addr().String(), 2, aheadTestAge, aheadTestTimeout, tlsClientConfig(roots), 0)
	defer pool.close()
	tr := newTransport(4, roots, 0, pool)
	defer tr.CloseIdleConnections()
	var dials dialLog
	dials.watch(tr)
	waitHeld(t, pool, 2)
	g := captureGen(srv, clientAddrHeader)
	g.client.Transport = tr

	first := &Request{Index: 0}
	g.execute(first)
	c := dials.conn(0)
	if first.Outcome != OutcomeCompleted || c == nil || dials.count() != 1 {
		t.Fatalf("first request: %v/%q over %d dials", first.Outcome, first.ErrClass, dials.count())
	}
	start, end := c.setupStart.Sub(g.epoch).Nanoseconds(), c.setupEnd.Sub(g.epoch).Nanoseconds()
	if !first.ConnAhead || first.ConnReused || first.ConnSetupStartNs != start || first.ConnSetupEndNs != end {
		t.Errorf("first request: ahead %v reused %v set-up %d to %d, want ahead with the connection's set-up %d to %d",
			first.ConnAhead, first.ConnReused, first.ConnSetupStartNs, first.ConnSetupEndNs, start, end)
	}
	if !(first.ConnSetupStartNs <= first.ConnSetupEndNs && first.ConnSetupEndNs < 0 && first.ConnAcquiredNs > 0 && first.WroteRequestNs >= first.ConnAcquiredNs) {
		t.Errorf("first request: set-up %d to %d, acquired %d, written %d, want a set-up before the epoch and a write after the acquisition",
			first.ConnSetupStartNs, first.ConnSetupEndNs, first.ConnAcquiredNs, first.WroteRequestNs)
	}
	if got, want := sentOn(first), c.LocalAddr().String(); got != want {
		t.Errorf("first request was sent on %q, want the taken connection %q", got, want)
	}
	b, err := json.Marshal(first)
	if err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{`"conn_ahead":true`, `"conn_setup_start_ns":-`, `"conn_setup_end_ns":-`} {
		if !strings.Contains(string(b), key) {
			t.Errorf("first request's JSON lacks %s:\n%s", key, b)
		}
	}

	second := &Request{Index: 1}
	g.execute(second)
	if second.Outcome != OutcomeCompleted || sentOn(second) != sentOn(first) || dials.count() != 1 {
		t.Fatalf("second request: %v/%q on %q over %d dials, want it on the first request's connection %q", second.Outcome, second.ErrClass, sentOn(second), dials.count(), sentOn(first))
	}
	if !second.ConnReused || second.ConnAhead || second.ConnSetupStartNs != 0 || second.ConnSetupEndNs != 0 {
		t.Errorf("second request: reused %v ahead %v set-up %d to %d, want reuse alone", second.ConnReused, second.ConnAhead, second.ConnSetupStartNs, second.ConnSetupEndNs)
	}
	for _, r := range []*Request{own, second} {
		b, err := json.Marshal(r)
		if err != nil {
			t.Fatal(err)
		}
		if strings.Contains(string(b), "conn_ahead") || strings.Contains(string(b), "conn_setup") {
			t.Errorf("a request on no connection opened ahead writes its fields:\n%s", b)
		}
	}
}

// A request that takes a connection opened ahead and is then served by
// one another request frees records reuse. The taken connection passes
// unused to the idle pool, and the request that draws it from there
// records reuse alone. Every other connection is closed after its
// response, so the unused one is the only idle connection.
func TestExecuteTakenConnectionServedElsewhere(t *testing.T) {
	hold := make(chan struct{})
	srv, roots := aheadStreamServer(t, hold)
	pool := newAheadPool(srv.Listener.Addr().String(), 1, aheadTestAge, aheadTestTimeout, tlsClientConfig(roots), 0)
	defer pool.close()
	tr := newTransport(4, roots, 0, pool)
	defer tr.CloseIdleConnections()
	dials := dialLog{gate: make(chan struct{}), waiting: make(chan struct{}, 1)}
	dials.watch(tr)
	waitHeld(t, pool, 1)
	g := captureGen(srv, clientAddrHeader)
	g.client.Transport = tr

	held, waiter := &Request{Index: 0}, &Request{Index: 1}
	var wg sync.WaitGroup
	wg.Add(1)
	go func() { defer wg.Done(); g.execute(held) }()
	waitFor(t, "first request on its connection", func() bool { return dials.count() == 1 })
	waitHeld(t, pool, 1)
	wg.Add(1)
	go func() { defer wg.Done(); g.execute(waiter) }()
	<-dials.waiting
	close(hold)
	wg.Wait()
	close(dials.gate)

	a, b := dials.conn(0), dials.conn(1)
	if a == nil || b == nil || b.setupEnd.IsZero() {
		t.Fatalf("dials %+v %+v, want two connections opened ahead", a, b)
	}
	if held.Outcome != OutcomeCompleted || !held.ConnAhead || held.ConnReused {
		t.Errorf("first request: %v/%q ahead %v reused %v, want ahead", held.Outcome, held.ErrClass, held.ConnAhead, held.ConnReused)
	}
	if waiter.Outcome != OutcomeCompleted || sentOn(waiter) != a.LocalAddr().String() {
		t.Fatalf("second request: %v/%q on %q, want it on the first request's connection %q", waiter.Outcome, waiter.ErrClass, sentOn(waiter), a.LocalAddr())
	}
	if !waiter.ConnReused || waiter.ConnAhead || waiter.ConnSetupStartNs != 0 || waiter.ConnSetupEndNs != 0 {
		t.Errorf("second request: reused %v ahead %v set-up %d to %d, want reuse alone", waiter.ConnReused, waiter.ConnAhead, waiter.ConnSetupStartNs, waiter.ConnSetupEndNs)
	}

	unused := b.LocalAddr().String()
	for i := 0; ; i++ {
		r := &Request{Index: int64(2 + i)}
		g.execute(r)
		if r.Outcome != OutcomeCompleted {
			t.Fatalf("request %d: %v/%q", r.Index, r.Outcome, r.ErrClass)
		}
		if sentOn(r) == unused {
			if !r.ConnReused || r.ConnAhead || r.ConnSetupStartNs != 0 || r.ConnSetupEndNs != 0 {
				t.Errorf("request on the connection taken and left unused: reused %v ahead %v set-up %d to %d, want reuse alone",
					r.ConnReused, r.ConnAhead, r.ConnSetupStartNs, r.ConnSetupEndNs)
			}
			break
		}
		if i == 500 {
			t.Fatalf("no request was sent on the unused connection %s in %d requests", unused, i)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// A request that fails on the connection opened ahead that it took still
// records that origin and the set-up times.
func TestExecuteFailedRequestRecordsConnectionOpenedAhead(t *testing.T) {
	srv, roots := aheadStreamServer(t, nil)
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
	g := captureGen(srv)
	g.client.Transport = tr
	r := &Request{Index: 0}
	g.execute(r)
	if r.Outcome != OutcomeErrored || r.Status != 0 || r.ErrClass != ErrConnect && r.ErrClass != ErrReset {
		t.Fatalf("request on a connection the server closed: %v/%q status %d, want a connect or reset error", r.Outcome, r.ErrClass, r.Status)
	}
	if !r.ConnAhead || r.ConnReused || r.ConnSetupEndNs == 0 || r.ConnSetupEndNs < r.ConnSetupStartNs || r.ConnAcquiredNs < r.ConnSetupEndNs {
		t.Errorf("failed request: ahead %v reused %v set-up %d to %d acquired %d, want ahead with a set-up before the acquisition",
			r.ConnAhead, r.ConnReused, r.ConnSetupStartNs, r.ConnSetupEndNs, r.ConnAcquiredNs)
	}
}

// A result writes its record of connections opened ahead under
// connections_ahead, a failure at the epoch included, and no field
// where it has none.
func TestResultAheadRecordJSON(t *testing.T) {
	b, err := json.Marshal(&Result{})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(b), "connections_ahead") {
		t.Errorf("a result with no record writes the field:\n%s", b)
	}
	res := &Result{ConnectionsAhead: &AheadRecord{Started: 6, Failed: 1, ServerClosed: 1, Taken: 2, Failures: []AheadFailure{{ErrText: "timed out after 30s"}}}}
	if b, err = json.Marshal(res); err != nil {
		t.Fatal(err)
	}
	const want = `"connections_ahead":{"started":6,"failed":1,"server_closed":1,"aged":0,"taken":2,"unanswered":0,"stopped":false,"failures":[{"at_ns":0,"err_text":"timed out after 30s"}]}`
	if !strings.Contains(string(b), want) {
		t.Errorf("result lacks %s:\n%s", want, b)
	}
}
