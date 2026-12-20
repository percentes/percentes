package loadgen

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// closingListener is a Transport Layer Security (TLS) listener that
// closes every connection once its handshake is complete. It counts the
// handshakes.
func closingListener(t *testing.T) (addr string, roots *x509.CertPool, handshakes *atomic.Int64) {
	t.Helper()
	srv := httptest.NewTLSServer(http.NotFoundHandler())
	certs := srv.TLS.Certificates
	roots = x509.NewCertPool()
	roots.AddCert(srv.Certificate())
	srv.Close()
	ln, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{Certificates: certs})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	handshakes = new(atomic.Int64)
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func() {
				defer c.Close()
				if c.(*tls.Conn).Handshake() == nil {
					handshakes.Add(1)
				}
			}()
		}
	}()
	return ln.Addr().String(), roots, handshakes
}

// Against a server that closes every connection once its handshake is
// complete, a slot starts a set-up no sooner than 100 ms after its last
// one ended, and goes on replacing.
func TestAheadCloseAfterHandshake(t *testing.T) {
	addr, roots, handshakes := closingListener(t)
	start := time.Now()
	pool := newAheadPool(addr, 4, aheadTestAge, aheadTestTimeout, tlsClientConfig(roots), 0)
	defer pool.close()
	// One set-up a slot at the start and one in each 100 ms after it,
	// with one more a slot allowed.
	atMost := func() int { return 4 * (int(time.Since(start)/aheadBackoffMin) + 2) }
	for time.Since(start) < time.Second {
		if c := pool.counts(); c.started > atMost() {
			t.Fatalf("%d set-ups started in %v, want at most %d; server handshakes %d, counts %+v", c.started, time.Since(start), atMost(), handshakes.Load(), c)
		}
		time.Sleep(5 * time.Millisecond)
	}
	waitFor(t, "second replacement in each slot", func() bool { return pool.counts().serverClosed >= 8 })
	n, c := handshakes.Load(), pool.counts()
	if c.started > atMost() || c.taken+c.aged+c.unanswered != 0 {
		t.Errorf("counts %+v after %v, want at most %d set-ups started and none taken, aged or unanswered", c, time.Since(start), atMost())
	}
	if n < 8 || n > int64(c.started) {
		t.Errorf("server saw %d handshakes, want at least 8 and at most the %d set-ups started", n, c.started)
	}
}

// A connection the server closes 300 ms after its set-up is replaced
// with no wait, at the fifth such close as at the first.
func TestAheadCloseIdle(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	var mu sync.Mutex
	var accepted, closed []time.Time
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			mu.Lock()
			accepted = append(accepted, time.Now())
			mu.Unlock()
			time.Sleep(300 * time.Millisecond)
			mu.Lock()
			closed = append(closed, time.Now())
			mu.Unlock()
			c.Close()
		}
	}()
	pool := startAheadPool("a.test:443", 1, aheadTestAge, aheadTestTimeout, func(context.Context) (net.Conn, error) {
		return net.Dial("tcp", ln.Addr().String())
	})
	defer pool.close()
	waitFor(t, "sixth set-up", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(accepted) >= 6
	})
	mu.Lock()
	defer mu.Unlock()
	least := time.Hour
	for i := 1; i < 6; i++ {
		g := accepted[i].Sub(closed[i-1])
		least = min(least, g)
		if g >= time.Second {
			t.Errorf("set-up %d reached the server %v after it closed connection %d, want under 1 s", i, g, i-1)
		}
	}
	if least >= aheadBackoffMin {
		t.Errorf("the quickest of the 5 replacements reached the server %v after the close, want under 100 ms", least)
	}
	if c := pool.counts(); c.serverClosed < 5 || c.failed+c.taken+c.aged != 0 {
		t.Errorf("counts %+v, want at least 5 closed by the server and none failed, taken or aged", c)
	}
}

// A connection a request takes within 100 ms of its set-up is replaced
// with no wait; so is one that take closes unanswered.
func TestAheadCloseTakenNoWait(t *testing.T) {
	var mu sync.Mutex
	var starts, ends []time.Time
	held := newPairs(t)
	pool := startAheadPool("a.test:443", 1, aheadTestAge, aheadTestTimeout, func(context.Context) (net.Conn, error) {
		mu.Lock()
		starts = append(starts, time.Now())
		mu.Unlock()
		c, err := held.dial()
		mu.Lock()
		ends = append(ends, time.Now())
		mu.Unlock()
		return c, err
	})
	defer pool.close()
	for i := 1; i <= 5; i++ {
		waitWatched(t, pool, 1)
		if c := pool.take("a.test:443"); c != nil {
			c.Close()
		}
		waitFor(t, "the replacement's set-up", func() bool {
			mu.Lock()
			defer mu.Unlock()
			return len(starts) > i
		})
	}
	mu.Lock()
	defer mu.Unlock()
	least := time.Hour
	for i := 1; i <= 5; i++ {
		least = min(least, starts[i].Sub(ends[i-1]))
	}
	if least >= aheadBackoffMin {
		t.Errorf("the quickest of the 5 replacements started %v after the taken connection's set-up ended, want under 100 ms", least)
	}
	if c := pool.counts(); c.taken+c.unanswered != 5 || c.serverClosed+c.failed+c.aged != 0 {
		t.Errorf("counts %+v, want 5 taken or unanswered and none closed by the server, failed or aged", c)
	}
}

// The wait after a failed set-up runs its length where the server closes
// the held connection during it.
func TestAheadCloseKeepsBackoff(t *testing.T) {
	// Set-up 0 succeeds; 1 to 4, each for its replacement at the 50 ms
	// maximum age, fail; 5 succeeds; 6 waits for the pool to close.
	var mu sync.Mutex
	var calls []time.Time
	held := newPairs(t)
	pool := startAheadPool("a.test:443", 1, 50*time.Millisecond, aheadTestTimeout, func(ctx context.Context) (net.Conn, error) {
		mu.Lock()
		i := len(calls)
		calls = append(calls, time.Now())
		mu.Unlock()
		switch {
		case i >= 1 && i <= 4:
			return nil, errSetUp
		case i > 5:
			<-ctx.Done()
			return nil, ctx.Err()
		}
		return held.dial()
	})
	defer pool.close()
	started := func(n int) func() bool {
		return func() bool {
			mu.Lock()
			defer mu.Unlock()
			return len(calls) >= n
		}
	}
	waitFor(t, "fifth set-up", started(5))
	held.server(0).Close()
	waitFor(t, "sixth set-up", started(6))
	waitHeld(t, pool, 1)
	mu.Lock()
	defer mu.Unlock()
	if g := calls[5].Sub(calls[4]); g < 800*time.Millisecond {
		t.Errorf("set-up 5 started %v after failed set-up 4, want at least 800 ms", g)
	}
	if c := pool.counts(); c.failed != 4 || c.serverClosed != 1 || c.aged != 0 {
		t.Errorf("counts %+v, want 4 failed, 1 closed by the server and none aged", c)
	}
}
