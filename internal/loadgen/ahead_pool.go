package loadgen

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/percentes/percentes/internal/config"
	"github.com/percentes/percentes/internal/redact"
)

const (
	// A slot waits aheadBackoffMin after a failed set-up, doubling to
	// aheadBackoffMax, and aheadBackoffMin again after one that succeeds.
	// aheadBackoffMin is also the least time from the end of a
	// connection's set-up to the start of its replacement's where the
	// server ends it before take pops it.
	aheadBackoffMin = 100 * time.Millisecond
	aheadBackoffMax = 5 * time.Second
	// aheadFailureLimit is the number of failed set-ups a pool keeps the
	// time and error text of.
	aheadFailureLimit = 32
	// aheadTakeWait is the longest take waits for a slot's read of a held
	// connection to end.
	aheadTakeWait = 5 * time.Millisecond
	// aheadUnwatchedRead is the length of take's own read of a held
	// connection whose slot is dialling its replacement.
	aheadUnwatchedRead = time.Millisecond
)

// aheadWake is a read deadline in the past, which ends a read in progress.
var aheadWake = time.Unix(1, 0)

// aheadPool holds TLS connections to one address, each with its handshake
// complete and no request written on it, for the transport's
// DialTLSContext to take before it dials (SPEC-HOSTED HA5). Each slot's
// goroutine sets a connection up and holds it in a read until a request
// takes it, the server ends it or it has been held for maxAge. A nil
// pool holds nothing.
type aheadPool struct {
	addr    string
	maxAge  time.Duration
	timeout time.Duration
	dial    func(ctx context.Context) (net.Conn, error)
	ctx     context.Context
	cancel  context.CancelFunc
	wg      sync.WaitGroup
	// off is set once a panic in the pool has been recovered.
	off atomic.Bool

	mu     sync.Mutex
	held   []*aheadConn // oldest first
	closed bool
	tally  aheadCounts
}

// aheadConn is a connection the pool holds, with the times its set-up
// started and ended.
type aheadConn struct {
	net.Conn
	start, end time.Time
	// taken and watched are guarded by the pool's mu. watched is set
	// while the slot's read of the connection may be in progress.
	taken, watched bool
	// woke carries the slot's read to take: true where it ended on the
	// read deadline with no byte read.
	woke chan bool
}

// aheadCounts are a pool's set-ups started and failed, and its
// connections the server ended while held, replaced at maxAge, taken by a
// request, and discarded at take because the slot's read did not end
// within aheadTakeWait. failures holds the first aheadFailureLimit failed
// set-ups, and stopped is set once the pool has turned itself off.
type aheadCounts struct {
	started, failed int
	serverClosed    int
	aged            int
	taken           int
	unanswered      int
	failures        []aheadFailure
	stopped         bool
}

// aheadFailure is a failed set-up: when it failed and its error text as
// redact.ErrorText prints it.
type aheadFailure struct {
	at   time.Time
	text string
}

// newAheadPool starts a pool of slots connections to addr, a host and
// port as DialTLSContext receives them. Each set-up is dialled as the
// transport of newTransport dials for a request, under tlsConfig and the
// address family, and fails after timeout.
func newAheadPool(addr string, slots int, maxAge, timeout time.Duration, tlsConfig *tls.Config, family int) *aheadPool {
	dialer := new(net.Dialer)
	return startAheadPool(addr, slots, maxAge, timeout, func(ctx context.Context) (net.Conn, error) {
		return dialTLS(ctx, dialer, tlsConfig, familyNetwork("tcp", family), addr, nil)
	})
}

// runAheadPool starts the pool a ladder run of cfg holds:
// load.connections_ahead connections to the endpoint, each replaced at
// the pinned maximum age and set up within the client timeout. It
// returns nil where cfg declares none or the run has no ladder.
func runAheadPool(cfg *config.Config, ladder *Ladder, roots *x509.CertPool) (*aheadPool, error) {
	n := cfg.Load.ConnectionsAhead
	if n <= 0 || ladder == nil {
		return nil, nil
	}
	addr, err := aheadAddr(endpointURL(cfg))
	if err != nil {
		return nil, fmt.Errorf("loadgen: load.connections_ahead: %w", err)
	}
	return newAheadPool(addr, n, config.PinnedReleaseAheadMaxAgeS*time.Second, clientTimeout(cfg), tlsClientConfig(roots), cfg.Target.IPFamily), nil
}

// aheadAddr is the host and port of an https URL as the transport hands
// them to DialTLSContext: the host as written, with port 443 where the
// URL names none. net/http converts a host that is not ASCII, so such a
// URL is refused.
func aheadAddr(rawURL string) (string, error) {
	u, err := url.Parse(rawURL)
	if err != nil {
		return "", errors.New("the endpoint URL does not parse")
	}
	host, port := u.Hostname(), u.Port()
	if u.Scheme != "https" || host == "" || strings.ContainsFunc(host, func(r rune) bool { return r >= utf8.RuneSelf }) {
		return "", errors.New("the endpoint is not an https URL with an ASCII host")
	}
	if port == "" {
		port = "443"
	}
	return net.JoinHostPort(host, port), nil
}

// startAheadPool starts a pool whose set-ups call dial.
func startAheadPool(addr string, slots int, maxAge, timeout time.Duration, dial func(ctx context.Context) (net.Conn, error)) *aheadPool {
	p := &aheadPool{addr: addr, maxAge: maxAge, timeout: timeout, dial: dial}
	p.ctx, p.cancel = context.WithCancel(context.Background())
	p.wg.Add(slots)
	for i := 0; i < slots; i++ {
		go p.slot()
	}
	return p
}

// take returns the newest held connection to addr whose read ended on its
// deadline with no byte read, or nil. It dials nothing and holds no lock
// while it waits.
func (p *aheadPool) take(addr string) (c *observedConn) {
	if p == nil || addr != p.addr || p.off.Load() {
		return nil
	}
	var w *aheadConn
	defer func() {
		if recover() != nil {
			p.off.Store(true)
			p.shut()
			if w != nil {
				_ = w.Close()
			}
			c = nil
		}
	}()
	for {
		var watched bool
		if w, watched = p.pop(); w == nil {
			return nil
		}
		quiet, answered := p.wake(w, watched)
		if quiet && w.SetReadDeadline(time.Time{}) == nil {
			p.count(&p.tally.taken)
			return &observedConn{Conn: w.Conn, setupStart: w.start, setupEnd: w.end}
		}
		_ = w.Close()
		if answered {
			p.count(&p.tally.serverClosed)
		} else {
			p.count(&p.tally.unanswered)
		}
	}
}

// wake ends the read of w, which take has popped, and reports whether it
// ended on the read deadline with no byte read. answered is false where
// the slot's read did not end within aheadTakeWait.
func (p *aheadPool) wake(w *aheadConn, watched bool) (quiet, answered bool) {
	if !watched {
		_ = w.SetReadDeadline(time.Now().Add(aheadUnwatchedRead))
		var b [1]byte
		n, err := w.Read(b[:])
		return n == 0 && isTimeout(err), true
	}
	_ = w.SetReadDeadline(aheadWake)
	t := time.NewTimer(aheadTakeWait)
	defer t.Stop()
	select {
	case quiet = <-w.woke:
		return quiet, true
	case <-t.C:
		return false, false
	}
}

// slot keeps one connection held: it sets one up, watches it, and sets
// up the next when a request takes it or the server ends it. At maxAge
// it sets the replacement up before it closes the connection. After a
// failed set-up it starts the next no sooner than next, and after the
// server ends a connection take has not popped, no sooner than
// aheadBackoffMin after that connection's set-up ended.
func (p *aheadPool) slot() {
	defer p.wg.Done()
	defer p.contain()
	var cur *aheadConn
	var due, next time.Time
	backoff := aheadBackoffMin
	for p.ctx.Err() == nil {
		if cur != nil && !p.watch(cur, due) {
			if floor := cur.end.Add(aheadBackoffMin); floor.After(next) && !p.took(cur) {
				next = floor
			}
			cur = nil
			continue
		}
		if !p.pause(time.Until(next)) {
			return
		}
		w := p.setUp()
		if w == nil {
			next = time.Now().Add(backoff)
			due = next
			backoff = nextBackoff(backoff)
			continue
		}
		backoff = aheadBackoffMin
		if !p.hold(w, cur) {
			return
		}
		cur, due = w, w.end.Add(p.maxAge)
	}
}

// nextBackoff is the wait after a failed set-up that follows one of d.
func nextBackoff(d time.Duration) time.Duration {
	return min(2*d, aheadBackoffMax)
}

// contain turns the pool off after a panic in the calling goroutine.
func (p *aheadPool) contain() {
	if recover() != nil {
		p.off.Store(true)
		p.shut()
	}
}

// setUp dials one connection and completes its handshake; nil where the
// set-up failed or the pool closed.
func (p *aheadPool) setUp() *aheadConn {
	p.count(&p.tally.started)
	ctx, cancel := context.WithTimeout(p.ctx, p.timeout)
	defer cancel()
	start := time.Now()
	c, err := p.dial(ctx)
	end := time.Now()
	if err != nil {
		if p.ctx.Err() == nil {
			p.fail(end, redact.ErrorText(err, p.timeout))
		}
		return nil
	}
	return &aheadConn{Conn: c, start: start, end: end, woke: make(chan bool, 1)}
}

func (p *aheadPool) fail(at time.Time, text string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.tally.failed++
	if len(p.tally.failures) < aheadFailureLimit {
		p.tally.failures = append(p.tally.failures, aheadFailure{at: at, text: text})
	}
}

// pause waits d; false where the pool closed first.
func (p *aheadPool) pause(d time.Duration) bool {
	if d <= 0 {
		return p.ctx.Err() == nil
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-p.ctx.Done():
		return false
	}
}

// hold adds w to the held connections and closes old, the connection w
// replaces, unless a request took it. On a closed pool it closes w and
// reports false.
func (p *aheadPool) hold(w, old *aheadConn) bool {
	ok, drop := p.swap(w, old)
	if drop != nil {
		_ = drop.Close()
	}
	return ok
}

func (p *aheadPool) swap(w, old *aheadConn) (ok bool, drop *aheadConn) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return false, w
	}
	p.held = append(p.held, w)
	if old == nil || old.taken {
		return true, nil
	}
	p.remove(old)
	p.tally.aged++
	return true, old
}

// watch reads w until due. It reports whether w is still held, with no
// read of it in progress; otherwise a request took it, the server ended
// it or the pool closed.
func (p *aheadPool) watch(w *aheadConn, due time.Time) bool {
	if !p.arm(w, due) {
		return false
	}
	var b [1]byte
	n, err := w.Read(b[:])
	held, drop := p.settle(w, n == 0 && isTimeout(err))
	if drop {
		_ = w.Close()
	}
	return held
}

// arm sets w's read deadline and marks it watched, unless a request took
// it or the pool closed.
func (p *aheadPool) arm(w *aheadConn, due time.Time) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if w.taken || p.closed {
		return false
	}
	w.watched = true
	_ = w.SetReadDeadline(due)
	return true
}

// settle records how the slot's read of w ended; quiet is true where it
// ended on the read deadline with no byte read.
func (p *aheadPool) settle(w *aheadConn, quiet bool) (held, drop bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	w.watched = false
	switch {
	case w.taken:
		w.woke <- quiet
		return false, false
	case p.closed:
		return false, false
	case !quiet:
		p.remove(w)
		p.tally.serverClosed++
		return false, true
	}
	return true, false
}

// took reports whether take has popped w.
func (p *aheadPool) took(w *aheadConn) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return w.taken
}

// pop removes the newest held connection and marks it taken.
func (p *aheadPool) pop() (w *aheadConn, watched bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	n := len(p.held)
	if p.closed || n == 0 {
		return nil, false
	}
	w, p.held[n-1] = p.held[n-1], nil
	p.held = p.held[:n-1]
	w.taken = true
	return w, w.watched
}

// remove takes w out of the held connections; p.mu is held.
func (p *aheadPool) remove(w *aheadConn) {
	for i, c := range p.held {
		if c == w {
			p.held = append(p.held[:i], p.held[i+1:]...)
			return
		}
	}
}

func (p *aheadPool) count(n *int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	*n++
}

// holding is the number of connections the pool holds.
func (p *aheadPool) holding() int {
	if p == nil {
		return 0
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.held)
}

// counts returns the pool's counts so far.
func (p *aheadPool) counts() aheadCounts {
	if p == nil {
		return aheadCounts{}
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	c := p.tally
	c.failures = append([]aheadFailure(nil), c.failures...)
	c.stopped = p.off.Load()
	return c
}

// record is the pool's counts as a run's result carries them, each
// failure's time an offset from epoch; nil for a nil pool.
func (p *aheadPool) record(epoch time.Time) *AheadRecord {
	if p == nil {
		return nil
	}
	c := p.counts()
	rec := &AheadRecord{Started: c.started, Failed: c.failed, ServerClosed: c.serverClosed, Aged: c.aged, Taken: c.taken, Unanswered: c.unanswered, Stopped: c.stopped}
	for _, f := range c.failures {
		rec.Failures = append(rec.Failures, AheadFailure{AtNs: f.at.Sub(epoch).Nanoseconds(), ErrText: f.text})
	}
	return rec
}

// shut cancels the set-ups in progress and closes the held connections.
func (p *aheadPool) shut() {
	p.cancel()
	for _, w := range p.drain() {
		_ = w.Close()
	}
}

func (p *aheadPool) drain() []*aheadConn {
	p.mu.Lock()
	defer p.mu.Unlock()
	held := p.held
	p.held, p.closed = nil, true
	return held
}

// close shuts the pool and waits for every slot's goroutine to end.
func (p *aheadPool) close() {
	if p == nil {
		return
	}
	p.shut()
	p.wg.Wait()
}

func isTimeout(err error) bool {
	var ne net.Error
	return errors.As(err, &ne) && ne.Timeout()
}
