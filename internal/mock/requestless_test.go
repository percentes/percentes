package mock

import (
	"bufio"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"testing"
	"time"
)

// A server with CloseRequestless closes a connection that sends no
// request once d has passed since its TLS handshake, or its accept
// without TLS. A connection that carried a request, among them a stream
// lasting past d, then idles past d and is still served; with 0, a
// connection that sends nothing stays open.
func TestCloseRequestless(t *testing.T) {
	const d = 300 * time.Millisecond
	cert, pool, err := SelfSignedCert("127.0.0.1")
	if err != nil {
		t.Fatal(err)
	}
	start := func(t *testing.T, close time.Duration, tlsOn bool) string {
		cfg := baseMockCfg()
		cfg.TTFT = fixed(float64(2 * d / time.Millisecond))
		s := New(cfg)
		s.CloseRequestless(close)
		run := s.Start
		if tlsOn {
			run = func() error { return s.StartTLS(cert) }
		}
		if err := run(); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { s.Close() })
		return s.Addr()
	}
	dial := func(t *testing.T, addr string, tlsOn bool) net.Conn {
		var c net.Conn
		var err error
		if tlsOn {
			c, err = tls.Dial("tcp", addr, &tls.Config{RootCAs: pool, NextProtos: []string{"http/1.1"}, MinVersion: tls.VersionTLS12})
		} else {
			c, err = net.Dial("tcp", addr)
		}
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { c.Close() })
		return c
	}
	// waitRead is how long a one-byte read on br waited, up to wait, and
	// its error.
	waitRead := func(c net.Conn, br *bufio.Reader, wait time.Duration) (time.Duration, error) {
		t0 := time.Now()
		c.SetReadDeadline(t0.Add(wait)) //nolint:errcheck
		_, err := br.ReadByte()
		c.SetReadDeadline(time.Time{}) //nolint:errcheck
		return time.Since(t0), err
	}
	timedOut := func(err error) bool {
		var ne net.Error
		return errors.As(err, &ne) && ne.Timeout()
	}
	send := func(t *testing.T, c net.Conn, br *bufio.Reader, req string) {
		t.Helper()
		if _, err := io.WriteString(c, req); err != nil {
			t.Fatal(err)
		}
		resp, err := http.ReadResponse(br, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		if _, err := io.ReadAll(resp.Body); err != nil || resp.StatusCode != 200 {
			t.Fatalf("status %d, body read %v", resp.StatusCode, err)
		}
	}
	health := "GET /health HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n"
	body := chatBody(2)
	stream := fmt.Sprintf("POST /v1/chat/completions HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Type: application/json\r\nContent-Length: %d\r\n\r\n%s", len(body), body)

	for _, tlsOn := range []bool{true, false} {
		t.Run(fmt.Sprintf("tls=%t", tlsOn), func(t *testing.T) {
			addr := start(t, d, tlsOn)
			idle := dial(t, addr, tlsOn)
			if took, err := waitRead(idle, bufio.NewReader(idle), 20*d); timedOut(err) || err == nil || took < d-50*time.Millisecond || took > 2*d {
				t.Errorf("a connection with no request: read ended after %v with %v, want a close at %v", took, err, d)
			}

			used := dial(t, addr, tlsOn)
			br := bufio.NewReader(used)
			t0 := time.Now()
			send(t, used, br, stream)
			if took := time.Since(t0); took < d {
				t.Errorf("the stream took %v, want at least %v", took, d)
			}
			send(t, used, br, health)
			if took, err := waitRead(used, br, 3*d); !timedOut(err) {
				t.Errorf("a connection that carried requests: read ended after %v with %v, want the read's own timeout", took, err)
			}
			send(t, used, br, health)

			open := dial(t, start(t, 0, tlsOn), tlsOn)
			if took, err := waitRead(open, bufio.NewReader(open), 3*d); !timedOut(err) {
				t.Errorf("no close set: read ended after %v with %v, want the read's own timeout", took, err)
			}
		})
	}
}
