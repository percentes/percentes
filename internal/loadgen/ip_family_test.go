package loadgen

import (
	"context"
	"crypto/x509"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

// familyServers serves "4" on 127.0.0.1:port and "6" on [::1]:port, the
// same port, so a request to localhost:port says which family it dialed.
// With useTLS both serve HTTPS under httptest's certificate, which the
// returned roots verify for the name example.com.
func familyServers(t *testing.T, useTLS bool) (string, *x509.CertPool) {
	t.Helper()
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
	var roots *x509.CertPool
	for _, s := range []struct {
		l    net.Listener
		body string
	}{{l4, "4"}, {l6, "6"}} {
		s := s
		srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { io.WriteString(w, s.body) })) //nolint:errcheck
		srv.Listener.Close()
		srv.Listener = s.l
		if useTLS {
			srv.StartTLS()
			roots = x509.NewCertPool()
			roots.AddCert(srv.Certificate())
		} else {
			srv.Start()
		}
		t.Cleanup(srv.Close)
	}
	return fmt.Sprintf("localhost:%d", port), roots
}

// needBoth skips unless the host resolves localhost to both ::1 and
// 127.0.0.1, as macOS does.
func needBoth(t *testing.T) {
	t.Helper()
	addrs, err := net.DefaultResolver.LookupIPAddr(context.Background(), "localhost")
	if err != nil {
		t.Skip(err)
	}
	var v4, v6 bool
	for _, a := range addrs {
		v4, v6 = v4 || a.IP.To4() != nil, v6 || a.IP.To4() == nil
	}
	if !v4 || !v6 {
		t.Skipf("localhost resolves to %v here, not to both families", addrs)
	}
}

// dialedFamily gets url through NewTransport with family and returns the
// body, or the error text.
func dialedFamily(t *testing.T, family int, url string, roots *x509.CertPool) (string, string) {
	t.Helper()
	tr := NewTransport(1, roots, family)
	if roots != nil {
		tr.TLSClientConfig.ServerName = "example.com"
	}
	defer tr.CloseIdleConnections()
	resp, err := (&http.Client{Transport: tr}).Get(url)
	if err != nil {
		return "", err.Error()
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return string(b), ""
}

func TestIPFamilyDialsOnlyThatFamily(t *testing.T) {
	needBoth(t)
	for _, scheme := range []string{"http", "https"} {
		hostport, roots := familyServers(t, scheme == "https")
		for _, c := range []struct {
			family int
			want   string
		}{{4, "4"}, {6, "6"}} {
			got, errText := dialedFamily(t, c.family, scheme+"://"+hostport+"/", roots)
			if errText != "" || got != c.want {
				t.Errorf("%s, ip_family %d: served by family %q (error %q), want %q", scheme, c.family, got, errText, c.want)
			}
		}
		if got, errText := dialedFamily(t, 0, scheme+"://"+hostport+"/", roots); errText != "" || (got != "4" && got != "6") {
			t.Errorf("%s, ip_family 0: served by family %q (error %q)", scheme, got, errText)
		}
	}
}

// Against an address of one family, a transport of the other family
// refuses to dial, on plain and TLS connections; 0 dials either.
func TestIPFamilyRefusesTheOtherFamily(t *testing.T) {
	for _, listen := range []struct {
		network, addr string
		same, other   int
	}{{"tcp4", "127.0.0.1:0", 4, 6}, {"tcp6", "[::1]:0", 6, 4}} {
		for _, useTLS := range []bool{false, true} {
			l, err := net.Listen(listen.network, listen.addr)
			if err != nil {
				t.Skip(err)
			}
			srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { io.WriteString(w, "ok") })) //nolint:errcheck
			srv.Listener.Close()
			srv.Listener = l
			var roots *x509.CertPool
			scheme := "http"
			if useTLS {
				srv.StartTLS()
				roots = x509.NewCertPool()
				roots.AddCert(srv.Certificate())
				scheme = "https"
			} else {
				srv.Start()
			}
			url := scheme + "://" + l.Addr().String() + "/"
			for _, family := range []int{0, listen.same} {
				if got, errText := dialedFamily(t, family, url, roots); errText != "" || got != "ok" {
					t.Errorf("ip_family %d against %s: %q, error %q", family, url, got, errText)
				}
			}
			if _, errText := dialedFamily(t, listen.other, url, roots); !strings.Contains(errText, "no suitable address") {
				t.Errorf("ip_family %d against %s: error %q, want no suitable address", listen.other, url, errText)
			}
			srv.Close()
		}
	}
}

// Run dials the configuration's target.ip_family: a target that listens
// on ::1 alone gets no request from a family 4 run.
func TestRunDialsTheTargetFamily(t *testing.T) {
	l, err := net.Listen("tcp6", "[::1]:0")
	if err != nil {
		t.Skip(err)
	}
	var hits atomic.Int64
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.Header().Set("Content-Type", "text/event-stream")
		w.Write([]byte(completeStream)) //nolint:errcheck
	}))
	srv.Listener.Close()
	srv.Listener = l
	srv.Start()
	t.Cleanup(srv.Close)
	for _, c := range []struct {
		family int
		want   Outcome
		hits   int64
	}{{4, OutcomeErrored, 0}, {6, OutcomeCompleted, 5}, {0, OutcomeCompleted, 5}} {
		hits.Store(0)
		cfg := pilotRunCfg(srv.URL, 0.5)
		cfg.Target.IPFamily = c.family
		res, err := Run(context.Background(), cfg, nil)
		if err != nil {
			t.Fatal(err)
		}
		if len(res.Requests) != 5 || hits.Load() != c.hits {
			t.Errorf("ip_family %d: %d requests, %d reached the server, want 5 and %d", c.family, len(res.Requests), hits.Load(), c.hits)
		}
		for i := range res.Requests {
			if r := &res.Requests[i]; r.Outcome != c.want {
				t.Errorf("ip_family %d: request %d: %v/%q, want %v", c.family, r.Index, r.Outcome, r.ErrClass, c.want)
			}
		}
	}
}

func TestFamilyNetwork(t *testing.T) {
	for _, c := range []struct {
		network string
		family  int
		want    string
	}{{"tcp", 0, "tcp"}, {"tcp", 4, "tcp4"}, {"tcp", 6, "tcp6"}, {"tcp4", 6, "tcp4"}, {"unix", 4, "unix"}} {
		if got := familyNetwork(c.network, c.family); got != c.want {
			t.Errorf("familyNetwork(%q, %d) = %q, want %q", c.network, c.family, got, c.want)
		}
	}
}
