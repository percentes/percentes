package main

import (
	"bytes"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/percentes/percentes/internal/mock"
)

// proxyTo returns a reverse proxy to u's host that edits each response
// with modify where set. It reads each request body into memory first: the
// server closes a request body at the response's first flush, and a
// transport still reading it then drops its connection to the mock.
func proxyTo(u *url.URL, modify func(*http.Response) error) http.Handler {
	return proxyVia(u, nil, modify)
}

// proxyVia is proxyTo over rt, or the default transport where rt is nil.
func proxyVia(u *url.URL, rt http.RoundTripper, modify func(*http.Response) error) http.Handler {
	rp := httputil.NewSingleHostReverseProxy(&url.URL{Scheme: u.Scheme, Host: u.Host})
	rp.FlushInterval = -1
	rp.Transport = rt
	rp.ModifyResponse = modify
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		r.Body = io.NopCloser(bytes.NewReader(b))
		rp.ServeHTTP(w, r)
	})
}

// heldTransport sends each request with a body that holds its read past
// the last body byte until release closes or 10 s pass, and keeps the
// error that read returns.
type heldTransport struct {
	release <-chan struct{}
	done    chan struct{}
	once    sync.Once
	mu      sync.Mutex
	err     error
}

func (h *heldTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	out := *req
	if req.Body != nil && req.ContentLength > 0 {
		out.Body = &heldBody{ReadCloser: req.Body, h: h, left: req.ContentLength}
	}
	return http.DefaultTransport.RoundTrip(&out)
}

type heldBody struct {
	io.ReadCloser
	h    *heldTransport
	left int64
}

func (b *heldBody) Read(p []byte) (int, error) {
	if b.left > 0 {
		n, err := b.ReadCloser.Read(p)
		b.left -= int64(n)
		return n, err
	}
	select {
	case <-b.h.release:
	case <-time.After(10 * time.Second):
	}
	n, err := b.ReadCloser.Read(p)
	b.h.once.Do(func() {
		b.h.mu.Lock()
		b.h.err = err
		b.h.mu.Unlock()
		close(b.h.done)
	})
	return n, err
}

// flushSignal closes done at the first flush of the response.
type flushSignal struct {
	http.ResponseWriter
	once sync.Once
	done chan struct{}
}

func (f *flushSignal) Flush() {
	http.NewResponseController(f.ResponseWriter).Flush() //nolint:errcheck
	f.once.Do(func() { close(f.done) })
}

// The proxy hands the transport a body that stays readable after the
// response's first flush: the transport's read past the last body byte,
// held until that flush, reaches the end of the body.
func TestProxyBodyOutlivesFlush(t *testing.T) {
	endpoint := startMock(t, mock.Shape{Key: testKey, Answer: "The customer was billed twice."})
	u, err := url.Parse(endpoint)
	if err != nil {
		t.Fatal(err)
	}
	flushed := make(chan struct{})
	held := &heldTransport{release: flushed, done: make(chan struct{})}
	proxy := proxyVia(u, held, nil)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		proxy.ServeHTTP(&flushSignal{ResponseWriter: w, done: flushed}, r)
	}))
	t.Cleanup(srv.Close)
	req, err := http.NewRequest(http.MethodPost, srv.URL+u.Path, strings.NewReader(`{"stream":true,"max_completion_tokens":8,"messages":[{"role":"user","content":"hello"}]}`))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+testKey)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	body, err := io.ReadAll(resp.Body)
	resp.Body.Close()
	if err != nil || resp.StatusCode != http.StatusOK || !strings.Contains(string(body), "[DONE]") {
		t.Fatalf("response: %d, %v\n%s", resp.StatusCode, err, body)
	}
	select {
	case <-held.done:
	case <-time.After(10 * time.Second):
		t.Fatal("the transport made no read past the last body byte")
	}
	held.mu.Lock()
	defer held.mu.Unlock()
	if held.err != io.EOF {
		t.Fatalf("read past the last body byte after the first flush: %v, want %v", held.err, io.EOF)
	}
}

// No test file but this one imports net/http/httputil.
func TestProxyOnlyBuiltByProxyTo(t *testing.T) {
	files, err := filepath.Glob("*_test.go")
	if err != nil || len(files) == 0 {
		t.Fatalf("test files: %v, %v", files, err)
	}
	for _, f := range files {
		if f == "proxy_test.go" {
			continue
		}
		b, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		if strings.Contains(string(b), `"net/http/httputil"`) {
			t.Errorf("%s imports net/http/httputil: only proxy_test.go may, so that reverse proxies come from proxyTo", f)
		}
	}
}
