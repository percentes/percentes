package evidence

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/percentes/percentes/internal/config"
	"github.com/percentes/percentes/internal/loadgen"
	"github.com/percentes/percentes/internal/releasekey"
)

const (
	frameKey      = "tok-FRAMES-0123456789abcdef"
	frameUser     = "frames-user-0001"
	framePassword = "frames-pass-0002"
)

var caseIndex = regexp.MustCompile(`cs-\d+-(\d+) `)

// readFrames returns the frame store's records.
func readFrames(t *testing.T, path string) []FrameRecord {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var out []FrameRecord
	for _, m := range lines(t, b) {
		raw, _ := json.Marshal(m)
		var rec FrameRecord
		if err := json.Unmarshal(raw, &rec); err != nil {
			t.Fatal(err)
		}
		out = append(out, rec)
	}
	return out
}

// The frame store of a hosted run holds no bearer token and no base-URL
// credential, raw or decoded, whole or split across reads, in streamed
// frames or in a non-200 body.
func TestFrameStoreHoldsNoCredentials(t *testing.T) {
	var sawAuth atomic.Bool
	secrets := []string{frameKey, frameUser, framePassword}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		auth := req.Header.Get("Authorization")
		sawAuth.Store(auth == "Bearer "+frameKey)
		b, _ := io.ReadAll(req.Body)
		m := caseIndex.FindSubmatch(b)
		if m == nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		echo := auth + " " + frameUser + ":" + framePassword
		if string(m[1]) == "1" {
			w.WriteHeader(http.StatusUnauthorized)
			w.Write([]byte(`{"error":"bad key ` + echo + `"}`)) //nolint:errcheck
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		half := len(frameKey) / 2
		for _, part := range []string{
			`data: {"choices":[{"delta":{"content":"` + echo + `"}}]}` + "\n\n",
			`data: {"choices":[{"delta":{"content":"` + frameKey[:half],
			frameKey[half:] + `"}}]}` + "\n\n: " + frameUser[:5],
			frameUser[5:] + "\n\ndata: [DONE]\n\n",
		} {
			w.Write([]byte(part)) //nolint:errcheck
			w.(http.Flusher).Flush()
			time.Sleep(20 * time.Millisecond)
		}
	}))
	defer srv.Close()
	t.Setenv("PERCENTES_FRAMES_TEST_KEY", frameKey)
	cfg := hostedCfg(strings.Replace(srv.URL, "http://", "http://"+frameUser+":"+framePassword+"@", 1))
	cfg.Target.APIKeyEnv = "PERCENTES_FRAMES_TEST_KEY"

	res, err := loadgen.Run(context.Background(), cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !sawAuth.Load() {
		t.Fatal("server did not receive the bearer token; the test proves nothing")
	}
	path, err := WriteRunFrames(t.TempDir(), &cfg.Target, res)
	if err != nil {
		t.Fatal(err)
	}
	file, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	half := len(frameKey) / 2
	for _, s := range append(secrets, frameKey[:half], frameKey[half:], frameUser[5:]) {
		if bytes.Contains(file, []byte(s)) {
			t.Errorf("frame store carries %q", s)
		}
	}

	recs := readFrames(t, path)
	if len(recs) != len(res.Requests) || len(recs) != 3 {
		t.Fatalf("%d records for %d requests, want 3", len(recs), len(res.Requests))
	}
	for i, rec := range recs {
		var decoded []byte
		prev := res.Requests[i].DispatchNs
		for _, f := range rec.Frames {
			if f.Ns < prev {
				t.Errorf("request %d: frame at %d before %d", i, f.Ns, prev)
			}
			prev = f.Ns
			decoded = append(decoded, f.Raw()...)
		}
		if rec.ErrorBody != nil {
			decoded = append(decoded, rec.ErrorBody.Raw()...)
		}
		for _, s := range secrets {
			if bytes.Contains(decoded, []byte(s)) {
				t.Errorf("request %d: decoded bytes carry %q", i, s)
			}
		}
		masked := strings.Repeat("*", len(frameKey))
		switch i {
		case 1:
			if rec.Status != http.StatusUnauthorized || rec.Frames != nil || !strings.Contains(string(decoded), "bad key Bearer "+masked) {
				t.Errorf("request 1: status %d, %d frames, body %q", rec.Status, len(rec.Frames), decoded)
			}
		default:
			if rec.Status != http.StatusOK || len(rec.Frames) < 2 || rec.ErrorBody != nil ||
				strings.Count(string(decoded), masked) != 2 || !strings.HasSuffix(string(decoded), "data: [DONE]\n\n") {
				t.Errorf("request %d: status %d, %d frames, bytes %q", i, rec.Status, len(rec.Frames), decoded)
			}
		}
	}
}

// With no credential to mask, the frames are the body's bytes in order,
// bytes that are not UTF-8 included.
func TestFramesAreTheBodyBytes(t *testing.T) {
	parts := []string{
		`data: {"choices":[{"delta":{"content":"a"}}]}` + "\n\n",
		": \xff\xfe\n\n",
		`data: {"choices":[{"delta":{"content":"b"},"finish_reason":"stop"}]}` + "\n\ndata: [DONE]\n\n",
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		for _, p := range parts {
			w.Write([]byte(p)) //nolint:errcheck
			w.(http.Flusher).Flush()
			time.Sleep(20 * time.Millisecond)
		}
	}))
	defer srv.Close()

	cfg := hostedCfg(srv.URL)
	res, err := loadgen.Run(context.Background(), cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	path, err := WriteRunFrames(t.TempDir(), &cfg.Target, res)
	if err != nil {
		t.Fatal(err)
	}
	for i, rec := range readFrames(t, path) {
		var got []byte
		b64 := false
		for _, f := range rec.Frames {
			got = append(got, f.Raw()...)
			b64 = b64 || f.Base64 != nil
		}
		if string(got) != strings.Join(parts, "") || !b64 || rec.DroppedBytes != 0 {
			t.Errorf("request %d: %q (base64 frame %v, dropped %d)", i, got, b64, rec.DroppedBytes)
		}
	}
}

// A target whose retention keeps no model output has each 200 body's
// bytes counted and none kept, beside the withheld header values and a
// non-200 body; one with no retention, or protocol_period, keeps them.
func TestFrameStoreRetention(t *testing.T) {
	headers := map[string][]string{"X-Ratelimit-Limit-Tokens": {"limit-tokens-250000"}}
	res := &loadgen.Result{EpochWall: time.Date(2026, 10, 12, 9, 0, 0, 0, time.UTC), Requests: []loadgen.Request{
		{Index: 0, Status: http.StatusOK, RetainedHeaders: headers, FrameBytesDropped: 7,
			Frames: []loadgen.Frame{{Ns: 10, Data: []byte(`data: {"choices":[{"delta":{"content":"answer-qz31"}}]}` + "\n\n")}, {Ns: 20, Data: []byte("data: [DONE]\n\n")}}},
		{Index: 1, Status: http.StatusTooManyRequests, RetainedHeaders: headers, ErrorBody: []byte(`{"error":"slow down"}`)},
	}}
	body := int64(len(res.Requests[0].Frames[0].Data) + len(res.Requests[0].Frames[1].Data))
	for _, tc := range []struct {
		name      string
		retention *config.Retention
		keep      bool
	}{
		{"no retention", nil, true},
		{"protocol_period", &config.Retention{ModelOutput: config.RetainProtocolPeriod}, true},
		{"none", &config.Retention{ModelOutput: config.RetainNone}, false},
	} {
		path, err := WriteRunFrames(t.TempDir(), &config.Target{Retention: tc.retention}, res)
		if err != nil {
			t.Fatal(err)
		}
		b, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		recs := readFrames(t, path)
		if len(recs) != 2 {
			t.Fatalf("%s: %d records", tc.name, len(recs))
		}
		ok, refused := recs[0], recs[1]
		if tc.keep {
			if len(ok.Frames) != 2 || ok.DroppedBytes != 7 || !bytes.Contains(b, []byte("answer-qz31")) {
				t.Errorf("%s: %d frames, dropped %d", tc.name, len(ok.Frames), ok.DroppedBytes)
			}
		} else if ok.Frames != nil || ok.DroppedBytes != 7+body || bytes.Contains(b, []byte("answer-qz31")) {
			t.Errorf("%s: %d frames, dropped %d, want none and %d", tc.name, len(ok.Frames), ok.DroppedBytes, 7+body)
		}
		if ok.Status != http.StatusOK || !reflect.DeepEqual(ok.Headers, headers) || !reflect.DeepEqual(refused.Headers, headers) ||
			refused.ErrorBody == nil || string(refused.ErrorBody.Raw()) != `{"error":"slow down"}` || refused.DroppedBytes != 0 {
			t.Errorf("%s: records %+v %+v", tc.name, ok, refused)
		}
	}
}

// A retained header's values are in the frame store and not in the
// attempts file, which carries the stand-in for each value; a published
// header keeps its values in the attempts file.
func TestRetainedHeadersInTheFrameStoreOnly(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		h := w.Header()
		h.Set("X-Ratelimit-Limit-Tokens", "limit-tokens-250000")
		h.Set("X-Ratelimit-Remaining-Tokens", "remaining-249000")
		h.Set("Content-Type", "text/event-stream")
		w.Write([]byte(`data: {"choices":[{"delta":{"content":"a"}}]}` + "\n\ndata: [DONE]\n\n")) //nolint:errcheck
	}))
	defer srv.Close()
	cfg := hostedCfg(srv.URL)
	cfg.Target.ResponseHeaders = []string{"x-ratelimit-*"}
	cfg.Target.RetainedHeaders = []string{"x-ratelimit-limit-*"}

	res, err := loadgen.Run(context.Background(), cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	attemptsPath, err := WriteRun(dir, cfg, res, Options{})
	if err != nil {
		t.Fatal(err)
	}
	attempts, err := os.ReadFile(attemptsPath)
	if err != nil {
		t.Fatal(err)
	}
	framesPath, err := WriteRunFrames(t.TempDir(), &cfg.Target, res)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(attempts, []byte("limit-tokens")) {
		t.Errorf("attempts file carries a retained value:\n%s", attempts)
	}
	recs, err := ReadRecords(bytes.NewReader(attempts))
	if err != nil {
		t.Fatal(err)
	}
	frames := readFrames(t, framesPath)
	if len(recs) == 0 || len(frames) != len(recs) {
		t.Fatalf("%d attempts, %d frame records", len(recs), len(frames))
	}
	for i := range recs {
		published := map[string][]string{
			"X-Ratelimit-Limit-Tokens":     {config.RetainedHeaderValue},
			"X-Ratelimit-Remaining-Tokens": {"remaining-249000"},
		}
		kept := map[string][]string{"X-Ratelimit-Limit-Tokens": {"limit-tokens-250000"}}
		if !reflect.DeepEqual(recs[i].Headers, published) || !reflect.DeepEqual(frames[i].Headers, kept) {
			t.Errorf("request %d: attempts headers %v, frame store headers %v", i, recs[i].Headers, frames[i].Headers)
		}
	}
}

// On a target with a confidential limit, an in-band error's text is in
// the frame store and not in the attempts file, which carries its
// stand-in with the text's HMAC-SHA256 under the release key and neither
// its SHA-256 nor its length, and the attempts file is refused without
// the key; without such a limit the attempts file carries the text and
// the frame store does not.
func TestStreamErrorInTheFrameStoreOnly(t *testing.T) {
	const inBand = `{"type":"rate_limit_error","message":"300001 tokens per minute"}`
	res := &loadgen.Result{EpochWall: time.Date(2026, 10, 17, 8, 20, 0, 0, time.UTC), Requests: []loadgen.Request{
		{Index: 0, Outcome: loadgen.OutcomeErrored, ErrClass: loadgen.ErrMalformedStream, Status: 200, StreamError: inBand},
		{Index: 1, Outcome: loadgen.OutcomeCompleted, Status: 200},
	}}
	key, err := releasekey.New()
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256([]byte(inBand))
	confidential := confidentialCfg(t)
	if path, err := WriteRun(t.TempDir(), confidential, res, Options{}); path != "" || err == nil || !strings.Contains(err.Error(), "needs the release key") {
		t.Fatalf("no release key: %q, %v", path, err)
	}
	for _, tc := range []struct {
		name            string
		cfg             *config.Config
		published, kept string
		keyed           string
	}{
		{"confidential", confidential, `{"type":"rate_limit_error"}`, inBand, key.Sum([]byte(inBand))},
		{"public", releaseCfg(t), inBand, "", ""},
	} {
		attemptsPath, err := WriteRun(t.TempDir(), tc.cfg, res, Options{Key: key})
		if err != nil {
			t.Fatal(err)
		}
		attempts, err := os.ReadFile(attemptsPath)
		if err != nil {
			t.Fatal(err)
		}
		recs, err := ReadRecords(bytes.NewReader(attempts))
		if err != nil {
			t.Fatal(err)
		}
		framesPath, err := WriteRunFrames(t.TempDir(), &tc.cfg.Target, res)
		if err != nil {
			t.Fatal(err)
		}
		frames := readFrames(t, framesPath)
		if len(recs) != 2 || len(frames) != 2 {
			t.Fatalf("%s: %d attempts, %d frame records", tc.name, len(recs), len(frames))
		}
		if r := recs[0]; r.StreamError != tc.published || r.StreamErrorHMACSHA256 != tc.keyed || frames[0].StreamError != tc.kept {
			t.Errorf("%s: attempts %q %q, frame store %q", tc.name, r.StreamError, r.StreamErrorHMACSHA256, frames[0].StreamError)
		}
		if r := recs[1]; r.StreamError != "" || r.StreamErrorHMACSHA256 != "" || frames[1].StreamError != "" {
			t.Errorf("%s: no in-band error: attempts %+v, frame store %+v", tc.name, r, frames[1])
		}
		if tc.kept != "" && (bytes.Contains(attempts, []byte("300001")) || bytes.Contains(attempts, []byte(hex.EncodeToString(sum[:]))) || bytes.Contains(attempts, []byte("stream_error_bytes"))) {
			t.Errorf("%s: attempts file carries the withheld text, its SHA-256 or its length:\n%s", tc.name, attempts)
		}
	}
}

// The store is never written inside the instrument's source tree, and
// never over an existing file; the file is readable by its owner only.
func TestFrameStorePlacement(t *testing.T) {
	res := &loadgen.Result{EpochWall: time.Date(2026, 10, 6, 20, 0, 0, 0, time.UTC), Requests: []loadgen.Request{{Index: 0}}}

	wd, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	inRepo := filepath.Join(wd, "frames-must-not-exist")
	t.Cleanup(func() { os.RemoveAll(inRepo) })
	if _, err := WriteRunFrames(inRepo, &config.Target{}, res); err == nil {
		t.Errorf("frame store written inside the repository at %s", inRepo)
	}

	tree := t.TempDir()
	if err := os.WriteFile(filepath.Join(tree, "go.mod"), []byte("// clone\nmodule github.com/percentes/percentes\n\ngo 1.21\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := WriteRunFrames(filepath.Join(tree, "a", "b"), &config.Target{}, res); err == nil {
		t.Error("frame store written inside a source tree")
	}
	if _, err := os.Stat(filepath.Join(tree, "a")); !os.IsNotExist(err) {
		t.Errorf("refused store left %s/a behind: %v", tree, err)
	}
	if err := CheckFramesRoot(""); err == nil {
		t.Error("empty frame store directory accepted")
	}

	other := t.TempDir()
	if err := os.WriteFile(filepath.Join(other, "go.mod"), []byte("module example.com/estate\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	path, err := WriteRunFrames(filepath.Join(other, "frames"), &config.Target{}, res)
	if err != nil {
		t.Fatal(err)
	}
	if want := filepath.Join(other, "frames", "20261006T200000.000000000Z", FramesFile); path != want {
		t.Errorf("path %s, want %s", path, want)
	}
	if fi, err := os.Stat(path); err != nil {
		t.Fatal(err)
	} else if fi.Mode().Perm() != 0o600 {
		t.Errorf("file mode %v, want 0600", fi.Mode().Perm())
	}
	if b, _ := os.ReadFile(path); string(b) != `{"index":0}`+"\n" {
		t.Errorf("file %q", b)
	}
	if _, err := WriteRunFrames(filepath.Join(other, "frames"), &config.Target{}, res); err == nil {
		t.Error("existing frame store overwritten")
	}
}

// A non-200 body's error type, code and status string reach the attempts
// file, with the connection and write times, and read back; on a target
// with a confidential limit the attempts file keeps the type alone and the
// frame store the code and status string.
func TestErrorFieldsAndWriteTimes(t *testing.T) {
	res := &loadgen.Result{EpochWall: time.Date(2026, 10, 17, 8, 20, 0, 0, time.UTC), Requests: []loadgen.Request{
		{Index: 0, DispatchNs: 10, ConnAcquiredNs: 15, WroteRequestNs: 21, Outcome: loadgen.OutcomeErrored, ErrClass: loadgen.ErrStatus429, Status: 429,
			ErrorBody: []byte(`{"error":{"code":429,"status":"RESOURCE_EXHAUSTED"}}`), ErrorType: "rate_limit_error", ErrorCode: "429", ErrorStatus: "RESOURCE_EXHAUSTED"},
		{Index: 1, DispatchNs: 30, Outcome: loadgen.OutcomeErrored, ErrClass: loadgen.ErrConnect},
	}}
	key, err := releasekey.New()
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name                 string
		cfg                  *config.Config
		code, status         string
		keptCode, keptStatus string
	}{
		{"public", releaseCfg(t), "429", "RESOURCE_EXHAUSTED", "", ""},
		{"confidential", confidentialCfg(t), "", "", "429", "RESOURCE_EXHAUSTED"},
	} {
		path, err := WriteRun(t.TempDir(), tc.cfg, res, Options{Key: key})
		if err != nil {
			t.Fatal(err)
		}
		b, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		recs, err := ReadRecords(bytes.NewReader(b))
		if err != nil {
			t.Fatal(err)
		}
		framesPath, err := WriteRunFrames(t.TempDir(), &tc.cfg.Target, res)
		if err != nil {
			t.Fatal(err)
		}
		frames := readFrames(t, framesPath)
		r := recs[0]
		if r.ErrorType != "rate_limit_error" || r.ErrorCode != tc.code || r.ErrorStatus != tc.status || frames[0].ErrorCode != tc.keptCode || frames[0].ErrorStatus != tc.keptStatus {
			t.Errorf("%s: attempts %q %q %q, frame store %q %q", tc.name, r.ErrorType, r.ErrorCode, r.ErrorStatus, frames[0].ErrorCode, frames[0].ErrorStatus)
		}
		if q := r.Request(); q.ConnAcquiredNs != 15 || q.WroteRequestNs != 21 || q.ErrorType != r.ErrorType || q.ErrorCode != r.ErrorCode {
			t.Errorf("%s: read back %+v", tc.name, q)
		}
		if bytes.Contains(b, []byte(`"conn_acquired_ns":0`)) || bytes.Contains(b, []byte(`"wrote_request_ns":0`)) || recs[1].ConnAcquiredNs != 0 || recs[1].WroteRequestNs != 0 {
			t.Errorf("%s: a time that did not happen is written:\n%s", tc.name, b)
		}
	}
}

// The check refuses a release attempt whose shape or ceiling is not the
// configuration's, and connection and write times out of order with the
// dispatch; an attempt on a connection opened ahead that is also reused
// or whose set-up times are out of order with the acquisition, and
// set-up times on any other attempt; a cell record whose shape or
// account group is not the configuration's; and billing refusals in a
// cell the route did not stop.
func TestRecordAndGroupProblems(t *testing.T) {
	cfg := releaseCfg(t)
	ok := Record{Index: 0, Shape: config.ShapeS, CeilingTokens: 512, DispatchNs: 10, ConnAcquiredNs: 12, WroteRequestNs: 13}
	ahead := func(start, end int64) Record {
		r := ok
		r.ConnAhead, r.ConnSetupStartNs, r.ConnSetupEndNs = true, start, end
		return r
	}
	if p := recordProblems(cfg, []Record{ok, {Index: 1, Shape: config.ShapeS, CeilingTokens: 512}, ahead(-900, -400), ahead(3, 12), ahead(0, 0), ahead(-5, 0)}); p != nil {
		t.Fatalf("problems %q", p)
	}
	for _, tc := range []struct {
		name string
		edit func(*Record)
		want string
	}{
		{"shape", func(r *Record) { r.Shape = config.ShapeR }, `attempt 0 is shape "R" at 512`},
		{"ceiling", func(r *Record) { r.CeilingTokens = 1024 }, `attempt 0 is shape "S" at 1024`},
		{"connection before dispatch", func(r *Record) { r.ConnAcquiredNs = 9 }, "acquired its connection at 9 ns, before its dispatch at 10 ns"},
		{"connection never dispatched", func(r *Record) { r.DispatchNs = 0 }, "before its dispatch at 0 ns"},
		{"written before the connection", func(r *Record) { r.WroteRequestNs = 11 }, "was written at 11 ns, before its connection at 12 ns"},
		{"written with no connection", func(r *Record) { r.ConnAcquiredNs = 0 }, "was written at 13 ns, before its connection at 0 ns"},
		{"set-up times with no connection opened ahead", func(r *Record) { r.ConnSetupStartNs, r.ConnSetupEndNs = -900, -400 }, "attempt 0 has set-up times and no connection opened ahead"},
		{"a set-up end with no connection opened ahead", func(r *Record) { r.ConnSetupEndNs = 11 }, "attempt 0 has set-up times and no connection opened ahead"},
		{"opened ahead and reused", func(r *Record) { *r = ahead(-900, -400); r.ConnReused = true }, "attempt 0 is on a connection both opened ahead and reused"},
		{"set-up ended before it started", func(r *Record) { *r = ahead(-400, -900) }, "has a connection set-up that ended at -900 ns, before its start at -400 ns"},
		{"acquired before the set-up ended", func(r *Record) { *r = ahead(3, 13) }, "acquired its connection at 12 ns, before its set-up ended at 13 ns"},
		{"opened ahead with no connection time", func(r *Record) { *r = ahead(-900, -400); r.ConnAcquiredNs, r.WroteRequestNs = 0, 0 }, "attempt 0 is on a connection opened ahead with no connection time"},
	} {
		r := ok
		tc.edit(&r)
		if p := recordProblems(cfg, []Record{r}); len(p) != 1 || !strings.Contains(p[0], tc.want) {
			t.Errorf("%s: %q, want %q", tc.name, p, tc.want)
		}
	}
	c := releaseCell(cfg)
	if p := c.groupProblems(cfg); p != nil {
		t.Fatalf("problems %q", p)
	}
	c.Shape, c.AccountGroup = "", "azure"
	if p := c.groupProblems(cfg); len(p) != 2 || p[0] != `shape "", the configuration's "S"` || p[1] != `account_group "azure", the configuration's "groq"` {
		t.Errorf("problems %q", p)
	}
	c = releaseCell(cfg)
	c.BillingRefusals = 1
	if err := c.checkLabel(true, nil, nil, 0); err == nil || !strings.Contains(err.Error(), "1 billing refusals in a counted cell") {
		t.Errorf("a counted cell with a billing refusal: %v", err)
	}
}
