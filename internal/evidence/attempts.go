// Package evidence writes a run's per-attempt records and its raw-frame
// store (SPEC-HOSTED §9): JSON Lines files, one JSON object per scheduled
// request, in index order, for every run that reached load generation,
// including a run that failed a run-level check. It also records the
// client clock offset read at run start, the endpoint status at run start
// and end, and the run manifest.
package evidence

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"slices"

	"github.com/percentes/percentes/internal/config"
	"github.com/percentes/percentes/internal/loadgen"
	"github.com/percentes/percentes/internal/probe"
	"github.com/percentes/percentes/internal/releasekey"
	"github.com/percentes/percentes/internal/score"
)

// AttemptsFile is the per-attempt file's name in a run's output
// directory.
const AttemptsFile = "attempts.jsonl"

// Record is one scheduled request. Times are nanosecond offsets from the
// run epoch on the monotonic clock; zero means it never happened, so a
// record with dispatch_ns 0 and no outcome was never sent.
type Record struct {
	Index      int64           `json:"index"`
	IntendedNs int64           `json:"intended_ns"`
	DispatchNs int64           `json:"dispatch_ns"`
	FirstTokNs int64           `json:"first_token_ns"`
	DoneNs     int64           `json:"done_ns"`
	Outcome    loadgen.Outcome `json:"outcome"`
	ErrClass   string          `json:"err_class,omitempty"`
	// BillingRefusal marks a release response the target documents as its
	// spend-limit or exhausted-balance refusal (target.billing_refusals),
	// by its status and body or by a 200 stream's in-band error.
	BillingRefusal bool `json:"billing_refusal,omitempty"`
	// Shape and CeilingTokens are a release request's shape and output
	// ceiling, Step its 1-based ladder step and Warmup whether it was sent
	// in the warm-up (SPEC-HOSTED HA3 point 15). InTime and Late split its
	// completions at the deadline.
	Shape         string `json:"shape,omitempty"`
	CeilingTokens int    `json:"ceiling_tokens,omitempty"`
	Step          int    `json:"step,omitempty"`
	Warmup        bool   `json:"warmup,omitempty"`
	InTime        bool   `json:"in_time,omitempty"`
	Late          bool   `json:"late,omitempty"`
	// Protocol and Status are absent when no response arrived.
	Protocol string `json:"protocol,omitempty"`
	Status   int    `json:"status,omitempty"`
	// RetryAfter is the first Retry-After value among Headers, the
	// response headers target.response_headers allows, each value of a
	// header target.retained_headers names replaced by
	// config.RetainedHeaderValue.
	RetryAfter string              `json:"retry_after,omitempty"`
	Headers    map[string][]string `json:"headers,omitempty"`
	ErrText    string              `json:"err_text,omitempty"`
	PeerAddr   string              `json:"peer_addr,omitempty"`
	ConnReused bool                `json:"conn_reused,omitempty"`
	// ConnAhead says the request's connection was opened ahead and taken
	// for it (SPEC-HOSTED HA5). ConnSetupStartNs and ConnSetupEndNs are
	// when that connection's set-up began and ended, negative before the
	// run epoch.
	ConnAhead        bool  `json:"conn_ahead,omitempty"`
	ConnSetupStartNs int64 `json:"conn_setup_start_ns,omitempty"`
	ConnSetupEndNs   int64 `json:"conn_setup_end_ns,omitempty"`
	// ConnAcquiredNs and WroteRequestNs are when the request's connection
	// was acquired and the request written in full; absent where it did
	// not happen, never zero.
	ConnAcquiredNs int64 `json:"conn_acquired_ns,omitempty"`
	WroteRequestNs int64 `json:"wrote_request_ns,omitempty"`
	// WriteDenied marks a dispatch the release write limit refused before
	// its first byte; it sent nothing.
	WriteDenied bool `json:"write_denied,omitempty"`
	// ErrorType, ErrorCode and ErrorStatus are the type, code and status
	// string of a non-200 body's error object as received; on a target
	// with a confidential limit only the type is kept here, and the frame
	// store keeps the rest.
	ErrorType   string `json:"error_type,omitempty"`
	ErrorCode   string `json:"error_code,omitempty"`
	ErrorStatus string `json:"error_status,omitempty"`
	// ContentEvents counts chunks carrying visible content.
	ContentEvents int `json:"content_events"`
	// CompletionTokens is present only when the stream carried a usage
	// object with a completion count.
	CompletionTokens *int `json:"completion_tokens,omitempty"`
	// ReasoningTokens is a release record's count (loadgen.TokenCount)
	// under a key named reasoning_tokens at any depth of Usage; absent
	// when there is none or two disagree.
	ReasoningTokens   *int            `json:"reasoning_tokens,omitempty"`
	Usage             json.RawMessage `json:"usage,omitempty"`
	FinishReason      string          `json:"finish_reason,omitempty"`
	ReportedModel     string          `json:"reported_model,omitempty"`
	ModelMismatch     []string        `json:"model_mismatch,omitempty"`
	SystemFingerprint string          `json:"system_fingerprint,omitempty"`
	// StreamError is the first in-band error object. On a target with a
	// confidential limit it is config.RetainedError's stand-in, with the
	// text's HMAC-SHA256 under the release key; the frame store keeps the
	// text.
	StreamError           string `json:"stream_error,omitempty"`
	StreamErrorHMACSHA256 string `json:"stream_error_hmac_sha256,omitempty"`
	UnknownEvents         int    `json:"unknown_events,omitempty"`
	// Answer is the visible content, present for hosted targets outside
	// the release profile; a release keeps it in the frame store only.
	// Reasoning text is never recorded here.
	Answer           *string `json:"answer,omitempty"`
	Reasoning        bool    `json:"reasoning"`
	ReasoningChunks  int     `json:"reasoning_chunks,omitempty"`
	FirstReasoningNs int64   `json:"first_reasoning_ns,omitempty"`
	// Refusal says whether the stream carried text at a refusal path the
	// target's response shape names, and RefusalBytes is that text's
	// length; Refusal is absent when the shape names none. The text is
	// never recorded here.
	Refusal      *bool `json:"refusal,omitempty"`
	RefusalBytes int   `json:"refusal_bytes,omitempty"`
	// Score is the scorer's output for an attempt with an expected label.
	Score *Score `json:"score,omitempty"`
	// RunFailures are the run's invalid reasons, repeated on every record
	// of the run.
	RunFailures []string `json:"run_failures,omitempty"`
}

// Score is one attempt's task outcome. Error is set, and Class empty,
// when the scorer refused the attempt.
type Score struct {
	Expected string       `json:"expected"`
	Class    score.Class  `json:"class,omitempty"`
	Route    string       `json:"route,omitempty"`
	Reason   score.Reason `json:"reason,omitempty"`
	Late     bool         `json:"late,omitempty"`
	Error    string       `json:"error,omitempty"`
}

// Scoring scores the attempts that have an expected label.
type Scoring struct {
	Scorer *score.Scorer
	// Expected is the frozen label by request index; an index past its
	// end, or with an empty label, is not scored.
	Expected []string
}

// Options carries what a run's records hold beyond its requests. Key is
// the release key, under which a target with a confidential limit hashes
// each in-band error text it withholds; WriteRun requires it there.
type Options struct {
	Scoring     *Scoring
	RunFailures []string
	Key         *releasekey.Key
}

// Records returns one record per request of res, in index order.
func Records(cfg *config.Config, res *loadgen.Result, opt Options) []Record {
	out := make([]Record, len(res.Requests))
	for i := range res.Requests {
		r := &res.Requests[i]
		out[i] = record(r, cfg, opt.Key)
		rec := &out[i]
		if len(opt.RunFailures) > 0 {
			rec.RunFailures = opt.RunFailures
		}
		if s := opt.Scoring; s != nil && rec.Index >= 0 && rec.Index < int64(len(s.Expected)) && s.Expected[rec.Index] != "" {
			a := rec.Attempt(s.Expected[rec.Index])
			a.Answer, a.Refusal = r.Content, r.Refusal
			rec.Score = scoreOf(s.Scorer, a)
		}
	}
	return out
}

func record(r *loadgen.Request, cfg *config.Config, key *releasekey.Key) Record {
	rec := Record{
		Index:             r.Index,
		IntendedNs:        r.IntendedNs,
		DispatchNs:        r.DispatchNs,
		FirstTokNs:        r.FirstTokNs,
		DoneNs:            r.DoneNs,
		Outcome:           r.Outcome,
		ErrClass:          r.ErrClass,
		Step:              r.Step,
		Warmup:            r.Warmup,
		Late:              r.Late,
		Protocol:          r.Proto,
		Status:            r.Status,
		RetryAfter:        http.Header(r.Headers).Get("Retry-After"),
		Headers:           r.Headers,
		ErrText:           r.ErrText,
		PeerAddr:          r.PeerAddr,
		ConnReused:        r.ConnReused,
		ConnAhead:         r.ConnAhead,
		ConnSetupStartNs:  r.ConnSetupStartNs,
		ConnSetupEndNs:    r.ConnSetupEndNs,
		ConnAcquiredNs:    r.ConnAcquiredNs,
		WroteRequestNs:    r.WroteRequestNs,
		WriteDenied:       r.WriteDenied,
		ErrorType:         r.ErrorType,
		ErrorCode:         r.ErrorCode,
		ErrorStatus:       r.ErrorStatus,
		ContentEvents:     r.Tokens,
		Usage:             r.Usage,
		FinishReason:      r.FinishReason,
		ReportedModel:     r.ReportedModel,
		ModelMismatch:     r.ModelMismatch,
		SystemFingerprint: r.SystemFingerprint,
		StreamError:       r.StreamError,
		UnknownEvents:     r.UnknownEvents,
		Reasoning:         r.ReasoningChunks > 0,
		ReasoningChunks:   r.ReasoningChunks,
		FirstReasoningNs:  r.FirstReasoningNs,
	}
	if r.StreamError != "" && cfg.Target.Confidential() {
		rec.StreamError = config.RetainedError(r.StreamError)
		if key != nil {
			rec.StreamErrorHMACSHA256 = key.Sum([]byte(r.StreamError))
		}
	}
	if cfg.Target.Confidential() {
		rec.ErrorCode, rec.ErrorStatus = "", ""
	}
	if len(cfg.Target.Shape().Refusal) > 0 {
		refused := r.RefusalBytes > 0
		rec.Refusal, rec.RefusalBytes = &refused, r.RefusalBytes
	}
	if r.UsageSeen {
		n := r.CompletionTokens
		rec.CompletionTokens = &n
	}
	if cfg.Profile == config.ProfileRelease && cfg.Release != nil {
		rec.Shape, rec.CeilingTokens = cfg.Release.Shape.Name, cfg.Release.Shape.CeilingTokens
		rec.BillingRefusal = probe.BillingReason(&cfg.Target, r.Status, r.ErrorBody) != "" || probe.InBandBilling(&cfg.Target, r.Status, r.StreamError) != ""
		rec.InTime = r.Outcome == loadgen.OutcomeCompleted && !r.Late
		rec.ReasoningTokens = reasoningTokens(r.Usage)
		return rec
	}
	if cfg.Target.Hosted {
		a := r.Content
		rec.Answer = &a
	}
	return rec
}

// reasoningTokens is the count (loadgen.TokenCount) under a key named
// reasoning_tokens at any depth of usage, or nil when there is none or
// two disagree.
func reasoningTokens(usage json.RawMessage) *int {
	var v any
	dec := json.NewDecoder(bytes.NewReader(usage))
	dec.UseNumber()
	if len(usage) == 0 || dec.Decode(&v) != nil {
		return nil
	}
	var found []int
	var walk func(any)
	walk = func(v any) {
		switch t := v.(type) {
		case map[string]any:
			for k, e := range t {
				if n, ok := e.(json.Number); ok && k == "reasoning_tokens" {
					if i, ok := loadgen.TokenCount(json.RawMessage(n)); ok {
						found = append(found, i)
					}
				}
				walk(e)
			}
		case []any:
			for _, e := range t {
				walk(e)
			}
		}
	}
	walk(v)
	if len(found) == 0 || slices.Min(found) != slices.Max(found) {
		return nil
	}
	n := found[0]
	return &n
}

// Attempt is what the scorer reads from rec. The stream ended when it
// completed, or reached [DONE] with no visible content (empty_stream).
// The refusal text, which rec does not carry, and the incompatible flag
// are left unset.
func (rec *Record) Attempt(expected string) score.Attempt {
	a := score.Attempt{
		Expected:     expected,
		IntendedNs:   rec.IntendedNs,
		Ended:        rec.Outcome == loadgen.OutcomeCompleted || rec.Outcome == loadgen.OutcomeErrored && rec.ErrClass == loadgen.ErrEmptyStream,
		EndNs:        rec.DoneNs,
		FinishReason: rec.FinishReason,
	}
	if rec.Answer != nil {
		a.Answer = *rec.Answer
	}
	return a
}

func scoreOf(s *score.Scorer, a score.Attempt) *Score {
	out := &Score{Expected: a.Expected}
	if s == nil {
		out.Error = "evidence: no scorer"
		return out
	}
	v, err := s.Score(a)
	if err != nil {
		out.Error = err.Error()
		return out
	}
	out.Class, out.Route, out.Reason, out.Late = v.Class, v.Route, v.Reason, v.Late
	return out
}

// Request is the request rec records. The fields the per-attempt record
// does not carry are zero: inter-token gaps, replica, reasoning and
// refusal text, the non-200 body, the frames, a release request's answer
// and, on a target with a confidential limit, the error code and status
// string. A withheld in-band error is its stand-in.
func (rec *Record) Request() loadgen.Request {
	r := loadgen.Request{
		Index:             rec.Index,
		IntendedNs:        rec.IntendedNs,
		DispatchNs:        rec.DispatchNs,
		FirstTokNs:        rec.FirstTokNs,
		DoneNs:            rec.DoneNs,
		Outcome:           rec.Outcome,
		ErrClass:          rec.ErrClass,
		Tokens:            rec.ContentEvents,
		Step:              rec.Step,
		Warmup:            rec.Warmup,
		Late:              rec.Late,
		Usage:             rec.Usage,
		FinishReason:      rec.FinishReason,
		ReportedModel:     rec.ReportedModel,
		SystemFingerprint: rec.SystemFingerprint,
		ModelMismatch:     rec.ModelMismatch,
		StreamError:       rec.StreamError,
		ReasoningChunks:   rec.ReasoningChunks,
		FirstReasoningNs:  rec.FirstReasoningNs,
		RefusalBytes:      rec.RefusalBytes,
		UnknownEvents:     rec.UnknownEvents,
		Proto:             rec.Protocol,
		Status:            rec.Status,
		Headers:           rec.Headers,
		PeerAddr:          rec.PeerAddr,
		ConnReused:        rec.ConnReused,
		ConnAhead:         rec.ConnAhead,
		ConnSetupStartNs:  rec.ConnSetupStartNs,
		ConnSetupEndNs:    rec.ConnSetupEndNs,
		ConnAcquiredNs:    rec.ConnAcquiredNs,
		WroteRequestNs:    rec.WroteRequestNs,
		WriteDenied:       rec.WriteDenied,
		ErrText:           rec.ErrText,
		ErrorType:         rec.ErrorType,
		ErrorCode:         rec.ErrorCode,
		ErrorStatus:       rec.ErrorStatus,
	}
	if rec.CompletionTokens != nil {
		r.CompletionTokens, r.UsageSeen = *rec.CompletionTokens, true
	}
	if rec.Answer != nil {
		r.Content = *rec.Answer
	}
	return r
}

// ReadRecords reads a per-attempt file: one record per line, in index
// order from 0, with no field Record does not define.
func ReadRecords(r io.Reader) ([]Record, error) {
	var out []Record
	sc := bufio.NewScanner(r)
	sc.Buffer(nil, recordLineLimit)
	for sc.Scan() {
		dec := json.NewDecoder(bytes.NewReader(sc.Bytes()))
		dec.DisallowUnknownFields()
		var rec Record
		if err := dec.Decode(&rec); err != nil {
			return nil, fmt.Errorf("evidence: attempts line %d: %w", len(out)+1, err)
		}
		if _, err := dec.Token(); err != io.EOF {
			return nil, fmt.Errorf("evidence: attempts line %d: data after the record", len(out)+1)
		}
		if rec.Index != int64(len(out)) {
			return nil, fmt.Errorf("evidence: attempts line %d: index %d, want %d", len(out)+1, rec.Index, len(out))
		}
		out = append(out, rec)
	}
	if err := sc.Err(); err != nil {
		return nil, fmt.Errorf("evidence: attempts line %d: %w", len(out)+1, err)
	}
	return out, nil
}

// recordLineLimit bounds one per-attempt line.
const recordLineLimit = 16 << 20

// Write writes recs to w, one JSON object per line.
func Write(w io.Writer, recs []Record) error {
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	for i := range recs {
		if err := enc.Encode(&recs[i]); err != nil {
			return fmt.Errorf("evidence: record %d: %w", recs[i].Index, err)
		}
	}
	return nil
}

// WriteRun writes the records of res to AttemptsFile in dir and returns
// the file's path. A nil res, a run that never reached load generation,
// writes nothing and returns "". It refuses a target with a confidential
// limit without opt.Key.
func WriteRun(dir string, cfg *config.Config, res *loadgen.Result, opt Options) (string, error) {
	if res == nil {
		return "", nil
	}
	if cfg.Target.Confidential() && opt.Key == nil {
		return "", errors.New("evidence: a target with a confidential limit needs the release key")
	}
	var b bytes.Buffer
	if err := Write(&b, Records(cfg, res, opt)); err != nil {
		return "", err
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return "", fmt.Errorf("evidence: %w", err)
	}
	path := filepath.Join(dir, AttemptsFile)
	if err := ReplaceFile(path, b.Bytes()); err != nil {
		return "", fmt.Errorf("evidence: %w", err)
	}
	return path, nil
}
