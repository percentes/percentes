package evidence

import (
	"bytes"
	"os"
	"reflect"
	"strings"
	"testing"

	"github.com/percentes/percentes/internal/loadgen"
)

// A request sent on a connection opened ahead keeps that origin and the
// set-up's start and end in its record, before the acquisition time, and
// reads back with them; no other record carries the three fields.
func TestRecordConnectionOpenedAhead(t *testing.T) {
	cfg := releaseCfg(t)
	res := &loadgen.Result{Requests: []loadgen.Request{
		{Index: 0, Step: 1, DispatchNs: 10, PeerAddr: "192.0.2.1:443", ConnAhead: true, ConnSetupStartNs: -900, ConnSetupEndNs: -400, ConnAcquiredNs: 12, WroteRequestNs: 13, Outcome: loadgen.OutcomeCompleted},
		{Index: 1, Step: 1, DispatchNs: 20, PeerAddr: "192.0.2.1:443", ConnReused: true, ConnAcquiredNs: 21, WroteRequestNs: 22, Outcome: loadgen.OutcomeCompleted},
		{Index: 2, Step: 1, DispatchNs: 30, PeerAddr: "192.0.2.1:443", ConnAcquiredNs: 31, WroteRequestNs: 32, Outcome: loadgen.OutcomeCompleted},
		{Index: 3, Step: 1},
	}}
	var b bytes.Buffer
	if err := Write(&b, Records(cfg, res, Options{})); err != nil {
		t.Fatal(err)
	}
	rows := strings.Split(strings.TrimSuffix(b.String(), "\n"), "\n")
	if len(rows) != 4 {
		t.Fatalf("%d lines, want 4:\n%s", len(rows), b.Bytes())
	}
	const want = `"peer_addr":"192.0.2.1:443","conn_ahead":true,"conn_setup_start_ns":-900,"conn_setup_end_ns":-400,"conn_acquired_ns":12,"wrote_request_ns":13,`
	if !strings.Contains(rows[0], want) {
		t.Errorf("line 0 lacks %s:\n%s", want, rows[0])
	}
	if !strings.Contains(rows[1], `"peer_addr":"192.0.2.1:443","conn_reused":true,"conn_acquired_ns":21,`) {
		t.Errorf("line 1 is not a reused connection's:\n%s", rows[1])
	}
	for i, row := range rows[1:] {
		if strings.Contains(row, "conn_ahead") || strings.Contains(row, "conn_setup") {
			t.Errorf("line %d carries a field of a connection opened ahead:\n%s", i+1, row)
		}
	}

	back, err := ReadRecords(&b)
	if err != nil {
		t.Fatal(err)
	}
	for i := range back {
		q, w := back[i].Request(), res.Requests[i]
		if q.ConnAhead != w.ConnAhead || q.ConnSetupStartNs != w.ConnSetupStartNs || q.ConnSetupEndNs != w.ConnSetupEndNs || q.ConnReused != w.ConnReused || q.ConnAcquiredNs != w.ConnAcquiredNs {
			t.Errorf("request %d read back: ahead %v set-up %d to %d reused %v acquired %d, want ahead %v set-up %d to %d reused %v acquired %d", i,
				q.ConnAhead, q.ConnSetupStartNs, q.ConnSetupEndNs, q.ConnReused, q.ConnAcquiredNs, w.ConnAhead, w.ConnSetupStartNs, w.ConnSetupEndNs, w.ConnReused, w.ConnAcquiredNs)
		}
	}
	if p := recordProblems(cfg, back); p != nil {
		t.Errorf("problems %q", p)
	}
}

// Attempts lines with no field of a connection opened ahead read and
// write back byte for byte: a dialled and a reused completion, a 429, a
// refused write and a request never sent.
func TestRecordLinesWithoutAheadFieldsUnchanged(t *testing.T) {
	const file = `{"index":0,"intended_ns":0,"dispatch_ns":400000,"first_token_ns":900000000,"done_ns":2100000000,"outcome":"completed","shape":"R","ceiling_tokens":256,"step":1,"warmup":true,"in_time":true,"protocol":"HTTP/1.1","status":200,"peer_addr":"192.0.2.1:443","conn_acquired_ns":3000000,"wrote_request_ns":3100000,"content_events":56,"completion_tokens":256,"usage":{"completion_tokens":256,"prompt_tokens":7,"total_tokens":263},"finish_reason":"length","reported_model":"example-model","reasoning":true,"reasoning_chunks":200,"first_reasoning_ns":500000000}
{"index":1,"intended_ns":4000000000,"dispatch_ns":4000300000,"first_token_ns":4800000000,"done_ns":6000000000,"outcome":"completed","shape":"R","ceiling_tokens":256,"step":1,"in_time":true,"protocol":"HTTP/1.1","status":200,"peer_addr":"192.0.2.1:443","conn_reused":true,"conn_acquired_ns":4000400000,"wrote_request_ns":4000500000,"content_events":56,"completion_tokens":256,"usage":{"completion_tokens":256,"prompt_tokens":7,"total_tokens":263},"finish_reason":"length","reported_model":"example-model","reasoning":false}
{"index":2,"intended_ns":8000000000,"dispatch_ns":8000300000,"first_token_ns":0,"done_ns":8200000000,"outcome":"errored","err_class":"status_429","shape":"R","ceiling_tokens":256,"step":1,"protocol":"HTTP/1.1","status":429,"retry_after":"7","headers":{"Retry-After":["7"]},"peer_addr":"192.0.2.1:443","conn_reused":true,"conn_acquired_ns":8000400000,"wrote_request_ns":8000500000,"error_type":"rate_limit_error","content_events":0,"reasoning":false}
{"index":3,"intended_ns":12000000000,"dispatch_ns":12000300000,"first_token_ns":0,"done_ns":12060000000,"outcome":"errored","err_class":"connect","shape":"R","ceiling_tokens":256,"step":2,"err_text":"loadgen: request write refused: it would exceed the writes a limit window admits","peer_addr":"192.0.2.1:443","conn_acquired_ns":12001000000,"write_denied":true,"content_events":0,"reasoning":false}
{"index":4,"intended_ns":16000000000,"dispatch_ns":0,"first_token_ns":0,"done_ns":0,"outcome":"","shape":"R","ceiling_tokens":256,"step":2,"content_events":0,"reasoning":false}
`
	recs, err := ReadRecords(strings.NewReader(file))
	if err != nil {
		t.Fatal(err)
	}
	var b bytes.Buffer
	if err := Write(&b, recs); err != nil {
		t.Fatal(err)
	}
	if b.String() != file {
		t.Errorf("written back\n%s\nread\n%s", b.Bytes(), file)
	}
	for i := range recs {
		if q := recs[i].Request(); q.ConnAhead || q.ConnSetupStartNs != 0 || q.ConnSetupEndNs != 0 {
			t.Errorf("request %d read back on a connection opened ahead: %+v", i, q)
		}
	}
}

// A release manifest publishes the result's record of connections opened
// ahead as its last field and reads it back; with no record the field is
// absent. A cell with no ladder result has none, and one given a record
// is refused.
func TestManifestConnectionsAhead(t *testing.T) {
	in, out := manifestRun(t)
	cfg := releaseCfg(t)
	releaseInput(&in, cfg)
	in.Release = releaseCell(cfg)
	m, err := NewManifest(in)
	if err != nil {
		t.Fatal(err)
	}
	none, err := encodeJSON(ManifestFile, m)
	if err != nil {
		t.Fatal(err)
	}
	if m.ConnectionsAhead != nil || bytes.Contains(none, []byte("connections_ahead")) {
		t.Fatalf("a result with no record of connections opened ahead gives the manifest one:\n%s", none)
	}

	ran := *in.Result
	ran.ConnectionsAhead = &loadgen.AheadRecord{Started: 9, Failed: 2, ServerClosed: 1, Aged: 3, Taken: 2, Failures: []loadgen.AheadFailure{
		{AtNs: -1500000, ErrText: "dial tcp 192.0.2.1:443: connect: connection refused"},
		{AtNs: 250000000, ErrText: "timed out after 30s"},
	}}
	in.Result = &ran
	if m, err = NewManifest(in); err != nil {
		t.Fatal(err)
	}
	path, err := WriteManifest(out, m)
	if err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	const block = `,
  "connections_ahead": {
    "started": 9,
    "failed": 2,
    "server_closed": 1,
    "aged": 3,
    "taken": 2,
    "unanswered": 0,
    "stopped": false,
    "failures": [
      {
        "at_ns": -1500000,
        "err_text": "dial tcp 192.0.2.1:443: connect: connection refused"
      },
      {
        "at_ns": 250000000,
        "err_text": "timed out after 30s"
      }
    ]
  }
}
`
	if !bytes.HasSuffix(b, []byte(block)) {
		t.Errorf("manifest does not end with\n%s\ngot\n%s", block, b)
	}
	back, err := ReadManifest(path)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(back.ConnectionsAhead, ran.ConnectionsAhead) {
		t.Errorf("read back %+v, written %+v", back.ConnectionsAhead, ran.ConnectionsAhead)
	}
	back.ConnectionsAhead = nil
	without, err := encodeJSON(ManifestFile, back)
	if err != nil {
		t.Fatal(err)
	}
	if want := strings.TrimSuffix(string(b), block) + "\n}\n"; string(without) != want {
		t.Errorf("the manifest read back and written with no record:\n%s\nwant the manifest less its last field:\n%s", without, want)
	}
	stopped := *ran.ConnectionsAhead
	stopped.Stopped, stopped.Failures = true, nil
	ran.ConnectionsAhead = &stopped
	if m, err = NewManifest(in); err != nil {
		t.Fatal(err)
	}
	if b, err = encodeJSON(ManifestFile, m); err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(b, []byte("\"taken\": 2,\n    \"unanswered\": 0,\n    \"stopped\": true\n  }\n}\n")) {
		t.Errorf("a stopped record with no failure:\n%s", b)
	}

	gone := []string{"the process ended during the cell"}
	blocked := []string{"probe request returned 401"}
	for _, tc := range []struct {
		name    string
		outcome string
		reasons []string
		ladder  bool
	}{
		{"labelled after an interruption", CellInterrupted, gone, true},
		{"interrupted before the ladder", CellInterrupted, gone, false},
		{"blocked at its probe", CellBlocked, blocked, false},
	} {
		c := releaseCell(cfg)
		c.Outcome, c.Reasons, c.LadderStarted, c.RecordsComplete = tc.outcome, tc.reasons, tc.ladder, !tc.ladder
		empty := loadgen.Result{EpochWall: in.Result.EpochWall}
		in.Result, in.Release, in.RunValid, in.InvalidReasons = &empty, c, false, tc.reasons
		m, err := NewManifest(in)
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		if b, err = encodeJSON(ManifestFile, m); err != nil {
			t.Fatal(err)
		}
		if m.ConnectionsAhead != nil || bytes.Contains(b, []byte("connections_ahead")) {
			t.Errorf("%s: the manifest carries a record of connections opened ahead:\n%s", tc.name, b)
		}
		empty.ConnectionsAhead = &loadgen.AheadRecord{Started: 4}
		if _, err := NewManifest(in); err == nil || !strings.Contains(err.Error(), "a release cell with no ladder result has a record of connections opened ahead") {
			t.Errorf("%s with a record: %v", tc.name, err)
		}
	}
}

// A manifest with no record of connections opened ahead reads and writes
// back byte for byte.
func TestManifestWithoutConnectionsAheadUnchanged(t *testing.T) {
	const file = `{
  "schema_version": 1,
  "start_utc": "2026-10-17T08:40:00.25Z",
  "written_utc": "2026-10-17T08:50:00Z",
  "profile": "release",
  "seed": 7,
  "source": {
    "revision": "0123456789abcdef0123456789abcdef01234567",
    "modified": false,
    "vcs_time": "2026-10-06T12:00:00Z"
  },
  "capture": {
    "frame_limit_bytes": 8388608,
    "error_body_limit_bytes": 4096,
    "error_body_wait_ns": 1000000000
  },
  "config": {
    "name": "example.yaml",
    "sha256": "4c1e4936636eab18b9504ae147a7a919d18d3d66c30188d08eb774832708a11a",
    "bytes": 5904
  },
  "endpoint": {
    "provider": "Example Cloud",
    "account_tier": "Basic",
    "name": "example",
    "endpoint_url": "https://api.example.test/v1/chat/completions",
    "requested_model": "example-model",
    "expected_model": "example-model",
    "protocols": {
      "HTTP/1.1": 3
    }
  },
  "client": {
    "host": "example host",
    "os": "linux",
    "arch": "amd64",
    "cpus": 4,
    "go_version": "go1.21.6",
    "cgo_enabled": "0"
  },
  "clock": {
    "file": {
      "name": "clock.json",
      "sha256": "d8198efa3604d164853468608c55efa148bc56e3564d5a30232bf98b8ab43aeb",
      "bytes": 5
    },
    "abs_offset_s": 0.25,
    "read_before_epoch_ns": 2000000000
  },
  "status_start": {
    "name": "status-start.json",
    "sha256": "cced28c6dc3f99c2396a5eaad732bf6b28142335892b1cd0e6af6cdb53f5ccfa",
    "bytes": 5
  },
  "status_end": {
    "name": "status-end.json",
    "sha256": "361e48d0308f20e32dba5fb56328baf18d72ef0ccb43b84f5c262d2a6a1fc6c8",
    "bytes": 3
  },
  "operator": {
    "name": "operator.json",
    "sha256": "341e136ec7225f28b4ca7c435021845e34dffc78f3d6e8e0177b9c3bc1603d39",
    "bytes": 1169
  },
  "records": [],
  "balance_start": {
    "name": "balance-start.json",
    "sha256": "828553e5e74845fe21532da66c17187ebb6935cdf149428183ac5f0c49cbf1ea",
    "bytes": 16
  },
  "artifacts": [
    {
      "name": "attempts.jsonl",
      "sha256": "1ac7d61d1d29fc2e9a0b5474d1ba4b662022ad9618c6bcd9b24b977679cf686f",
      "bytes": 8
    }
  ],
  "frames": {
    "name": "20261017T084000.250000000Z/frames.jsonl",
    "sha256": "594cfd2607d4f09e1ce6241203e418cacfed545063792bc5eab7afaadbf0c4e0",
    "bytes": 6
  },
  "run_valid": false,
  "invalid_reasons": [
    "client-validity gate failed (§2)"
  ],
  "gates": [
    {
      "id": "G2",
      "name": "client-validity gate clean",
      "applicable": true,
      "observed": true,
      "pass": false,
      "step": 1,
      "label_determining": false,
      "detail": "skew p99=0us/max=0us; undispatched=0; writes_denied=1; cpu_measured=true worst=0.0%; gc pause p99: no pause in the span"
    }
  ]
}
`
	m, err := decodeManifest([]byte(file))
	if err != nil {
		t.Fatal(err)
	}
	b, err := encodeJSON(ManifestFile, m)
	if err != nil {
		t.Fatal(err)
	}
	if string(b) != file {
		t.Errorf("written back\n%s\nread\n%s", b, file)
	}
}
