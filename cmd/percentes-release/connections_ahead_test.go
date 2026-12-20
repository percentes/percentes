package main

import (
	"bytes"
	"context"
	"crypto/x509"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/percentes/percentes/internal/config"
	"github.com/percentes/percentes/internal/evidence"
	"github.com/percentes/percentes/internal/schedule"
)

// aheadRoute is a route at e's handler served over TLS, each response
// closing its connection, with ahead connections opened ahead, wide
// client-validity bounds and its ladder cut to the first short step.
func aheadRoute(t *testing.T, e *endpoint, ahead int) *route {
	t.Helper()
	h := e.srv.Config.Handler
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		w.Header().Set("Connection", "close")
		h.ServeHTTP(w, req)
	}))
	srv.Config.ErrorLog = log.New(io.Discard, "", 0)
	srv.StartTLS()
	t.Cleanup(srv.Close)
	cfg := releaseConfig(t, srv.URL+"/openai/v1/chat/completions")
	cfg.Load.ConnectionsAhead = ahead
	r, _ := newTestRoute(t, cfg, "+0.005")
	r.roots = x509.NewCertPool()
	r.roots.AddCert(srv.Certificate())
	shortLadder(r)
	r.steps = 1
	r.cfg.ClientValidity = config.ClientValidity{SendSkewP99Ms: 1000, SendSkewMaxMs: 1000, MaxCPUPct: 1000, CPUWindowS: 1, GoGCPauseP99Ms: 1000}
	return r
}

// manifestAndAttempts are run's manifest and attempts files as written.
func manifestAndAttempts(t *testing.T, r *route, run schedule.Run) (manifest, attempts []byte) {
	t.Helper()
	var err error
	if manifest, err = os.ReadFile(filepath.Join(r.cellDir(run), evidence.ManifestFile)); err != nil {
		t.Fatal(err)
	}
	if attempts, err = os.ReadFile(filepath.Join(r.cellDir(run), evidence.AttemptsFile)); err != nil {
		t.Fatal(err)
	}
	return manifest, attempts
}

// A cell whose ladder ran on a route that declares connections opened
// ahead writes their record to its manifest and the origin to its
// attempts, and its report carries the ahead row; a route that declares
// none writes none of the three. Both cells pass the release check and
// replay.
func TestCellRecordsConnectionsAhead(t *testing.T) {
	for _, ahead := range []int{config.PinnedReleaseConnectionsAhead, 0} {
		t.Run(fmt.Sprintf("connections_ahead %d", ahead), func(t *testing.T) {
			r := aheadRoute(t, newEndpoint(t, always200), ahead)
			run := r.runs[0]
			if rec := runCellOK(t, r, run); rec.Ladder == nil || !rec.Ladder.Steps[0].Attempted {
				t.Fatalf("outcome %s %q, ladder %+v", rec.Outcome, rec.Reasons, rec.Ladder)
			}
			m, text := checkRetained(t, r, run)
			manifest, attempts := manifestAndAttempts(t, r, run)
			if row := strings.Contains(text, "    ahead    TTFT n "); row != (ahead > 0) {
				t.Fatalf("ahead row in the report %v:\n%s", row, text)
			}
			if ahead == 0 {
				if m.ConnectionsAhead != nil || bytes.Contains(manifest, []byte("connections_ahead")) || bytes.Contains(attempts, []byte("conn_ahead")) || bytes.Contains(attempts, []byte("conn_setup")) {
					t.Fatalf("record %+v, or a manifest or attempts file that names connections opened ahead", m.ConnectionsAhead)
				}
				return
			}
			recs, err := evidence.ReadRecords(bytes.NewReader(attempts))
			if err != nil {
				t.Fatal(err)
			}
			took := 0
			for i := range recs {
				if recs[i].ConnAhead {
					took++
				}
			}
			c := m.ConnectionsAhead
			if c == nil || c.Started < ahead || c.Failed != 0 || c.Stopped || took == 0 || c.Taken < took {
				t.Fatalf("record %+v with %d of %d attempts on connections opened ahead", c, took, len(recs))
			}
			if !bytes.Contains(manifest, []byte(fmt.Sprintf("\"connections_ahead\": {\n    \"started\": %d,", c.Started))) {
				t.Fatalf("no connections_ahead block in the manifest:\n%s", manifest)
			}
		})
	}
}

// On a route that declares connections opened ahead, a cell SIGTERM
// interrupts in its ladder is labelled with no record of them, and a
// cell blocked at its probe has none. Each passes the release check and
// replays.
func TestCellWithoutLadderResultHasNoConnectionsAhead(t *testing.T) {
	check := func(t *testing.T, r *route, run schedule.Run, outcome string) {
		t.Helper()
		m, _ := checkRetained(t, r, run)
		manifest, attempts := manifestAndAttempts(t, r, run)
		if m.Release.Outcome != outcome || m.ConnectionsAhead != nil || bytes.Contains(manifest, []byte("connections_ahead")) || len(attempts) != 0 {
			t.Fatalf("label %s, record %+v, %d bytes of attempts", m.Release.Outcome, m.ConnectionsAhead, len(attempts))
		}
		if err := replayCell(r.cellDir(run), writeFile(t, t.TempDir(), "groq.yaml", r.cfg.Raw)); err != nil {
			t.Fatalf("replay: %v", err)
		}
	}
	t.Run("interrupted in its ladder", func(t *testing.T) {
		fastDispatch(t)
		r := aheadRoute(t, newEndpoint(t, always200), config.PinnedReleaseConnectionsAhead)
		run := r.runs[0]
		ctx, cancel := context.WithCancelCause(context.Background())
		defer cancel(nil)
		r.onEpoch = func(time.Time) { time.AfterFunc(1500*time.Millisecond, func() { cancel(errTerminated) }) }
		rec, err := r.runCell(ctx, run)
		if err != nil || rec.Outcome != outcomeInterrupted || rec.Interrupted == nil || rec.Interrupted.Dispatched == 0 {
			t.Fatalf("outcome %s %q, interrupted %+v: %v", rec.Outcome, rec.Reasons, rec.Interrupted, err)
		}
		if fileExists(filepath.Join(r.cellDir(run), evidence.ManifestFile)) {
			t.Fatal("a manifest written before the label")
		}
		if err := r.labelCell(context.Background(), readCell(t, r, run)); err != nil {
			t.Fatal(err)
		}
		check(t, r, run, evidence.CellInterrupted)
	})
	t.Run("blocked at its probe", func(t *testing.T) {
		r := aheadRoute(t, newEndpoint(t, func(int64) (int, string) { return http.StatusNotFound, `{"error":{"message":"model not found"}}` }), config.PinnedReleaseConnectionsAhead)
		run := r.runs[0]
		if rec := runCellOK(t, r, run); rec.Outcome != outcomeBlocked || rec.ProbeStatus != http.StatusNotFound {
			t.Fatalf("outcome %s %q, probe status %d", rec.Outcome, rec.Reasons, rec.ProbeStatus)
		}
		check(t, r, run, outcomeBlocked)
	})
}
