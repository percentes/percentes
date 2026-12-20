package main

import (
	"context"
	"reflect"
	"runtime"
	"testing"
	"time"

	"github.com/percentes/percentes/internal/config"
	"github.com/percentes/percentes/internal/schedule"
)

// newRoute resets the heap with runtime.GC.
func TestNewRouteResetsHeapWithGC(t *testing.T) {
	e := newEndpoint(t, always200)
	r, _ := newTestRoute(t, releaseConfig(t, e.url()), "+0.005032")
	if r.heapReset == nil || reflect.ValueOf(r.heapReset).Pointer() != reflect.ValueOf(runtime.GC).Pointer() {
		t.Fatal("heapReset is not runtime.GC")
	}
}

// A cell resets the heap once, after its probe and before its ladder's
// epoch, and not again between its steps; a cell missed before its
// ladder starts does not reset it.
func TestHeapResetOncePerCellBeforeEpoch(t *testing.T) {
	for _, tc := range []struct {
		name   string
		late   time.Duration
		resets int
	}{
		{"ladder run", 0, 1},
		{"missed before the ladder", schedule.StartTolerance + time.Second, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newEndpoint(t, always200)
			r, _ := newTestRoute(t, releaseConfig(t, e.url()), "+0.005032")
			shortLadder(r)
			r.cfg.ClientValidity = config.ClientValidity{SendSkewP99Ms: 1000, SendSkewMaxMs: 1000, MaxCPUPct: 1000, CPUWindowS: 1, GoGCPauseP99Ms: 1000}
			due := time.Now().Add(-tc.late)
			r.due = func(schedule.Run) time.Time { return due }
			resets, atEpoch := 0, -1
			var hitsAtReset int64
			r.heapReset = func() {
				resets++
				hitsAtReset = e.hits.Load()
			}
			r.onEpoch = func(time.Time) { atEpoch = resets }
			rec, err := r.runCell(context.Background(), r.runs[0])
			if err != nil {
				t.Fatal(err)
			}
			if resets != tc.resets {
				t.Fatalf("outcome %s %q: %d heap resets, want %d", rec.Outcome, rec.Reasons, resets, tc.resets)
			}
			if tc.resets == 0 {
				if rec.Outcome != outcomeMissed || atEpoch != -1 {
					t.Fatalf("outcome %s %q, epoch after %d resets", rec.Outcome, rec.Reasons, atEpoch)
				}
				return
			}
			if atEpoch != 1 || hitsAtReset != 1 {
				t.Fatalf("epoch after %d resets; reset after %d provider requests, want the probe's 1", atEpoch, hitsAtReset)
			}
			skipOnHostGate(t, rec)
			l := rec.Ladder
			if rec.Outcome != outcomeCounted || l == nil || len(l.Steps) != 5 || !l.Steps[4].Attempted {
				t.Fatalf("outcome %s %q, ladder %+v", rec.Outcome, rec.Reasons, l)
			}
		})
	}
}
