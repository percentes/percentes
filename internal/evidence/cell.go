package evidence

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/percentes/percentes/internal/admission"
	"github.com/percentes/percentes/internal/config"
	"github.com/percentes/percentes/internal/loadgen"
	"github.com/percentes/percentes/internal/probe"
	"github.com/percentes/percentes/internal/schedule"
	"github.com/percentes/percentes/internal/validity"
)

// Cell outcomes (SPEC-HOSTED HA3 point 16). A counted cell enters its
// route's frame; a cell with any other outcome is a labelled record that
// never does. A missed cell did not start its ladder. An interrupted
// cell's process ended or failed before all its evidence was written. A
// missed or interrupted cell labelled after the fact has an empty
// attempts file and frame store, and its own dispatch series is the one
// its directory holds, or an empty one where it holds none. A
// model_mismatch cell had a response whose reported model identifier
// differs from the expected one (SPEC-HOSTED §2 reported identifier).
const (
	CellCounted       = "counted"
	CellInvalid       = "client_invalid"
	CellModelMismatch = "model_mismatch"
	CellBlocked       = "blocked"
	CellStopped       = "stopped"
	CellMissed        = "missed"
	CellInterrupted   = "interrupted"
)

// Cell is a release run's cell record in its manifest (SPEC-HOSTED HA3
// point 15).
type Cell struct {
	// Run is the scheduled cell attempt; OffsetMinutes is the route's
	// pinned start offset inside the slot.
	Run           schedule.Run `json:"run"`
	OffsetMinutes int          `json:"offset_minutes"`
	// ScheduleSHA256 is the SHA-256 of the schedule file the cell ran
	// under.
	ScheduleSHA256 string `json:"schedule_sha256"`
	// Outcome and Reasons are the cell's label: why it does not count, or
	// where the backoff rule ended a counted cell's ladder. LadderStarted
	// is false for a cell stopped, blocked or missed before its ladder,
	// and for an interrupted one labelled after the fact whose records
	// hold no ladder epoch or dispatch; such a cell's attempts file and
	// frame store are empty.
	Outcome       string   `json:"outcome"`
	Reasons       []string `json:"reasons,omitempty"`
	LadderStarted bool     `json:"ladder_started"`
	// RecordsComplete says the attempts file holds every ladder request
	// the cell dispatched; it is false only for an interrupted cell whose
	// ladder started, whose requests went with the process.
	RecordsComplete bool `json:"records_complete"`
	// BillingRefusals counts the cell's responses, its probe's included,
	// that the target documents as a billing refusal: the operator's
	// billing setting, which stops the route.
	BillingRefusals int `json:"billing_refusals"`
	// Shape is the request shape the cell sent and AccountGroup the
	// provider account or deployment it is recorded against.
	Shape        string `json:"shape"`
	AccountGroup string `json:"account_group"`
	// Concurrent lists the other routes' runs from the same client host
	// whose cells overlap this one.
	Concurrent []schedule.Run `json:"concurrent_runs"`
	// Dispatch is the host's aggregate dispatch series over the cell.
	Dispatch *Dispatch `json:"dispatch_aggregate"`
	// Gaps are the run's inter-chunk gap histograms per ladder step.
	Gaps []GapHistogram `json:"inter_chunk_gaps"`
	// Canary is the §2 loopback canary's summary at each attempted
	// ladder step, in step order.
	Canary []loadgen.CanarySummary `json:"canary,omitempty"`
	// Admission is the ceiling rule's verdict: the admitted steps, and
	// each excluded step with its binding limit.
	Admission *admission.Verdict `json:"admission"`
	// CeilingTokens is the ceiling in force, Ceiling the choice the probe
	// records made, and Probes those records.
	CeilingTokens int                 `json:"ceiling_tokens"`
	Ceiling       probe.CeilingChoice `json:"ceiling_choice"`
	Probes        []FileRef           `json:"probes"`
	// AccountCreated is the account's creation date; PreWindowRequests
	// counts the route's requests the ledger recorded before the window
	// opened.
	AccountCreated    string `json:"account_created"`
	PreWindowRequests int    `json:"pre_window_requests"`
}

// Dispatch is the client host's aggregate dispatch series over a cell
// (SPEC-HOSTED HA3 points 9 and 15): the requests every route sent per
// UTC second from StartUTC, the second of the cell's start, through the
// second of EndUTC, summed over Sources: the cell's own run first, then
// each of its concurrent runs in order.
type Dispatch struct {
	StartUTC     time.Time        `json:"start_utc"`
	EndUTC       time.Time        `json:"end_utc"`
	Counts       []int            `json:"counts"`
	MaxPerSecond int              `json:"max_per_second"`
	MaxAtUTC     *time.Time       `json:"max_at_utc,omitempty"`
	Sources      []DispatchSource `json:"sources"`
}

// DispatchSource is one run's part of the aggregate: its dispatches
// inside the series' seconds. Final is set when the run had ended and its
// series was whole; otherwise ThroughUTC is the time the series read was
// complete up to, absent when no series was found.
type DispatchSource struct {
	Run        schedule.Run `json:"run"`
	Dispatches int          `json:"dispatches"`
	Final      bool         `json:"final"`
	ThroughUTC *time.Time   `json:"through_utc,omitempty"`
}

// dispatchProblems reports every way c's aggregate dispatch series
// disagrees with itself and with the cell's runs.
func (c *Cell) dispatchProblems() []string {
	d := c.Dispatch
	if d == nil {
		return []string{"dispatch_aggregate: none"}
	}
	var problems []string
	fail := func(format string, a ...any) {
		problems = append(problems, "dispatch_aggregate: "+fmt.Sprintf(format, a...))
	}
	runs := append([]schedule.Run{c.Run}, c.Concurrent...)
	if len(d.Sources) != len(runs) {
		fail("%d sources for the cell's run and %d concurrent runs", len(d.Sources), len(c.Concurrent))
	} else {
		for i, src := range d.Sources {
			if src.Run != runs[i] {
				fail("source %d is %s %s attempt %d, want %s %s attempt %d", i, src.Run.Route, src.Run.Label, src.Run.Attempt, runs[i].Route, runs[i].Label, runs[i].Attempt)
			}
		}
		if !d.Sources[0].Final && c.Outcome != CellInterrupted {
			fail("the cell's own series is not final")
		}
	}
	if d.StartUTC.IsZero() || d.EndUTC.Before(d.StartUTC) {
		fail("span %s to %s", d.StartUTC.Format(time.RFC3339), d.EndUTC.Format(time.RFC3339))
	} else if n := int(d.EndUTC.Sub(d.StartUTC)/time.Second) + 1; len(d.Counts) != n {
		fail("%d counts for %d seconds", len(d.Counts), n)
	}
	sent, sum, top, at := 0, 0, 0, -1
	for _, src := range d.Sources {
		sent += src.Dispatches
	}
	for k, n := range d.Counts {
		if n < 0 {
			fail("negative count at second %d", k)
		}
		sum += n
		if n > top {
			top, at = n, k
		}
	}
	if sum != sent {
		fail("counts sum to %d, the sources to %d", sum, sent)
	}
	switch {
	case d.MaxPerSecond != top:
		fail("max_per_second %d, the counts' %d", d.MaxPerSecond, top)
	case at < 0 && d.MaxAtUTC != nil, at >= 0 && (d.MaxAtUTC == nil || !d.MaxAtUTC.Equal(d.StartUTC.Add(time.Duration(at)*time.Second))):
		fail("max_at_utc is not the first second of the maximum")
	}
	return problems
}

// canaryProblems reports every way c's canary summaries disagree with the
// canary's fixed timing, with themselves and with gates, which hold one
// G2 result per attempted step. A summary with no completed stream
// carries no timings.
func (c *Cell) canaryProblems(gates []validity.Gate) []string {
	var problems []string
	fail := func(format string, a ...any) { problems = append(problems, "canary: "+fmt.Sprintf(format, a...)) }
	steps := 0
	for _, g := range gates {
		if g.ID == "G2" && g.Step > 0 {
			steps++
		}
	}
	if len(c.Canary) != steps {
		fail("%d summaries for %d attempted steps", len(c.Canary), steps)
	}
	for i, s := range c.Canary {
		if s.TTFTMs != loadgen.CanaryTTFTMs || s.ITLMs != loadgen.CanaryITLMs || s.Tokens != loadgen.CanaryTokens {
			fail("step %d: %d tokens at %d ms TTFT and %d ms ITL, the canary's %d at %d ms and %d ms",
				i+1, s.Tokens, s.TTFTMs, s.ITLMs, loadgen.CanaryTokens, loadgen.CanaryTTFTMs, loadgen.CanaryITLMs)
		}
		if s.Completed < 0 || s.Completed > s.Streams {
			fail("step %d: %d of %d streams completed", i+1, s.Completed, s.Streams)
		}
		if s.TTFTDevP50Us > s.TTFTDevMaxUs || s.ITLDevP50Us > s.ITLDevP99Us || s.ITLDevP99Us > s.ITLDevMaxUs || s.EventLagP99Us > s.EventLagMaxUs {
			fail("step %d: percentiles out of order", i+1)
		}
		if s.Completed == 0 && s != (loadgen.CanarySummary{TTFTMs: s.TTFTMs, ITLMs: s.ITLMs, Tokens: s.Tokens, Streams: s.Streams}) {
			fail("step %d: timings with no stream completed", i+1)
		}
	}
	return problems
}

// checkCell reports every way c disagrees with the route's configuration
// and target, and its canary summaries, where it has them, with gates.
func checkCell(cfg *config.Config, t *config.Target, c *Cell, gates []validity.Gate) error {
	var problems []string
	fail := func(format string, a ...any) { problems = append(problems, fmt.Sprintf(format, a...)) }
	if c.Run.Route != t.Name {
		fail("run is route %q, the target %q", c.Run.Route, t.Name)
	}
	if c.Run.Label == "" || c.Run.Attempt < 1 || c.Run.Start.IsZero() {
		fail("run: label, attempt and start are each required")
	}
	if c.OffsetMinutes < 0 || c.OffsetMinutes%int(schedule.OffsetStep/time.Minute) != 0 {
		fail("offset_minutes %d is not a multiple of %s", c.OffsetMinutes, schedule.OffsetStep)
	}
	if !sha256Hex.MatchString(c.ScheduleSHA256) {
		fail("schedule_sha256 %q is not a lowercase hex SHA-256", c.ScheduleSHA256)
	}
	for _, r := range c.Concurrent {
		if r.Route == "" || r.Route == t.Name {
			fail("concurrent run %q: another route's run is required", r.Route)
		}
	}
	problems = append(problems, c.groupProblems(cfg)...)
	ceiling := cfg.Release.Shape.CeilingTokens
	switch {
	case c.CeilingTokens != ceiling:
		fail("ceiling_tokens %d, the configuration's %d", c.CeilingTokens, ceiling)
	case c.Ceiling.Excluded || c.Ceiling.Ceiling != ceiling:
		fail("ceiling choice %+v does not run the model at %d", c.Ceiling, ceiling)
	}
	if len(c.Probes) == 0 {
		fail("probes: no probe record")
	}
	switch v := c.Admission; {
	case v == nil:
		fail("admission: no verdict")
	case v.Route != t.Name || v.CeilingTokens != ceiling:
		fail("admission verdict is route %q at %d, want %q at %d", v.Route, v.CeilingTokens, t.Name, ceiling)
	default:
		if err := admission.CheckPublished(cfg, v); err != nil {
			fail("%v", err)
		}
	}
	if _, err := time.Parse(time.DateOnly, c.AccountCreated); err != nil {
		fail("account_created %q is not a date (2006-01-02)", c.AccountCreated)
	}
	if c.PreWindowRequests < 0 {
		fail("pre_window_requests %d is negative", c.PreWindowRequests)
	}
	problems = append(problems, c.dispatchProblems()...)
	if c.Gaps == nil {
		fail("inter_chunk_gaps: none")
	}
	problems = append(problems, gapProblems(c.Gaps)...)
	if c.Canary != nil {
		problems = append(problems, c.canaryProblems(gates)...)
	}
	if len(problems) > 0 {
		return errors.New("evidence: release cell: " + strings.Join(problems, "; "))
	}
	return nil
}

// checkLabel reports every way c's label disagrees with itself and with
// the manifest's run validity, invalid reasons, gates and count of
// requests whose reported model differs from the expected one.
func (c *Cell) checkLabel(runValid bool, invalid []string, gates []validity.Gate, mismatches int) error {
	var problems []string
	fail := func(format string, a ...any) { problems = append(problems, fmt.Sprintf(format, a...)) }
	switch c.Outcome {
	case CellCounted:
		if !c.LadderStarted {
			fail("counted with no ladder")
		}
		if !runValid || len(invalid) > 0 {
			fail("counted, and the manifest records the run invalid %q", invalid)
		}
		whole := false
		for _, g := range gates {
			whole = whole || g.ID == "G2" && g.Step == 0
			if !g.Pass && !g.ReportedOnly {
				fail("counted, and %s at step %d failed: %s", g.ID, g.Step, g.Detail)
			}
		}
		if !whole {
			fail("counted with no whole-ladder G2 result")
		}
		if mismatches > 0 {
			fail("counted, and %d requests reported a model other than the expected one", mismatches)
		}
	case CellInvalid, CellModelMismatch, CellBlocked, CellStopped, CellMissed, CellInterrupted:
		if len(c.Reasons) == 0 {
			fail("%s with no reason", c.Outcome)
		}
		if runValid || !slices.Equal(c.Reasons, invalid) {
			fail("%s %q, and the manifest records valid=%t %q", c.Outcome, c.Reasons, runValid, invalid)
		}
	default:
		fail("outcome %q is not %s, %s, %s, %s, %s, %s or %s", c.Outcome, CellCounted, CellInvalid, CellModelMismatch, CellBlocked, CellStopped, CellMissed, CellInterrupted)
	}
	if c.Outcome == CellModelMismatch && mismatches == 0 {
		fail("%s, and no request reported a model other than the expected one", c.Outcome)
	}
	if (c.Outcome == CellBlocked || c.Outcome == CellMissed) && c.LadderStarted {
		fail("%s after its ladder started", c.Outcome)
	}
	if lost := c.Outcome == CellInterrupted && c.LadderStarted; c.RecordsComplete == lost {
		fail("records_complete %t with outcome %s and ladder_started %t", c.RecordsComplete, c.Outcome, c.LadderStarted)
	}
	switch {
	case c.BillingRefusals < 0:
		fail("billing_refusals %d is negative", c.BillingRefusals)
	case c.BillingRefusals > 0 && c.Outcome != CellStopped:
		fail("%d billing refusals in a %s cell", c.BillingRefusals, c.Outcome)
	}
	if len(problems) > 0 {
		return errors.New("evidence: cell label: " + strings.Join(problems, "; "))
	}
	return nil
}

// groupProblems reports every way c's request shape and account group
// disagree with the route's configuration.
func (c *Cell) groupProblems(cfg *config.Config) []string {
	var problems []string
	if s := cfg.Release.Shape.Name; c.Shape != s {
		problems = append(problems, fmt.Sprintf("shape %q, the configuration's %q", c.Shape, s))
	}
	if g := cfg.Release.AccountGroup; c.AccountGroup != g {
		problems = append(problems, fmt.Sprintf("account_group %q, the configuration's %q", c.AccountGroup, g))
	}
	return problems
}

// recordProblems reports every way a release cell's attempts disagree
// with the route's configuration: each record's shape and ceiling, and
// connection and write times that fall before the dispatch or the
// connection they follow. It also reports a record on a connection
// opened ahead that is marked reused, or whose set-up ended before its
// start or after the connection's acquisition, and set-up times on any
// other record.
func recordProblems(cfg *config.Config, recs []Record) []string {
	var problems []string
	fail := func(format string, a ...any) {
		problems = append(problems, fmt.Sprintf("%s: ", AttemptsFile)+fmt.Sprintf(format, a...))
	}
	sh := cfg.Release.Shape
	for i := range recs {
		r := &recs[i]
		if r.Shape != sh.Name || r.CeilingTokens != sh.CeilingTokens {
			fail("attempt %d is shape %q at %d, the configuration's %q at %d", r.Index, r.Shape, r.CeilingTokens, sh.Name, sh.CeilingTokens)
		}
		switch {
		case r.ConnAcquiredNs < 0 || r.WroteRequestNs < 0:
			fail("attempt %d has a negative connection or write time", r.Index)
		case r.ConnAcquiredNs > 0 && (r.DispatchNs == 0 || r.ConnAcquiredNs < r.DispatchNs):
			fail("attempt %d acquired its connection at %d ns, before its dispatch at %d ns", r.Index, r.ConnAcquiredNs, r.DispatchNs)
		case r.WroteRequestNs > 0 && (r.ConnAcquiredNs == 0 || r.WroteRequestNs < r.ConnAcquiredNs):
			fail("attempt %d was written at %d ns, before its connection at %d ns", r.Index, r.WroteRequestNs, r.ConnAcquiredNs)
		}
		switch {
		case !r.ConnAhead && (r.ConnSetupStartNs != 0 || r.ConnSetupEndNs != 0):
			fail("attempt %d has set-up times and no connection opened ahead", r.Index)
		case !r.ConnAhead:
		case r.ConnReused:
			fail("attempt %d is on a connection both opened ahead and reused", r.Index)
		case r.ConnSetupEndNs < r.ConnSetupStartNs:
			fail("attempt %d has a connection set-up that ended at %d ns, before its start at %d ns", r.Index, r.ConnSetupEndNs, r.ConnSetupStartNs)
		case r.ConnAcquiredNs == 0:
			fail("attempt %d is on a connection opened ahead with no connection time", r.Index)
		case r.ConnAcquiredNs < r.ConnSetupEndNs:
			fail("attempt %d acquired its connection at %d ns, before its set-up ended at %d ns", r.Index, r.ConnAcquiredNs, r.ConnSetupEndNs)
		}
	}
	return problems
}

// Counted reports whether m is a release cell that enters its route's
// frame (SPEC-HOSTED HA3 point 9): counted, valid, and with no request
// whose reported model differs from the expected one.
func (m *Manifest) Counted() bool {
	return m.Profile == config.ProfileRelease && m.Release != nil && m.Release.Outcome == CellCounted && m.RunValid &&
		m.Endpoint.ModelMismatches == 0
}
