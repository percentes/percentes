package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"sync"
	"time"

	"github.com/percentes/percentes/internal/admission"
	"github.com/percentes/percentes/internal/config"
	"github.com/percentes/percentes/internal/evidence"
	"github.com/percentes/percentes/internal/loadgen"
	"github.com/percentes/percentes/internal/probe"
	"github.com/percentes/percentes/internal/report"
	"github.com/percentes/percentes/internal/schedule"
)

// priceChangedReason blocks a cell whose route's price changed again
// while its start checks were repeated.
const priceChangedReason = "the route's price was recorded again during the cell's repeated start checks"

// operatorErrorHeld stands in a cell's reasons, on a route with a
// confidential limit, for an operator records or refreshed limits error.
const operatorErrorHeld = "the error is kept beside the cell's frames"

// cellConfig is the route's configuration for one cell attempt: the
// attempt's seed, and the ladder at the route's binding rate cut at the
// top admitted step. The cut ladder's schedule is a prefix of the whole
// ladder's.
func cellConfig(cfg *config.Config, seed int64, steps int) *config.Config {
	c := *cfg
	c.Run.Seed = seed
	rel := *cfg.Release
	rel.Ladder.StepFractions = slices.Clone(cfg.Release.Ladder.StepFractions[:steps])
	c.Release = &rel
	return &c
}

// runCell runs one cell attempt (SPEC-HOSTED HA3 point 16) and returns its
// record, also written to the cell's directory. A clock offset above the
// pinned bound, limits read at the cell's start that no longer admit the
// route's steps at its newest recorded price (limitsStop), ctx ending
// during the start checks or a ledger refusal stops the route before
// any request; SIGTERM (errTerminated) where no stop is found
// interrupts the cell, before admission, before the first dispatch or
// in the ladder before its end, with no evidence retained, its
// admission settled and a ladder's final dispatch series written, and
// the next start labels it (labelCell), while a ladder that ran to its
// end keeps its own label; operator records or limits not refreshed at
// the cell's start (cellOperator, evidence.ReadRefreshedLimits), a
// failed balance check, a balance below the cell's reservation, a
// balance unavailable where the route records no balance_unavailable
// ruling, or a clock with no reading (evidence.ReadClock) blocks the
// start before admission; the limits and the balance are checked at one
// ledger snapshot's price, a price recorded for the route between that
// snapshot and the admission repeats both checks once, and a second
// blocks the start (priceChangedReason); a probe status that blocks the
// start ends the cell before the ladder, unless it is a 401 or 403 the
// route's previous probed cell also saw, which stops the route; a
// documented billing refusal on the probe or inside the ladder stops the
// route, on the probe also where its probe record fails to write, and
// inside the ladder writes the running record with the first stop as its
// decided label at each one, counting the refusals answered so far; a
// probe's status enters the record once its probe record is written; a
// ladder whose epoch would fall more than the start tolerance after the
// run is due (route.dueAt) is not started and the cell is missed, its
// probe sent where it reached a connection; an EMFILE or EADDRNOTAVAIL
// error ends the ladder and the cell is client-invalid; a request of the
// cell that reported more tokens than the shape's bounds stops the route
// after the ladder (pricingBreach); a response whose reported model
// differs from the expected one labels the cell model_mismatch. Every
// finished cell keeps its evidence with a labelled manifest and a report
// pair (retain). An error is an execution error; it leaves a stopped cell
// stopped, with a stop marker (route.writeStopHold) where its record
// fails to write, and a retained cell whose ledger settlement failed
// keeps its outcome.
func (r *route) runCell(ctx context.Context, run schedule.Run) (rec *cellRecord, err error) {
	dir := r.cellDir(run)
	rec = r.newRecord(run)
	rec.Outcome = outcomeRunning
	if err := r.writeNew(run, rec); err != nil {
		return nil, err
	}
	path := filepath.Join(dir, cellFile)
	finish := func(outcome string, reasons ...string) {
		rec.Outcome = outcome
		rec.Reasons = append(rec.Reasons, reasons...)
	}
	// settleOnly marks an error from the ledger settlement alone.
	settleOnly := false
	defer func() {
		if err != nil {
			if rec.Outcome != outcomeStopped && (!settleOnly || rec.Outcome == outcomeRunning) {
				rec.Outcome = outcomeInterrupted
			}
			rec.Error = err.Error()
		}
		end := r.now().UTC()
		rec.EndUTC = &end
		if werr := replaceJSON(path, rec); werr != nil {
			err = errors.Join(err, werr)
			if rec.Outcome == outcomeStopped {
				if _, herr := r.writeStopHold(rec); herr != nil {
					err = errors.Join(err, fmt.Errorf("stop marker: %w", herr))
					fmt.Fprintf(os.Stderr, "%s: stop marker not written: %v\n", r.cfg.Target.Name, herr)
				}
			}
		}
	}()

	cfg := cellConfig(r.cfg, run.Seed, r.steps)
	t := &cfg.Target
	ev := &cellFiles{dir: dir, run: run, cfg: cfg}
	if ev.live, err = startLiveSeries(filepath.Join(dir, dispatchFile), run); err != nil {
		return rec, err
	}
	defer ev.live.stop()
	ev.clock = evidence.ReadClock(ctx, r.clock)
	if ev.clockPath, err = evidence.WriteClock(dir, ev.clock); err != nil {
		return rec, err
	}
	if ev.statusStart, err = evidence.WriteStatus(dir, evidence.StatusStartFile, evidence.ReadStatus(ctx, r.status)); err != nil {
		return rec, err
	}
	refresh := evidence.ReadStatus(ctx, r.refresh)
	read, lerr := evidence.ReadRefreshedLimits(refresh, t)
	r.withhold(read)
	op, oerr := r.cellOperator(refresh)
	if ev.refreshPath, err = evidence.WriteStatus(dir, evidence.RefreshFile, evidence.PublishedRefresh(refresh, t, read)); err != nil {
		return rec, err
	}
	if t.Confidential() {
		ev.refreshHeld = refresh
	}
	var opFault string
	if oerr == nil {
		oerr = lerr
	}
	if oerr != nil {
		op = r.op
		opFault = fmt.Sprintf("operator records not refreshed at the cell's start (SPEC-HOSTED §4): %v; the manifest carries the records read when the route started", r.operatorFault(ev, oerr))
	}
	ev.op = op
	offsets := loadgen.BuildSchedule(cfg)
	tok := admission.ReleaseTokens(cfg)
	cases := make([]string, len(offsets))
	for i := range cases {
		cases[i] = r.shape.UserText(run.Seed, i)
	}
	var (
		a          admission.Admission
		allowances map[float64]int64
	)
	for check := 1; ; check++ {
		var (
			entries   []admission.Entry
			st        *admission.State
			limitStop *routeStop
			need      string
		)
		if entries, st, err = readLedger(r.ledgerPath, r.ledger.Bound()); err != nil {
			return rec, err
		}
		if opFault == "" {
			if limitStop, allowances, err = r.limitsStop(read, entries); err != nil {
				return rec, err
			}
		}
		if need, err = st.ReservationUSD(t.Name, 1+len(offsets), tok); err != nil {
			return rec, err
		}
		// The ledger is not locked while the balance command runs.
		balance := evidence.ReadBalance(ctx, r.balance)
		balance.Check = evidence.CheckBalance(balance, need, t.BalanceUnavailable)
		if ev.balanceStart, err = evidence.WriteStatus(dir, evidence.BalanceStartFile, balance); err != nil {
			return rec, err
		}
		if c := ev.clock; c.AbsOffsetS != nil && *c.AbsOffsetS > config.PinnedClockOffsetMaxS {
			finish(outcomeStopped, (&routeStop{c.Flag}).Error())
			return rec, r.retain(ctx, ev, rec, nil)
		}
		if limitStop != nil {
			finish(outcomeStopped, limitStop.Error())
			return rec, r.retain(ctx, ev, rec, nil)
		}
		if terminated(ctx) {
			finish(outcomeInterrupted, terminatedReason)
			return rec, nil
		}
		if ctx.Err() != nil {
			finish(outcomeStopped, "stopped before admission: "+context.Cause(ctx).Error())
			return rec, r.retain(ctx, ev, rec, nil)
		}
		if opFault != "" {
			finish(outcomeBlocked, opFault)
			return rec, r.retain(ctx, ev, rec, nil)
		}
		if reason := balance.Check.Blocks(); reason != "" {
			finish(outcomeBlocked, reason)
			return rec, r.retain(ctx, ev, rec, nil)
		}
		if c := ev.clock; c.AbsOffsetS == nil {
			finish(outcomeBlocked, c.Flag)
			return rec, r.retain(ctx, ev, rec, nil)
		}

		a, err = r.ledger.AdmitAt(t.Name, admission.PurposeCell, 1+len(offsets), tok, st.PriceRevision(t.Name))
		var (
			changed *admission.PriceChanged
			refused *admission.Refusal
		)
		switch {
		case errors.As(err, &changed) && check == 1:
			continue
		case errors.As(err, &changed):
			finish(outcomeBlocked, fmt.Sprintf("%s: %v", priceChangedReason, changed))
			return rec, r.retain(ctx, ev, rec, nil)
		case errors.As(err, &refused):
			finish(outcomeStopped, (&routeStop{refused.Error()}).Error())
			return rec, r.retain(ctx, ev, rec, nil)
		case err != nil:
			return rec, err
		}
		break
	}
	var (
		pr  *probe.Record
		res *loadgen.Result
	)
	defer func() {
		rec.Sent = admission.WindowSent(pr, res)
		if serr := r.ledger.Settle(a, rec.Sent); serr != nil {
			settleOnly = err == nil
			err = errors.Join(err, serr)
		}
	}()

	if ev.ledger, err = evidence.ReadLedger(r.ledgerPath); err != nil {
		return rec, err
	}
	if pr, err = probe.Run(ctx, probe.Input{Target: t, CaseText: r.shape.UserText(run.Seed, len(offsets)), Timeout: time.Duration(cfg.Client.HTTPTimeoutS) * time.Second, Key: r.key, RootCAs: r.roots}); err != nil {
		return rec, err
	}
	pr.PromptTokens, pr.OutputTokens = pr.Shape.Reported()
	billStop := probeBilling(t, pr)
	probePath := filepath.Join(dir, probe.File)
	pb, err := probe.Encode(pr)
	if err == nil {
		err = replaceFile(probePath, pb)
	}
	if err != nil {
		if billStop != nil {
			rec.BillingRefusals = 1
			finish(outcomeStopped, billStop.Error())
		}
		return rec, err
	}
	ev.probePath, ev.probe = probePath, pr
	rec.ProbeStatus = pr.Request.Status
	if billStop != nil {
		rec.BillingRefusals = 1
		finish(outcomeStopped, billStop.Error())
		return rec, r.retain(ctx, ev, rec, nil)
	}
	probePrompt, probeOutput := pr.PromptTokens, pr.OutputTokens
	// A probe over the bounds stops the route on each return that skips
	// the ladder; after a ladder the post-ladder check covers it.
	probeBreach := pricingBreach(&cfg.Release.Shape, nil, probePrompt, probeOutput)
	skipLadder := func(outcome string, reasons ...string) {
		if probeBreach != nil {
			outcome, reasons = outcomeStopped, append([]string{probeBreach.Error()}, reasons...)
		}
		finish(outcome, reasons...)
	}
	if pr.Start.Blocked {
		stop, err := r.authFault(rec, pr.Request.Status)
		if err != nil {
			return rec, err
		}
		if stop != nil {
			skipLadder(outcomeStopped, stop.Error())
		} else {
			skipLadder(outcomeBlocked, pr.Start.Reason)
		}
		return rec, r.retain(ctx, ev, rec, nil)
	}
	interval := time.Duration(float64(time.Second) / cfg.Release.Ladder.StepRates(cfg.Release.BindingRPS)[0])
	if werr := waitUntil(ctx, pr.Request.DispatchUTC.Add(interval)); werr != nil {
		if terminated(ctx) && probeBreach == nil {
			finish(outcomeInterrupted, terminatedReason)
			return rec, nil
		}
		skipLadder(outcomeStopped, "stopped before the first dispatch: "+werr.Error())
		return rec, r.retain(ctx, ev, rec, nil)
	}
	due := r.dueAt(run)
	if now := r.now(); now.Sub(due) > schedule.StartTolerance {
		skipLadder(outcomeMissed, fmt.Sprintf("ladder not started: its epoch would fall %s after the cell's scheduled start at %s, beyond the %s start tolerance (SPEC-HOSTED §4); %s",
			now.Sub(due).Round(time.Second), due.Format(time.RFC3339), schedule.StartTolerance, probeSentNote(pr)))
		return rec, r.retain(ctx, ev, rec, nil)
	}

	if r.overLimits {
		allowances = nil
	}
	cellCtx, stop := context.WithCancelCause(ctx)
	defer stop(nil)
	var (
		canary    *loadgen.Canary
		canaryErr error
		decidedMu sync.Mutex
	)
	running := *rec
	if r.heapReset != nil {
		r.heapReset()
	}
	res, runErr := loadgen.Run(cellCtx, cfg, &loadgen.Hooks{
		LatestEpoch:     due.Add(schedule.StartTolerance),
		WriteAllowances: allowances,
		Cases:           cases,
		RootCAs:         r.roots,
		OnEpoch: func(e time.Time) {
			ev.live.setEpoch(e)
			canary, canaryErr = loadgen.StartCanary(cellCtx, e)
			if r.onEpoch != nil {
				r.onEpoch(e)
			}
		},
		OnDispatch: ev.live.dispatched,
		OnDone: func(q *loadgen.Request) {
			if s := billingRefusal(t, q.Status, q.ErrorBody, q.StreamError); s != nil {
				stop(s)
				decidedMu.Lock()
				if running.Decided == nil {
					running.Decided = &decidedLabel{Outcome: outcomeStopped, Reasons: []string{s.Error()}, BillingRefusals: running.BillingRefusals}
				}
				running.Decided.BillingRefusals++
				replaceJSON(path, &running) //nolint:errcheck
				decidedMu.Unlock()
			} else if e := clientExhausted(q); e != nil {
				stop(e)
			}
		},
	})
	if errors.Is(runErr, loadgen.ErrLateEpoch) {
		skipLadder(outcomeMissed, fmt.Sprintf("ladder not started: its epoch fell beyond the %s start tolerance after the cell's scheduled start at %s (SPEC-HOSTED §4); %s",
			schedule.StartTolerance, due.Format(time.RFC3339), probeSentNote(pr)))
		return rec, r.retain(ctx, ev, rec, nil)
	}
	var streams []loadgen.CanaryStream
	if canary != nil {
		streams = canary.Stop()
	}
	if res == nil {
		return rec, runErr
	}
	epoch := res.EpochWall.UTC()
	rec.EpochUTC = &epoch
	rec.Ladder, rec.Tripwires, rec.Interrupted = res.Ladder, res.Tripwires, res.Interrupted
	rec.AuthStatuses = countAuth(res.Requests)
	billed, billing := billingRefusals(t, res.Requests)
	rec.BillingRefusals += billed
	breach := pricingBreach(&cfg.Release.Shape, res.Requests, probePrompt, probeOutput)
	if res.Ladder != nil {
		for _, st := range res.Ladder.Steps {
			if st.Attempted {
				rec.Canary = append(rec.Canary, loadgen.SummarizeCanary(streams, st.StartNs, st.EndNs))
			}
		}
	}

	outcome, reasons := cellOutcome(res, runErr, context.Cause(cellCtx), ev.clock, canaryErr, billing, breach)
	finish(outcome, reasons...)
	if outcome == outcomeInterrupted {
		// The next start labels the cell (labelCell).
		ev.live.stop()
		return rec, replaceJSON(filepath.Join(dir, dispatchFile), newDispatchSeries(run, res))
	}
	return rec, r.retain(ctx, ev, rec, res)
}

// cellFiles are what a cell has recorded before its evidence is
// retained: the running dispatch series, the clock record, the start
// status, refresh record and balance, the operator records it read, the
// ledger position and the probe record, with what it withholds, where
// the cell reached them; refreshHeld is the refresh record as run, and
// opErrHeld the operator records or refreshed limits error, each kept
// in the retained store for a route with a confidential limit. A
// missed or interrupted cell that labelCell labels has no running
// series: own is its series as last written, lastUTC the latest time its
// records show it running, and dispatched whether it sent a ladder
// request.
type cellFiles struct {
	dir                    string
	run                    schedule.Run
	cfg                    *config.Config
	live                   *liveSeries
	clock                  *evidence.ClockRecord
	clockPath, statusStart string
	refreshPath            string
	refreshHeld            *evidence.StatusRecord
	opErrHeld              error
	balanceStart           string
	op                     *evidence.Operator
	ledger                 *evidence.LedgerRef
	probePath              string
	probe                  *probe.Record

	own        *dispatchSeries
	lastUTC    time.Time
	dispatched bool
}

// retain writes a finished cell's evidence: the final dispatch series,
// the end status and balance, the frame store, the probe's withheld
// values, the operator copies, the refresh record as run and the
// operator records or refreshed limits error where they are held, the
// configuration as loaded where it differs from the file as published,
// the attempts file, the manifest carrying the cell's label, the host's
// aggregate dispatch series, the inter-chunk gap histograms and the
// canary summaries, and the report pair. The end status and balance
// commands run to their own timeouts after ctx ends. A nil res is a
// cell with no ladder result: its attempts file and frame store are
// empty, its manifest carries no canary summary, and its epoch is the
// cell's start. A missed cell that never began has no end records and no
// concurrent runs. A stopped cell running in this process first writes
// its record, still running, with its decided label. A frame store that
// fails to write leaves the attempts file to be written and no manifest
// or report pair; the failure is returned after it.
func (r *route) retain(ctx context.Context, ev *cellFiles, rec *cellRecord, res *loadgen.Result) error {
	if ev.live != nil && rec.Outcome == outcomeStopped {
		held := *rec
		held.Outcome, held.Reasons, held.BillingRefusals = outcomeRunning, nil, 0
		held.Decided = &decidedLabel{Outcome: rec.Outcome, Reasons: slices.Clone(rec.Reasons), BillingRefusals: rec.BillingRefusals}
		if err := replaceJSON(filepath.Join(ev.dir, cellFile), &held); err != nil {
			return err
		}
	}
	ladder := res != nil
	if !ladder {
		res = &loadgen.Result{EpochWall: rec.StartUTC}
	}
	dispatchPath := filepath.Join(ev.dir, dispatchFile)
	own, from := ev.own, rec.StartUTC
	if ev.live != nil {
		ev.live.stop()
		own, from = newDispatchSeries(ev.run, res), ev.live.start
		if err := replaceJSON(dispatchPath, own); err != nil {
			return err
		}
	}
	var err error
	if ev.ledger == nil {
		if ev.ledger, err = evidence.ReadLedger(r.ledgerPath); err != nil {
			return err
		}
	}
	began := rec.Outcome != outcomeMissed || ev.live != nil
	var statusEnd, balanceEnd string
	if began {
		var serr, berr error
		ctx := context.WithoutCancel(ctx)
		if statusEnd, serr = evidence.WriteStatus(ev.dir, evidence.StatusEndFile, evidence.ReadStatus(ctx, r.status)); serr != nil {
			statusEnd = ""
		}
		if balanceEnd, berr = evidence.WriteStatus(ev.dir, evidence.BalanceEndFile, evidence.ReadBalance(ctx, r.balance)); berr != nil {
			balanceEnd = ""
		}
	}
	framesPath, ferr := evidence.WriteRunFrames(r.framesRoot, &ev.cfg.Target, res)
	if ferr == nil {
		ferr = ev.op.WriteCopies(filepath.Dir(framesPath))
	}
	if ferr == nil {
		ferr = evidence.WriteConfigCopy(filepath.Dir(framesPath), ev.cfg)
	}
	if ferr == nil && ev.probe != nil {
		_, ferr = probe.WriteRetained(filepath.Dir(framesPath), ev.probe)
	}
	if ferr == nil && ev.refreshHeld != nil {
		ferr = evidence.WriteRetainedRefresh(filepath.Dir(framesPath), ev.refreshHeld)
	}
	if ferr == nil && ev.opErrHeld != nil {
		ferr = evidence.WriteOperatorError(filepath.Dir(framesPath), ev.opErrHeld)
	}
	invalid := slices.Clone(rec.Reasons)
	if rec.Outcome == outcomeCounted {
		invalid = nil
	}
	attempts, err := evidence.WriteRun(ev.dir, ev.cfg, res, evidence.Options{RunFailures: invalid, Key: r.key})
	if err != nil {
		return errors.Join(ferr, err)
	}
	if ferr != nil {
		return ferr
	}
	artifacts := []string{attempts}
	if ev.refreshPath != "" {
		artifacts = append(artifacts, ev.refreshPath)
	}
	if ev.probePath != "" {
		artifacts = append(artifacts, ev.probePath)
	}
	artifacts = append(artifacts, dispatchPath)
	end, to := time.Now(), r.now().UTC()
	if ev.live == nil {
		end, to = ev.lastUTC, ev.lastUTC
	}
	if began {
		if rec.Concurrent, err = r.concurrent(rec.StartUTC, to); err != nil {
			return errors.Join(ferr, err)
		}
	}
	cell, err := r.cellEvidence(ev.dir, ev.run, rec)
	if err != nil {
		return errors.Join(ferr, err)
	}
	if cell.Dispatch, err = r.hostDispatch(from, end, own, cell.Concurrent); err != nil {
		return errors.Join(ferr, err)
	}
	cell.Outcome, cell.Reasons, cell.LadderStarted = rec.Outcome, rec.Reasons, ladder || ev.dispatched
	cell.RecordsComplete = ladder || !ev.dispatched
	cell.Gaps = evidence.StepGaps(res)
	if ladder {
		cell.Canary = rec.Canary
	}
	m, err := evidence.NewManifest(evidence.ManifestInput{
		Config:           ev.cfg,
		ConfigName:       r.configName,
		Target:           &ev.cfg.Target,
		Result:           res,
		Build:            r.build,
		Operator:         ev.op,
		Ledger:           ev.ledger,
		Clock:            ev.clock,
		ClockPath:        ev.clockPath,
		StatusStartPath:  ev.statusStart,
		StatusEndPath:    statusEnd,
		ArtifactPaths:    artifacts,
		BalanceStartPath: ev.balanceStart,
		BalanceEndPath:   balanceEnd,
		FramesRoot:       r.framesRoot,
		FramesPath:       framesPath,
		RunValid:         rec.Outcome == outcomeCounted,
		InvalidReasons:   invalid,
		Release:          cell,
		Key:              r.key,
	})
	if err != nil {
		return errors.Join(ferr, err)
	}
	if _, _, _, err := report.WriteHostedPair(ev.dir, ev.cfg.Raw, m); err != nil {
		return errors.Join(ferr, err)
	}
	return ferr
}

// cellOperator reads the operator file and every record it names again
// after the cell's refresh command ran (SPEC-HOSTED §4 drift inside the
// window), with each limits and eligibility record dated by its file's
// modification time. It refuses a failed command, a file that does not
// load, holds a confidential limit's value as recorded or as the route
// read it (withhold, Operator.CheckConfidential) or does not cover the
// build, and a limits or eligibility record whose file was not rewritten
// since the command started. A nil refresh reads the file as it stands.
func (r *route) cellOperator(refresh *evidence.StatusRecord) (*evidence.Operator, error) {
	if refresh != nil && refresh.Error != "" {
		return nil, fmt.Errorf("refresh command: %s", refresh.Error)
	}
	op, err := evidence.LoadOperator(r.opPath)
	if err != nil {
		return nil, err
	}
	op.Withhold(r.withheld)
	if err := op.CheckConfidential(&r.cfg.Target, r.cfg.Release); err != nil {
		return nil, err
	}
	if err := evidence.CheckSource(r.build, op); err != nil {
		return nil, err
	}
	if refresh != nil {
		if err := op.Refreshed(refresh.StartUTC); err != nil {
			return nil, err
		}
	}
	return op, nil
}

// operatorFault is a cellOperator or evidence.ReadRefreshedLimits error
// as a cell's reasons give it. On a route with a confidential limit the
// error, which can quote the operator file or the refresh output, is kept
// in ev for the retained store and operatorErrorHeld stands for it.
func (r *route) operatorFault(ev *cellFiles, err error) error {
	if !r.cfg.Target.Confidential() {
		return err
	}
	ev.opErrHeld = err
	return errors.New(operatorErrorHeld)
}

// labelCell writes the labelled manifest and report pair of a missed or
// interrupted cell (SPEC-HOSTED HA3 point 16), from what its directory
// holds: the clock record, start status and balance, refresh record,
// probe record and dispatch series the cell wrote, each start record it
// did not write read now (a clock record that does not decode counts as
// not written), and the operator file and its records as they
// stand (cellOperator, with no refresh). The empty attempts file is written first, so a label that
// fails part-way is never written again and the cell keeps its record.
// A frame store at the cell's start that holds no frame, left by the
// cell's own earlier retain, is removed before the label's is written.
func (r *route) labelCell(ctx context.Context, rec *cellRecord) error {
	run := rec.Run
	dir := r.cellDir(run)
	cfg := cellConfig(r.cfg, run.Seed, r.steps)
	if _, err := evidence.WriteRun(dir, cfg, &loadgen.Result{}, evidence.Options{Key: r.key}); err != nil {
		return err
	}
	if rec.Error != "" {
		rec.Reasons = append(rec.Reasons, "execution error: "+rec.Error)
	}
	ev := &cellFiles{dir: dir, run: run, cfg: cfg, clockPath: filepath.Join(dir, evidence.ClockFile)}
	if b, err := os.ReadFile(ev.clockPath); err == nil {
		ev.clock = &evidence.ClockRecord{}
		if json.Unmarshal(b, ev.clock) != nil {
			ev.clock = nil
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if ev.clock == nil {
		ev.clock = evidence.ReadClock(ctx, r.clock)
		if _, err := evidence.WriteClock(dir, ev.clock); err != nil {
			return err
		}
	}
	for _, s := range []struct {
		path *string
		name string
		read func(context.Context, []string) *evidence.StatusRecord
		args []string
	}{
		{&ev.statusStart, evidence.StatusStartFile, evidence.ReadStatus, r.status},
		{&ev.balanceStart, evidence.BalanceStartFile, evidence.ReadBalance, r.balance},
	} {
		*s.path = filepath.Join(dir, s.name)
		if _, err := os.Stat(*s.path); errors.Is(err, os.ErrNotExist) {
			if *s.path, err = evidence.WriteStatus(dir, s.name, s.read(ctx, s.args)); err != nil {
				return err
			}
		} else if err != nil {
			return err
		}
	}
	if p := filepath.Join(dir, probe.File); fileExists(p) {
		ev.probePath = p
	}
	if p := filepath.Join(dir, evidence.RefreshFile); fileExists(p) {
		ev.refreshPath = p
	}
	op, err := r.cellOperator(nil)
	if err != nil {
		op = r.op
		rec.Reasons = append(rec.Reasons, fmt.Sprintf("operator records not read when the cell was labelled: %v; the manifest carries the records read when the route started", r.operatorFault(ev, err)))
	}
	ev.op = op

	path := filepath.Join(dir, dispatchFile)
	switch b, err := os.ReadFile(path); {
	case err == nil:
		ev.own = &dispatchSeries{}
		if err := json.Unmarshal(b, ev.own); err != nil {
			return fmt.Errorf("dispatch: %s: %w", path, err)
		}
		if ev.own.Run != run {
			return fmt.Errorf("dispatch: %s is the series of %s %s attempt %d", path, ev.own.Run.Route, ev.own.Run.Label, ev.own.Run.Attempt)
		}
	case errors.Is(err, os.ErrNotExist):
		ev.own = newDispatchSeries(run, &loadgen.Result{EpochWall: rec.StartUTC})
		if err := replaceJSON(path, ev.own); err != nil {
			return err
		}
	default:
		return err
	}
	ev.lastUTC = rec.StartUTC
	later := func(t time.Time) {
		if t.After(ev.lastUTC) {
			ev.lastUTC = t
		}
	}
	if rec.EndUTC != nil {
		later(*rec.EndUTC)
	}
	if ev.own.ThroughUTC != nil {
		later(*ev.own.ThroughUTC)
	}
	for k, n := range ev.own.Counts {
		if n > 0 {
			ev.dispatched = true
			later(ev.own.StartUTC.Add(time.Duration(k+1) * time.Second))
		}
	}
	ev.dispatched = ev.dispatched || rec.EpochUTC != nil
	frames := evidence.FramesDir(r.framesRoot, rec.StartUTC)
	switch fi, err := os.Stat(filepath.Join(frames, evidence.FramesFile)); {
	case errors.Is(err, os.ErrNotExist) || err == nil && fi.Size() == 0:
		if err := os.RemoveAll(frames); err != nil {
			return err
		}
	case err != nil:
		return err
	}
	if err := r.retain(ctx, ev, rec, nil); err != nil {
		return err
	}
	return replaceJSON(filepath.Join(dir, cellFile), rec)
}

// terminatedReason is the reason of a cell SIGTERM interrupted.
const terminatedReason = "the process ended during the cell: SIGTERM"

// terminated reports whether ctx ended on SIGTERM (errTerminated).
func terminated(ctx context.Context) bool {
	return ctx.Err() != nil && errors.Is(context.Cause(ctx), errTerminated)
}

func fileExists(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}

// probeSentNote says whether pr's probe counts as sent, as the ledger
// settles it.
func probeSentNote(pr *probe.Record) string {
	if admission.ProbeSent(pr) > 0 {
		return "the probe was sent"
	}
	return "the probe reached no connection"
}

// cellOutcome classifies a run that reached the ladder. cause is the
// cell context's cause, nil when it was never cancelled; stops are the
// route stops judged after the ladder, nil where none applies. A route
// stop, or any cancellation other than SIGTERM's, EMFILE's or
// EADDRNOTAVAIL's, labels the cell stopped, except an operator abort that
// cut no ladder, which leaves the cell its own label (cellEnded holds the
// route after any operator abort); otherwise SIGTERM that cut the ladder
// interrupts the cell; otherwise a response whose
// reported model differs from the expected one labels the cell
// model_mismatch (SPEC-HOSTED §2); otherwise an EMFILE or EADDRNOTAVAIL
// error, a failed client-validity gate, a tripwire, a protocol other than
// HTTP/1.1, a flagged clock or a canary that did not start makes the cell
// client-invalid; otherwise the cell counts, with the reason the backoff
// rule ended its ladder, if it did.
func cellOutcome(res *loadgen.Result, runErr, cause error, clock *evidence.ClockRecord, canaryErr error, stops ...*routeStop) (string, []string) {
	var (
		stopped []string
		invalid []string
		term    bool
	)
	var rs *routeStop
	switch {
	case cause == nil:
		if runErr != nil {
			invalid = append(invalid, runErr.Error())
		}
	case errors.As(cause, &rs):
		stopped = append(stopped, rs.Error())
	case errors.Is(cause, errEMFILE), errors.Is(cause, errEADDRNOTAVAIL):
		invalid = append(invalid, cause.Error())
	case errors.Is(cause, errTerminated):
		term = res.Interrupted != nil
		if !term && runErr != nil {
			invalid = append(invalid, runErr.Error())
		}
	case errors.Is(cause, loadgen.ErrOperatorAbort) && res.Interrupted == nil:
		if runErr != nil {
			invalid = append(invalid, runErr.Error())
		}
	default:
		stopped = append(stopped, "stopped: "+cause.Error())
	}
	for _, s := range stops {
		if s != nil && !slices.Contains(stopped, s.Error()) {
			stopped = append(stopped, s.Error())
		}
	}
	for i := range res.Requests {
		if e := clientExhausted(&res.Requests[i]); e != nil && !slices.Contains(invalid, e.Error()) {
			invalid = append(invalid, e.Error())
		}
	}
	// A stopped run leaves requests unsent, which fails the whole run's
	// gate; its steps' own verdicts still stand.
	gates := []*loadgen.GateReport{&res.Gates}
	if res.Interrupted != nil && res.Ladder != nil {
		gates = nil
		for i := range res.Ladder.Steps {
			if g := res.Ladder.Steps[i].Gates; g != nil {
				gates = append(gates, g)
			}
		}
	}
	for _, g := range gates {
		if !g.Pass {
			reason := "client-validity gate failed (§2)"
			if !g.CPUMeasured {
				reason += ": host CPU unmeasured on this platform build"
			}
			invalid = append(invalid, reason)
			break
		}
	}
	if tw := res.Tripwires; tw != nil && tw.Fired {
		invalid = append(invalid, fmt.Sprintf("tripwire fired (SPEC-HOSTED HA3 point 16): %d dispatches against %d scheduled, at most %d in flight against limits %v",
			tw.Dispatches, tw.Scheduled, tw.MaxInFlight, tw.InFlightLimits))
	}
	if clock.Flag != "" {
		invalid = append(invalid, clock.Flag)
	}
	if canaryErr != nil {
		invalid = append(invalid, "loopback canary did not start: "+canaryErr.Error())
	}
	var ended []string
	if l := res.Ladder; l != nil && l.End != "" {
		ended = append(ended, fmt.Sprintf("ladder ended at step %d: %s", l.EndStep, l.End))
	}
	if res.ModelMismatches > 0 {
		invalid = append([]string{fmt.Sprintf("model mismatch (SPEC-HOSTED §2): %d requests reported a model other than the expected %q; reported %q",
			res.ModelMismatches, res.ExpectedModel, res.ReportedModels)}, invalid...)
	}
	switch {
	case len(stopped) > 0:
		return outcomeStopped, append(append(stopped, invalid...), ended...)
	case term:
		return outcomeInterrupted, []string{terminatedReason}
	case res.ModelMismatches > 0:
		return outcomeMismatch, append(invalid, ended...)
	case len(invalid) > 0:
		return outcomeInvalid, append(invalid, ended...)
	}
	return outcomeCounted, ended
}

// cellEvidence is the manifest's cell record, with the ceiling check's
// probe records copied into the cell's directory.
func (r *route) cellEvidence(dir string, run schedule.Run, rec *cellRecord) (*evidence.Cell, error) {
	c := &evidence.Cell{
		Run:               run,
		OffsetMinutes:     r.offsetMinutes,
		ScheduleSHA256:    r.scheduleSHA256,
		Concurrent:        rec.Concurrent,
		Admission:         r.verdict,
		CeilingTokens:     r.cfg.Release.Shape.CeilingTokens,
		Ceiling:           r.ceiling,
		Probes:            []evidence.FileRef{},
		AccountCreated:    r.accountCreated,
		PreWindowRequests: r.preWindow,
		BillingRefusals:   rec.BillingRefusals,
		Shape:             r.cfg.Release.Shape.Name,
		AccountGroup:      r.cfg.Release.AccountGroup,
	}
	if c.Concurrent == nil {
		c.Concurrent = []schedule.Run{}
	}
	names := make([]string, 0, len(r.ceilingProbes))
	for n := range r.ceilingProbes {
		names = append(names, n)
	}
	sort.Strings(names)
	for _, n := range names {
		p := filepath.Join(dir, n)
		if err := replaceFile(p, r.ceilingProbes[n]); err != nil {
			return nil, err
		}
		ref, err := evidence.HashFile(p, n)
		if err != nil {
			return nil, err
		}
		c.Probes = append(c.Probes, ref)
	}
	return c, nil
}

// concurrent lists the other routes' cells under the release output
// directory whose time between start and end, or now for one still
// running, overlaps [from, to).
func (r *route) concurrent(from, to time.Time) ([]schedule.Run, error) {
	paths, err := filepath.Glob(filepath.Join(r.out, "*", "*", cellFile))
	if err != nil {
		return nil, err
	}
	var out []schedule.Run
	for _, p := range paths {
		if filepath.Dir(filepath.Dir(p)) == filepath.Clean(r.dir) {
			continue
		}
		b, err := os.ReadFile(p)
		if err != nil {
			return nil, err
		}
		var c cellRecord
		if err := json.Unmarshal(b, &c); err != nil {
			return nil, fmt.Errorf("%s: %w", p, err)
		}
		if c.Outcome == outcomeMissed {
			continue
		}
		end := to
		if c.EndUTC != nil {
			end = *c.EndUTC
		}
		if c.StartUTC.Before(to) && end.After(from) {
			out = append(out, c.Run)
		}
	}
	slices.SortFunc(out, func(a, b schedule.Run) int { return a.Start.Compare(b.Start) })
	return out, nil
}
