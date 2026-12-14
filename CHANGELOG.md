# Changes to the rules in SPEC.md

Every change to a measurement or reporting rule in [SPEC.md](SPEC.md) since first publication, newest first. Section numbers (§) and symbols are SPEC.md's and are defined there. Among them, lambda_r is the per-replica arrival rate, fixed at 0.65 of the measured single-replica capacity lambda_max. Without a subscript, lambda is the total offered rate: 2 lambda_r in the two-replica variants and in the single-replica reference run, and 1 x lambda_r under process kill. T_inject is the configured fault-injection instant, and q is a quantile level. The fire anchor is the earlier of T_inject and the recorded actual fire time. TTFT and ITL are time to first token and inter-token latency, and TTR is time to recovery. The SLO (service-level objective) decides whether a request counts as good. G1 to G7 are the run-validity gates of §10, and AC4 is the §8 acceptance criterion for loss accounting. Other abbreviations: rps is requests per second, SSE is server-sent events (the streaming format) and RST is the TCP reset flag. Changes to the hosted protocol are in the amendment log in §0 of [SPEC-HOSTED.md](SPEC-HOSTED.md).

Entries dated before 15 September 2026 were compiled on that date from the commit history of SPEC.md, which is the primary record; `git log -p -- SPEC.md` shows each change. Each entry states the rule as that change left it, so an entry a later change supersedes is history and the newest entry for a rule is the one in force. A clause marked "replaced" with a date was replaced by the entry under that date. Wording, structure, status lines and code are in the git log.

## 2026-11-16: error-body read; hosted hand-off covers the arrival process

- §3: on a delivered non-200 status the error body is read for at most 1 s after the status and its first 4,096 bytes are kept; the connection is closed unless the whole body arrived within that read, in which case the client may reuse it.
- §6: for a release under SPEC-HOSTED.md hosted amendments 3 and 4 (HA3 and HA4), the hand-off to that document's §3 covers the arrival process as well as the rate, output ceiling, input length, timeout and body, and a request write that document's write limit refused fails the client-validity gate.

## 2026-10-19: hosted release publishes interval bands and an index table

- §3, §6: a release under SPEC-HOSTED.md hosted amendment 3 (HA3) publishes pointwise interval bands on each route's completion curve and an index table of counts per offered-load step with no ranking; its rate, request shape, timeout and body follow hosted amendment 1 (HA1) and HA3 (hand-off scope replaced 2026-11-16), and hosted G6 counts completion within HA3's 30 s deadline.

## 2026-10-02: process-kill variant added

- §1: the question covers a single replica restarted in place beside the two Kubernetes variants.
  - A third fault variant, process kill: SIGKILL (signal 9, which a process cannot catch) of the vLLM API server process delivered from the host, the same container restarted in place by the pinned on-failure restart policy, one replica without a Service at 1 x lambda_r, labelled "single-replica process kill".
  - The fire instant is the converted midpoint of a host-side bracket around the kill, and its uncertainty is recorded per run.
  - An in-flight request ending after the fire within the uncertainty plus a delivery allowance is reported indeterminate, and outcome counts without the indeterminate requests are reported beside the in-flight counts.
  - The layer-7 proxy requirement applies to the two-replica runs.
- §3: with one replica every in-flight request at fire is on the killed replica, so the in-flight loss fraction needs no attribution; errored in-flight requests are split by class.
- §5: under process kill the single-replica equilibrium is not applicable and the pre-fault baseline is the single replica's own.
  - The reported quantities are the outage (kill to replica-ready) and TTR to the pre-fault baseline.
  - The decomposition adds container start from the runtime's recorded start time and the log-derived API-server bring-up, engine-init, weight-load, torch.compile, compile-end-to-capture-end, engine-ready and server-ready boundaries pinned to vLLM 0.29.0 patterns from the 16 September 2026 start log, with CUDA-graph capture published as the logged duration.
  - Traffic-restored and routing propagation are not applicable.
  - Host times are converted by a recorded clock offset.
  - A process-kill campaign ends after its first invalid run and is published as halted.
- §6: process-kill pins: restart policy and container name, checked against the inspected container on every run, compile-cache location, and HF_HUB_OFFLINE (the Hugging Face Hub offline switch) unset; recorded before and after each run: the runtime's server version, the container's mounts, clock offset and bound, restart count and nvidia-smi fingerprint; the readiness-probe pin reads none and the runner's readiness wait replaces it.
- §7: the process-kill primary endpoint is the outage in seconds; three pre-registered process-kill claims (C1 API-server bring-up, C2 in-flight and outage outcomes, C3 compile-cache reuse) with their thresholds, derivations, refutation rules and an evaluation rule that pools every campaign started under this entry.
- §10: the process-kill variant runs on one standalone container under the same engine, model and GPU pins and the 16 September calibration; a changed engine, model or GPU pin triggers recalibration and the container pins do not; G1 reports not applicable for a one-replica target; the layer-7 proxy is deployed for the clean-delete and black-hole variants, and spot preemption is reported against those two.
- Appendix: a headline template for the process-kill variant.

## 2026-09-29: survivor cohort and recovery verdicts

- §1: the clean-delete entry says each in-flight failure is recorded under its §3 error class.
- §2: in the two receive-path checks, the client-side TTFT is compared with the server-side histogram read from the metric families kept per sample where `target.ttft_histogram` names it, and the loopback canary's event-time lag against the known schedule is reported as the bound on read-loop lag, the first-token and per-gap deviations beside it.
- §3: the survivor cohort is the fault-window requests attributed to the one replica that served the baseline beside the victim; survivor figures are computed over it, pooled fault-window figures carry pooled names, and no survivor figure is published without it.
- §5: a hold is certified only when every one of its windows is observed in full.
  - A candidate whose hold is cut off by the end of the series is reported unobserved, a verdict separate from not recovered.
  - An entry window cut by the end of the series is reported unobserved when it would reach the entry bar if each unobserved second carried the observed mean load, all of it judged good, and is otherwise not a candidate.
  - A cut window with no observed scheduled load is not a candidate.
- §5: partition-heal recovery is the first held entry at or after the heal anchor (the observed expiry, else the fire anchor plus the pinned duration), measured from the fire anchor; the raw threshold crossing is reported beside it and never as recovery.
- §10: the one-token-per-event check runs per window on every run: each completed request carrying a usage object has its content-event count compared with the reported completion token count, and the window's ITL is labelled inter-token only where that sample is non-empty and every request matched, inter-chunk otherwise.
- §10: G5 reports not applicable until the output of the `deploy/phase1` fingerprint scripts is wired into the gate.
- Appendix: the headline template labels the metric TTFT, and its fault-window slot is the survivor-cohort p50, or the pooled fault-window p50 where §3 publishes no survivor figure.

## 2026-09-15: calibration ramps and gauge coverage

- §3: the pinned HdrHistogram configuration is lowest discernible value 1 microsecond, highest trackable value at least the 600 s run timeout, 3 significant figures.
- §5: the Phase 1 single-replica reference run is offered 2 lambda_r over the §1 warm-up and baseline durations.
- §10: when the two calibration ramps agree within 10 percent of the larger value, lambda_max is the lower of the two.
- §10: a ramp step's waiting-queue mean is taken only when at least 90 percent of the samples expected at the pinned cadence landed inside its measured portion; a step short of that is not judged and the procedure stops as an execution error recorded in the trace. G7 applies the same 90 percent threshold per replica over the baseline window, and a replica below it fails coverage.
- §10: the proxy-validation tolerance, minimum event count and decision rule are pinned in a dated entry of this changelog before any spot-preemption comparison is published.

## 2026-09-14: G7 gauge pinned

- §6: the G7 gauge name (`vllm:num_requests_waiting` on vLLM, re-verified against the pinned version) and the 1 s sample cadence from the run epoch are pinned and recorded.
- §10: G7 is evaluated from the pinned gauge when `target.metrics_urls` names one Prometheus endpoint per replica; a replica with no baseline sample fails coverage (coverage condition replaced 2026-09-15); unset, G7 reports not applicable.

## 2026-09-13: mock throttle fault

- §2: the Phase 0 mock offers a throttle fault mode (429 on new requests) beside stall, error, stream-abort, slow-reload-on-reschedule and silent-hang.

## 2026-09-06: six error classes

- §3:
  - An errored request carries exactly one of six classes by stage: `reset` or `connect` before a status; `status_429` or `status_other` on a delivered non-200 status (redirects are not followed, so a 3xx is a delivered status and takes `status_other`); `empty_stream` (the [DONE] terminator with no prior content event), `reset` or `malformed_stream` (any other end before [DONE], a clean end included) on a 200 stream.
  - Before this change one class, `http_status`, held every delivered non-200 status, 429 included.
  - Where tests overlap, precedence is deadline (censored), then reset, then the residual class of the stage.
  - A delivered non-200 status is terminal even if the per-request deadline fires after it; failure time is the status arrival or the failing read; the error body is not read and the connection is closed (body and connection rule replaced 2026-11-16).
- §3: dispatched requests drain to their own deadline, so run end censors only an aborted run; a timeout after content events is censored and partial content never enters a latency histogram.
- §6: the separate hosted protocol covers at minimum request rate, run duration, prompt set, endpoint and model selection, the temporal sampling frame, the treatment of HTTP 429 responses and any provider-specific admission-control signals beyond their §3 classification, and any hosted SLO.

## 2026-08-25: G5 requires the fingerprint collector

- §10: G5 requires the nvidia-smi fingerprint collector and reports not applicable until that collector exists in Phase 1 (not-applicable condition replaced 2026-09-29).

## 2026-08-24: empty-stream error class

- §3: a 200 stream that terminates with no content event is errored (class `empty_stream`), counted in the window error rate and excluded from latency histograms (empty-stream test replaced 2026-09-06).

## 2026-08-21: Phase 1 attribution and calibration

- §1: Phase 1 victim attribution uses the pinned layer-7 proxy's upstream-endpoint response header and its request-ID-keyed access log; server-side per-replica counters serve the share gate only.
- §1: the guard window runs from 30 s before the fire anchor to T_inject, so an early fire lengthens it.
- §3: in-flight loss accounting counts the requests active on the killed replica at fire, classified by outcome.
- §3: a quantile crossing is tested in floating point with absolute tolerance 1e-9; the ceiling is final completion incidence plus the event-free survival remaining where the curve ends.
- §4: modal latency is the densest-bin centre of fault-window completions (bins 1 percent of the window median, 1 ms floor); baseline deviation is the n-minus-1 sample standard deviation; zero deviation reports signed infinity; fewer than two baseline completions or zero fault-window completions reports insufficient.
- §6: the pinned proxy configuration names the upstream-endpoint response header and the client request-ID header; the client pool carries an idle-provisioning floor of 4 connections per replica; the configuration `schema_version` is pinned at 1.
- §6: against a hosted target the completion token count is reported as a distribution where the response carries one and otherwise as not verifiable; the client-side SSE content event count is reported as a distribution either way.
- §7: p95 and p99 intervals are two-sided 95 percent distribution-free order-statistic intervals with normal-approximation binomial ranks, reported only where both ranks fall inside the completed sample.
- §10:
  - If the 2 rps coarse step fails, calibration is invalid and no lambda_max is recorded.
  - A third ramp decides by median when the two values differ by more than 10 percent of the larger.
  - Per-replica GPU clock and throttle-reason counters are recorded over the fault window beside G5.
  - The proxy-validation tolerance, minimum event count and decision rule are pinned by a numbered amendment before any spot-preemption comparison is published (numbered-amendment rule replaced 2026-09-15).
- §11: a cross-stack comparison requires the single-stack noise floor, a pre-registered two-sample minimum detectable effect and pointwise interval bands on the curves before any winner language.

## 2026-08-20: guard window, black-hole gates and capacity calibration

- §1: lambda_r is frozen at 0.65 of measured single-replica capacity and utilization is that ratio; occupancy gauges do not define the band.
- §1: per-request balancing means a request-aware layer-7 proxy; kube-proxy and Cilium's eBPF replacement are per-connection, and the regime is per-connection unless the pin documents layer 7. Phase 1 runs behind a pinned layer-7 proxy with proxy-level retries disabled (proxy scope replaced 2026-10-02).
- §1: characterization runs use open-loop Poisson arrivals at the pinned rate; deterministic arrivals are accepted for diagnostics.
- §1: Phase 0 victim attribution comes from the mock-only `X-Percentes-Replica` first-token header, so a request cut before its first token carries none; Phase 1 attribution comes from the server-side per-replica request counters (attribution source replaced 2026-08-21).
- §1, §6: the black-hole partition lasts a pinned 120 s set in configuration and expires automatically; a black-hole run fails when the cluster's node-monitor-grace-period is at or above 120 s; black-hole represents node loss only during the fault window and its recovery is labelled partition heal.
- §1, §10:
  - G3 (black-hole only) requires zero errored outcomes among victim-attributed in-flight requests with every non-completer censored at 30 s.
  - Packet-capture RST counts are reported and no gate uses them.
  - G4 requires a stale ready EndpointSlice window of at least 20 s and at least one post-T_inject connection or request observed routed to the stale endpoint inside it.
  - G3 or G4 failing or unobserved strips the node-loss label while the run stays valid.
  - Any other applicable gate failure invalidates the run.
- §1, §3, §5: the guard window starts 30 s before the fire anchor and ends at the anchor in §1 (window end replaced 2026-08-21) and at T_inject in §3; it is reported with the full per-window metric set and excluded from every baseline-derived quantity; window membership follows intended dispatch time, so a fault-terminated request intended in the guard window counts there and stays out of the fault window's error rate.
- §2:
  - Under Go, GC pause p99 under 1 ms during measurement windows joins the run-failing client-validity gate.
  - Connection and worker capacity exceed lambda times the 30 s timeout (timeout for a release replaced 2026-10-19).
  - Client-versus-server TTFT divergence and a loopback canary are reported per window and neither is run-failing.
  - Per replica and window the collector records the vLLM waiting and running gauges, KV-cache occupancy and GPU busy percent as context, reported not applicable, never inferred, where the pinned version does not emit a gauge.
- §3, §5: the fire anchor is the earlier of T_inject and the recorded actual fire time; TTR and the integrated goodput deficit are measured from it.
- §3: an uncrossed quantile is reported as greater than the horizon, with the ceiling, when final incidence plus outstanding censored mass reaches q (ceiling replaced 2026-08-21), and otherwise as unattainable; censoring arises only from the pinned timeout or run end, the generator drains every scheduled request, and a run-end censoring inside the horizon marks an aborted run that is not published.
- §3:
  - Completion-incidence curves and crossing times are published as point estimates with n, the count of requests behind each estimate; interval bands are required before any cross-provider or cross-stack comparison.
  - ITL histograms are gaps between SSE content events, labelled inter-token only where a one-token-per-event invariant is verified for the pinned server and otherwise inter-chunk.
  - Completions up to 50 ms past the 30 s horizon stay on the curve and quantiles are claimed only inside it (horizon for a release replaced 2026-10-19).
  - An inter-event gap below 1 microsecond is recorded as 1 microsecond.
- §4, §10: baseline goodput over the pre-fault window must be at least 0.99; below that the calibration is redone and G6 fails the run.
- §5:
  - Single-replica equilibrium is ratio-of-sums SLO goodput from the fire anchor plus R, the 10 s goodput window, to the earlier of pre-fault recovery entry or 600 s.
  - A window shorter than R, or with zero goodput, is not estimable and TTR is not applicable.
  - Phase 1 adds one single-replica no-fault reference run per (model, config) at identical load, prompts and timeout, published beside the plateau estimates and used by no gate.
  - Under black-hole the reschedule, container-start, weight-load and CUDA-graph segments are not applicable, and replica-ready and traffic-restored are partition-heal segments measured from partition expiry.
- §6:
  - Pinned and recorded: partition duration, pod toleration seconds, Deployment update strategy, PodDisruptionBudget presence, cluster-autoscaler status (absent or disabled) and per-run pod eviction.
  - Self-hosted and mock targets pin `ignore_eos` true; hosted targets pin it false with max_tokens 256 as a ceiling (ceiling for a release replaced 2026-10-19); a mismatched value refuses to load.
  - Against a hosted target the listed server-side pins report as not verifiable, completion tokens as a distribution (token-count rule replaced 2026-08-21), tokens-lost does not transfer, no hosted SLO is defined, only G2 and G6 are evaluable (G6 as completion within the 30 s timeout, published marked failed below 0.99; G6 timeout for a release replaced 2026-10-19), and the run is not a §1 run. No hosted measurement is published under this document; a pin-and-refuse hosted protocol is published before any provider data is collected.
- §6, §10:
  - lambda_max is measured by pod IP before characterization: double from 2 rps, then steps of 10 percent.
  - 30 s settle and 120 s measured per step.
  - A step passes at goodput at least 99 percent, queue mean at most 1.0 and a clean client gate.
  - The procedure runs twice with a median-deciding third ramp on more than 10 percent disagreement (disagreement calculation replaced 2026-08-21).
  - The full trace is published.
  - lambda_r is frozen at 0.65 lambda_max until a §6 pin changes (recalibration trigger for process kill replaced 2026-10-02).
- §8: AC4 also requires that no request intended in the baseline window is unresolved at actual fire, within the 50 ms maximum send skew.
- §10: G7 fails a run whose per-replica mean waiting-queue gauge over the baseline window exceeds 1.0, reported not applicable until the gauge scrape exists (not-applicable condition replaced 2026-09-14).
- Appendix: the headline template reports survivor TTFT degradation as the baseline-window p50 against the fault-window p50, conditional on completion (label and fault-window slot replaced 2026-09-29); it states 65 percent of measured single-replica capacity, calls black-hole a network partition, marks the time to single-replica equilibrium as clean delete, and adds a slot for the time to the two-replica pre-fault baseline.

## 2026-08-16: Aalen-Johansen replaces Kaplan-Meier

- §0: a configuration that weakens any pre-registered gate, tolerance or detector parameter does not load.
- §3 (adopted 2026-08-15, published in the spec 2026-08-16): the completion curve is the Aalen-Johansen cumulative incidence of completion; errors are competing terminal events at their failure times, and only requests with no terminal event by the pinned timeout or run end are censored. v0.1 used Kaplan-Meier with errors treated as censored. With no errors in a window the estimator equals one minus the Kaplan-Meier survival function.
- §3: a window whose error-plus-censored fraction exceeds 5 percent presents the completion-incidence curve beside any completed-only percentiles, with the caveat explicit.
- Report JSON, a separate document from the configuration file: `schema_version` 2, and `km_curve` is renamed `completion_incidence`.

## 2026-07-30: share band and goodput

- §1, §10: the 45 to 55 percent pre-fault share band is run-failing under per-request balancing and recorded under per-connection routing (one-replica scope replaced 2026-10-02); traffic reaching fewer replicas than declared fails the run in either regime. Phase 1 deploys an eBPF dataplane such as Cilium, which counts as per-request (dataplane rule replaced 2026-08-20). The client has no connection cap: pool capacity exceeds lambda times the pinned timeout, concurrency demand sets the open-connection count, reconnect on error, no request retries.
- §3: throughput is completions per second per window; goodput is the fraction of a window's scheduled requests completing within the §4 SLO, also reported as SLO-meeting completions per second.

## 2026-07-28: v0.1

- v0.1, first public version.
