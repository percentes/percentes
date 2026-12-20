// Package config defines the single Percentes run-configuration schema
// (SPEC.md is authoritative). One config file drives a run end to end:
// load generator, chaos orchestrator, mock server, metrics collector,
// recovery detector, and report generator all read sections of this file.
//
// The schema carries the SPEC.md §6 pins the Phase 0 profiles use and
// the §10 calibration block, present once lambda_max has been measured;
// the remaining Phase 1 infrastructure pins land with the Phase 1
// schema. Every gate, tolerance, and detector parameter that
// SPEC.md pre-registers is enforced by Validate(); a config that weakens
// a pinned number does not load.
package config

import (
	"strings"

	"github.com/percentes/percentes/internal/redact"
)

// Profile selects which validation regime applies.
//
//   - "experiment": the Phase 1 real-run profile. Phase durations (§1),
//     repetitions (§5), and topology (§1) are pinned exactly.
//   - "ac": the Phase 0 acceptance-criteria profile against the mock
//     (§8 reference conditions: lambda=20 rps). Phase durations may be
//     scenario-scale, but every normative pin is still enforced: client
//     timeout, retries, max_tokens, the service-level objective (SLO),
//     detector numbers and validity gates.
//   - "pilot": the SPEC-HOSTED HA2 descriptive pilot: two hosted
//     endpoints sent one literal request body at deterministic arrivals,
//     with no replicas, SLO, fault or §6 infrastructure pins.
//   - "release": one route of a SPEC-HOSTED HA3 or HA4 public
//     descriptive release: one hosted target sent its literal request
//     body (Shape S or Shape R) up the HA1 ladder as HA3 and HA4 modify
//     it, with no replicas, SLO, fault or §6 infrastructure pins.
type Profile string

const (
	ProfileExperiment Profile = "experiment"
	ProfileAC         Profile = "ac"
	ProfilePilot      Profile = "pilot"
	ProfileRelease    Profile = "release"
)

// Fault variants (§1). VariantMock is the Phase 0 injector family; the
// mock's fault modes are configured in Mock.FaultSchedule. VariantNone is
// a run with no injection, the shape of a hosted load run (§6).
// VariantProcessKill is a host-side SIGKILL of a single replica's server
// process, which the container runtime restarts in place.
const (
	VariantCleanDelete = "clean_delete"
	VariantBlackHole   = "black_hole"
	VariantMock        = "mock"
	VariantNone        = "none"
	VariantProcessKill = "process_kill"
)

// Pre-registered constants. These are the SPEC.md numbers; Validate()
// rejects configs that deviate. They are exported so other modules assert
// against the same single source.
const (
	// §6 / §2: client HTTP timeout is pinned at 30 s, retries at zero.
	PinnedClientTimeoutS = 30
	PinnedClientRetries  = 0

	// §6: output budget.
	PinnedMaxTokens = 256

	// §4: SLO thresholds.
	PinnedSLOTTFTMs = 1000
	PinnedSLOE2EMs  = 14000

	// §2: client-validity gate.
	PinnedSendSkewP99Ms  = 5
	PinnedSendSkewMaxMs  = 50
	PinnedClientCPUPct   = 70
	PinnedCPUWindowS     = 5
	PinnedGoGCPauseP99Ms = 1

	// §1: per-replica share gate.
	PinnedShareMinPct = 45
	PinnedShareMaxPct = 55

	// §10 G6: minimum pre-fault baseline goodput.
	PinnedBaselineGoodputMin = 0.99
	// §10 G7: per-replica mean of the waiting-queue gauge over the
	// baseline window, sampled at the pinned cadence.
	PinnedQueueGaugeMax        = 1.0
	PinnedQueueSampleIntervalS = 1

	// §10: single-replica capacity calibration (start rate, step timings,
	// fine-step and agreement fractions, goodput floor).
	PinnedCalibrationStartRPS      = 2.0
	PinnedCalibrationSettleS       = 30
	PinnedCalibrationMeasureS      = 120
	PinnedCalibrationFineStepFrac  = 0.10
	PinnedCalibrationAgreementFrac = 0.10
	PinnedCalibrationGoodputMin    = 0.99
	// §10: a waiting-queue mean over a window is taken only when at
	// least this fraction of the samples expected at the pinned cadence
	// landed inside it.
	PinnedQueueCoverageMin = 0.90
	// §10: lambda_r is frozen at this fraction of lambda_max.
	PinnedLambdaRFrac = 0.65

	// §5: recovery detector.
	PinnedDetectorWindowS  = 10
	PinnedDetectorEntryPct = 90
	PinnedDetectorExitPct  = 85
	PinnedDetectorHoldS    = 30

	// §1: experiment-profile phase durations (seconds).
	PinnedWarmupS             = 60
	PinnedBaselineS           = 300
	PinnedFaultWindowTimeoutS = 600
	PinnedCooldownS           = 60

	// §5: repetitions per (variant, config).
	PinnedRepetitions = 5

	// §1: topology, and connection provisioning multiplier.
	PinnedExperimentReplicas   = 2
	PinnedConnMultiplier       = 4
	PinnedAmbientRateRPS       = 20  // §8 AC-suite reference lambda
	PinnedInjectionToleranceMs = 500 // §8 AC3

	// §1 process-kill variant: one replica, restarted in place under the
	// pinned container restart policy (§6).
	PinnedProcessKillReplicas    = 1
	PinnedContainerRestartPolicy = "on-failure"

	// §1 black-hole runtime assertion (ii) / §10 G4: the dead pod must
	// remain in ready EndpointSlices for at least this long or the run is
	// downgraded to clean-variant-equivalent.
	PinnedEndpointStalenessMinS = 20

	// §1: black-hole partition duration, pre-armed expiry. It must
	// exceed the cluster's recorded node-monitor-grace-period.
	PinnedPartitionDurationS = 120

	// §3: one pinned HdrHistogram configuration across all runs and windows.
	PinnedHistogramUnit       = "us"
	PinnedHistogramLowest     = 1
	PinnedHistogramSigFigs    = 3
	PinnedHistogramMinHighest = int64(PinnedFaultWindowTimeoutS) * 1_000_000 // ≥ run timeout

	// SPEC-HOSTED HA2 pilot: two endpoints, one request every 10 s
	// over a 60 s warm-up and a 1,200 s measured window, a 4,096-token
	// completion ceiling (§3), and the SPEC-HOSTED §3 connection floor.
	PinnedPilotTargets           = 2
	PinnedPilotRateRPS           = 0.1
	PinnedPilotWarmupS           = 60
	PinnedPilotMeasuredS         = 1200
	PinnedPilotCompletionCeiling = 4096
	PinnedPilotConnections       = 32

	// SPEC-HOSTED HA2 §3: a request in flight beyond this many trips the
	// in-flight tripwire.
	PinnedPilotInFlightTripwire = 4

	// SPEC-HOSTED §9: a hosted run whose client clock offset against its
	// time-synchronization source at run start exceeds this does not
	// count.
	PinnedClockOffsetMaxS = 60

	// SPEC-HOSTED HA3 points 5 and 7 as HA4 amends them: paced arrivals,
	// a 60 s warm-up at the first step, 240 s measured per step, a 90 s
	// drain after every step; a 30 s deadline and a 90 s hard timeout;
	// load.connections 32 added to the provision from the top step.
	PinnedReleaseArrivalProcess = "deterministic"
	PinnedReleaseWarmupS        = 60
	PinnedReleaseStepS          = 240
	PinnedReleaseDrainS         = 90
	PinnedReleaseDeadlineS      = 30
	PinnedReleaseHardTimeoutS   = 90
	PinnedReleaseConnections    = 32

	// SPEC-HOSTED HA5: four connections opened ahead on a route that
	// declares them, each replaced once held for 30 s.
	PinnedReleaseConnectionsAhead = 4
	PinnedReleaseAheadMaxAgeS     = 30

	// SPEC-HOSTED HA3 point 6: the rate a route runs at most under a
	// ruling on a documented dimension with no published value.
	PinnedReleaseUnpublishedCapRPS = 0.5
)

// Pre-registered sweep grids (§4 SLO sweep, §5 detector sensitivity).
var (
	PinnedSLOSweepTTFTMs = []int{800, 1000, 1500}
	PinnedSLOSweepE2EMs  = []int{12000, 14000, 18000}

	PinnedSensitivityEntryPct = []int{85, 90, 95}
	PinnedSensitivityWindowS  = []int{5, 10, 20}
	PinnedSensitivityHoldS    = []int{15, 30, 60}

	// SPEC-HOSTED HA4: the ladder's steps in ascending order, as fractions
	// of the route's binding rate.
	PinnedReleaseStepFractions = []float64{0.25, 0.5, 0.75, 0.9, 1}

	// SPEC-HOSTED HA3 point 7 and HA4: each request shape's input bound,
	// its output ceiling and its one fallback. A Shape R route declares
	// whether it may run at the fallback.
	PinnedReleaseShapes = []ShapePin{
		{Name: ShapeS, InputBoundTokens: 1200, Ceiling: 512, Fallback: 1024},
		{Name: ShapeR, InputBoundTokens: 128, Ceiling: 16, Fallback: 256, DeclaresFallback: true},
	}
)

// Config is the root of the run configuration.
type Config struct {
	SchemaVersion int     `yaml:"schema_version" json:"schema_version"`
	Profile       Profile `yaml:"profile" json:"profile"`

	Run              Run              `yaml:"run" json:"run"`
	Load             Load             `yaml:"load" json:"load"`
	Client           Client           `yaml:"client" json:"client"`
	SLO              SLO              `yaml:"slo" json:"slo"`
	Histogram        Histogram        `yaml:"histogram" json:"histogram"`
	RecoveryDetector RecoveryDetector `yaml:"recovery_detector" json:"recovery_detector"`
	ClientValidity   ClientValidity   `yaml:"client_validity" json:"client_validity"`
	ShareGate        ShareGate        `yaml:"share_gate" json:"share_gate"`
	Target           Target           `yaml:"target" json:"target"`
	Fault            Fault            `yaml:"fault" json:"fault"`
	Pins             Pins             `yaml:"pins" json:"pins"`

	// Mock configures the Phase 0 mock inference server. Required when
	// fault.variant is "mock"; must be absent otherwise.
	Mock *Mock `yaml:"mock,omitempty" json:"mock,omitempty"`

	// Calibration records the §10 result the experiment runs at (§6).
	// Absent until calibration has run.
	Calibration *Calibration `yaml:"calibration,omitempty" json:"calibration,omitempty"`

	// Pilot carries the pilot profile's request body and endpoints.
	// Required under that profile and absent otherwise.
	Pilot *Pilot `yaml:"pilot,omitempty" json:"pilot,omitempty"`

	// Release carries the release profile's ladder and shape. Required
	// under that profile and absent otherwise.
	Release *Release `yaml:"release,omitempty" json:"release,omitempty"`

	// Raw holds the configuration file bytes as parsed. The report's
	// config hash covers the file as published (Published).
	Raw []byte `yaml:"-" json:"-"`
}

// Redacted returns a shallow copy for publication with userinfo, query and
// fragment removed from the target and metrics endpoints. Raw, the hashed
// file bytes, is not carried.
func (c *Config) Redacted() *Config {
	out := *c
	out.Target.BaseURL = redact.URL(c.Target.BaseURL)
	if len(c.Target.MetricsURLs) > 0 {
		out.Target.MetricsURLs = make([]string, len(c.Target.MetricsURLs))
		for i, u := range c.Target.MetricsURLs {
			out.Target.MetricsURLs[i] = redact.URL(u)
		}
	}
	out.Raw = nil
	return &out
}

// Calibration is the recorded §10 calibration: lambda_max as measured,
// lambda_r at the pinned fraction of it, and the SHA-256 of the
// published trace.
type Calibration struct {
	LambdaMaxRPS float64 `yaml:"lambda_max_rps" json:"lambda_max_rps"`
	LambdaRRPS   float64 `yaml:"lambda_r_rps" json:"lambda_r_rps"`
	TraceSHA256  string  `yaml:"trace_sha256" json:"trace_sha256"`
}

// Run identifies the run and fixes its phase structure (§1).
type Run struct {
	Name        string `yaml:"name" json:"name"`
	Seed        int64  `yaml:"seed" json:"seed"`
	Repetitions int    `yaml:"repetitions" json:"repetitions"`
	Phases      Phases `yaml:"phases" json:"phases"`
}

// Phases are the §1 load-profile phases, in seconds. Warm-up is discarded.
type Phases struct {
	WarmupS             float64 `yaml:"warmup_s" json:"warmup_s"`
	BaselineS           float64 `yaml:"baseline_s" json:"baseline_s"`
	FaultWindowTimeoutS float64 `yaml:"fault_window_timeout_s" json:"fault_window_timeout_s"`
	CooldownS           float64 `yaml:"cooldown_s" json:"cooldown_s"`
}

// Load is the open-loop load profile (§1).
type Load struct {
	RateRPS           float64 `yaml:"rate_rps" json:"rate_rps"`
	ArrivalProcess    string  `yaml:"arrival_process" json:"arrival_process"` // "poisson" | "deterministic"
	InputLengthTokens int     `yaml:"input_length_tokens" json:"input_length_tokens"`
	MaxTokens         int     `yaml:"max_tokens" json:"max_tokens"` // pinned 256 (§6)
	// IgnoreEOS is pinned true for self-hosted and mock targets and false
	// for hosted targets, which omit the vLLM extension on the wire (§6).
	IgnoreEOS      bool `yaml:"ignore_eos" json:"ignore_eos"`
	UniquePrefixes bool `yaml:"unique_prefixes" json:"unique_prefixes"` // pinned true (§6)
	// Connections is a minimum idle-provisioning floor (≥ 4 × replica
	// count) added to the demand-driven pool, which is uncapped per §1
	// (internal/loadgen provisions 2 × rate × 30 s).
	Connections int `yaml:"connections" json:"connections"`
	// ConnectionsAhead is the number of TLS connections held open to the
	// target with no request written on them, for requests to take
	// (SPEC-HOSTED HA5); absent (0) holds none.
	ConnectionsAhead int `yaml:"connections_ahead,omitempty" json:"connections_ahead,omitempty"`
}

// Client pins client behavior and placement (§2, §6).
type Client struct {
	HTTPTimeoutS int       `yaml:"http_timeout_s" json:"http_timeout_s"` // pinned 30
	Retries      int       `yaml:"retries" json:"retries"`               // pinned 0
	Placement    Placement `yaml:"placement" json:"placement"`
}

// NodeClass is the load-generator node's provisioning class (§6). The
// experiment profile pins it to NodeClassNonSpot so preemption and
// scheduling jitter on the client host cannot perturb the send timeline.
type NodeClass string

const (
	NodeClassSpot    NodeClass = "spot"
	NodeClassNonSpot NodeClass = "non-spot"
)

// Placement records where the load generator runs (§6: dedicated non-spot
// node, same zone and subnet); RecordRTT declares that the round-trip time
// is recorded in the environment table, which the harness does not measure.
type Placement struct {
	DedicatedNode bool      `yaml:"dedicated_node" json:"dedicated_node"`
	NodeClass     NodeClass `yaml:"node_class" json:"node_class"` // "non-spot" in experiment profile
	Zone          string    `yaml:"zone" json:"zone"`
	Subnet        string    `yaml:"subnet" json:"subnet"`
	RecordRTT     bool      `yaml:"record_rtt" json:"record_rtt"`
}

// SLO is the pre-registered SLO (§4) plus the goodput-versus-threshold sweep.
type SLO struct {
	TTFTMs int      `yaml:"ttft_ms" json:"ttft_ms"` // pinned 1000
	E2EMs  int      `yaml:"e2e_ms" json:"e2e_ms"`   // pinned 14000
	Sweep  SLOSweep `yaml:"sweep" json:"sweep"`
}

type SLOSweep struct {
	TTFTMs []int `yaml:"ttft_ms" json:"ttft_ms"` // pinned {800,1000,1500}
	E2EMs  []int `yaml:"e2e_ms" json:"e2e_ms"`   // pinned {12000,14000,18000}
}

// Histogram is the one pinned HdrHistogram configuration used for every
// window of every run (§3), enabling lossless merge. Values are recorded
// via recordValue() only; coordinated-omission correction APIs forbidden.
type Histogram struct {
	Unit                   string `yaml:"unit" json:"unit"` // pinned "us"
	LowestDiscernibleValue int64  `yaml:"lowest_discernible_value" json:"lowest_discernible_value"`
	HighestTrackableValue  int64  `yaml:"highest_trackable_value" json:"highest_trackable_value"` // ≥ run timeout
	SignificantFigures     int    `yaml:"significant_figures" json:"significant_figures"`
}

// RecoveryDetector carries the §5 pre-registered detector parameters and
// the sensitivity sweep grid.
type RecoveryDetector struct {
	WindowS     int              `yaml:"window_s" json:"window_s"`   // R, pinned 10
	EntryPct    int              `yaml:"entry_pct" json:"entry_pct"` // X, pinned 90
	ExitPct     int              `yaml:"exit_pct" json:"exit_pct"`   // pinned 85
	HoldS       int              `yaml:"hold_s" json:"hold_s"`       // H, pinned 30
	Sensitivity SensitivitySweep `yaml:"sensitivity" json:"sensitivity"`
}

type SensitivitySweep struct {
	EntryPct []int `yaml:"entry_pct" json:"entry_pct"` // pinned {85,90,95}
	WindowS  []int `yaml:"window_s" json:"window_s"`   // pinned {5,10,20}
	HoldS    []int `yaml:"hold_s" json:"hold_s"`       // pinned {15,30,60}
}

// ClientValidity is the §2 run-failing client-validity gate.
type ClientValidity struct {
	SendSkewP99Ms  int `yaml:"send_skew_p99_ms" json:"send_skew_p99_ms"`     // pinned 5
	SendSkewMaxMs  int `yaml:"send_skew_max_ms" json:"send_skew_max_ms"`     // pinned 50
	MaxCPUPct      int `yaml:"max_cpu_pct" json:"max_cpu_pct"`               // pinned 70
	CPUWindowS     int `yaml:"cpu_window_s" json:"cpu_window_s"`             // pinned 5
	GoGCPauseP99Ms int `yaml:"go_gc_pause_p99_ms" json:"go_gc_pause_p99_ms"` // pinned 1
}

// ShareGate is the §1 per-replica request-share validity gate.
type ShareGate struct {
	MinPct int `yaml:"min_pct" json:"min_pct"` // pinned 45
	MaxPct int `yaml:"max_pct" json:"max_pct"` // pinned 55
}

// Target describes the system under test.
type Target struct {
	BaseURL  string `yaml:"base_url" json:"base_url"`
	Replicas int    `yaml:"replicas" json:"replicas"`
	// ModelName is the model requested from the target. Empty selects the
	// mock's fixed model; real deployments (self-hosted vLLM or hosted
	// endpoints) set it and it is recorded as a §6 pin in the report.
	ModelName string `yaml:"model_name" json:"model_name"`
	// Hosted marks a managed OpenAI-compatible endpoint: the request body
	// omits vLLM-only extensions (ignore_eos) and a key is required via
	// APIKeyEnv.
	Hosted bool `yaml:"hosted" json:"hosted"`
	// APIKeyEnv names the environment variable holding the key.
	// Only the variable NAME is configuration, so configs stay publishable;
	// the value is resolved at run start and never recorded.
	APIKeyEnv string `yaml:"api_key_env" json:"api_key_env"`
	// AuthHeader names the one header that carries the key: AuthBearer
	// (the default when empty), AuthXAPIKey or AuthAPIKey.
	AuthHeader string `yaml:"auth_header,omitempty" json:"auth_header,omitempty"`
	// Body is the complete request body as literal JSON holding
	// PilotCaseSlot once; each request sends LiteralBody with its case
	// text.
	Body string `yaml:"body,omitempty" json:"body,omitempty"`
	// MetricsURLs are the replicas' Prometheus text endpoints, one per
	// replica, sampled over the baseline window for G7 (§10). Empty
	// leaves G7 reported not applicable.
	MetricsURLs []string `yaml:"metrics_urls,omitempty" json:"metrics_urls,omitempty"`
	// QueueGauge is the waiting-queue gauge name to read from each
	// endpoint; a §6 pin recorded with the run. vLLM exposes
	// vllm:num_requests_waiting; the mock exposes
	// percentes_mock_requests_waiting.
	QueueGauge string `yaml:"queue_gauge,omitempty" json:"queue_gauge,omitempty"`
	// MetricsFamilies are the metric families kept from each endpoint
	// beside the gauge, once a second, and reduced per window (§2),
	// recorded with the run. Each command checks the names against every
	// endpoint before its first request.
	MetricsFamilies []string `yaml:"metrics_families,omitempty" json:"metrics_families,omitempty"`
	// TTFTHistogram names the server-side time-to-first-token histogram,
	// in seconds, among MetricsFamilies for the §2 receive-path comparison.
	TTFTHistogram string `yaml:"ttft_histogram,omitempty" json:"ttft_histogram,omitempty"`
	// ResponseHeaders lists the response headers recorded per request,
	// matched without regard to case; an entry ending in "*" matches a
	// name prefix. Empty records none.
	ResponseHeaders []string `yaml:"response_headers,omitempty" json:"response_headers,omitempty"`
	// ResponseShape names the stream-chunk fields read per request; nil
	// reads the OpenAI chat-completion chunk with no reasoning field. A
	// Messages target has none.
	ResponseShape *ResponseShape `yaml:"response_shape,omitempty" json:"response_shape,omitempty"`

	// The fields below are set on pilot.targets entries and on the
	// release profile's target only.

	// Name labels the endpoint.
	Name string `yaml:"name,omitempty" json:"name,omitempty"`
	// EndpointURL is the complete request URL, in place of BaseURL plus
	// /v1/chat/completions; nothing is appended to it.
	EndpointURL string `yaml:"endpoint_url,omitempty" json:"endpoint_url,omitempty"`
	// Params are the generation settings added to pilot.body; pilot
	// targets only.
	Params *Params `yaml:"params,omitempty" json:"params,omitempty"`
	// NotApplied lists settings the other endpoint sends that this one
	// does not support. On the release profile's target it lists the
	// body parameters of SPEC-HOSTED HA3 point 3 that the target rejects,
	// which target.body omits.
	NotApplied []string `yaml:"not_applied,omitempty" json:"not_applied,omitempty"`
	// Probe configures the pre-run probe's limits read and start gate.
	Probe *TargetProbe `yaml:"probe,omitempty" json:"probe,omitempty"`

	// The fields below are set on the release profile's target only.

	// Adapter is the streaming request shape: AdapterChatCompletions or
	// AdapterMessages (SPEC-HOSTED HA3 point 2).
	Adapter string `yaml:"adapter,omitempty" json:"adapter,omitempty"`
	// IPFamily is the one address family every connection to the target
	// dials, 4 (IPv4) or 6 (IPv6); absent (0) dials either.
	IPFamily int `yaml:"ip_family,omitempty" json:"ip_family,omitempty"`
	// Limits records every limit the ceiling rule reads for the route
	// (SPEC-HOSTED HA3 point 6).
	Limits []Limit `yaml:"limits,omitempty" json:"limits,omitempty"`
	// UnpublishedLimits records the operator's rulings on dimensions the
	// provider documents with no published value; each caps the route at
	// PinnedReleaseUnpublishedCapRPS (SPEC-HOSTED HA3 point 6).
	UnpublishedLimits []UnpublishedLimit `yaml:"unpublished_limits,omitempty" json:"unpublished_limits,omitempty"`
	// RetainedHeaders lists the recorded response headers whose values the
	// provider's terms keep unpublished, in the form of ResponseHeaders:
	// the attempts file and the probe records carry RetainedHeaderValue in
	// place of each value, and the frame store keeps the values
	// (SPEC-HOSTED HA3 point 15).
	RetainedHeaders []string `yaml:"retained_headers,omitempty" json:"retained_headers,omitempty"`
	// Naming records how the route's provider may be named.
	Naming *Naming `yaml:"naming,omitempty" json:"naming,omitempty"`
	// StatusDocs records the provider's documented meaning of HTTP
	// statuses, printed beside each status line of the per-step tables.
	StatusDocs []StatusDoc `yaml:"status_docs,omitempty" json:"status_docs,omitempty"`
	// ErrorDocs records the provider's documented meaning of in-band
	// error types, printed beside each in-band error line.
	ErrorDocs []ErrorDoc `yaml:"error_docs,omitempty" json:"error_docs,omitempty"`
	// BillingRefusals records the responses the provider documents as its
	// spend-limit or exhausted-balance refusal; one stops the route's
	// process (SPEC-HOSTED HA3 point 16).
	BillingRefusals []BillingRefusal `yaml:"billing_refusals,omitempty" json:"billing_refusals,omitempty"`
	// BalanceUnavailable records the operator's ruling under which a cell
	// starts without a balance amount; without it, a balance command
	// that prints unavailable blocks the cell's start.
	BalanceUnavailable *BalanceUnavailable `yaml:"balance_unavailable,omitempty" json:"balance_unavailable,omitempty"`
	// Retention records whether the frame store keeps the route's model
	// output and the terms that setting rests on.
	Retention *Retention `yaml:"retention,omitempty" json:"retention,omitempty"`
	// ReportedModel records the identifier the route's responses carry in
	// place of model_name, where the provider's model documentation names
	// both as one fixed build (SPEC-HOSTED §2 reported identifier).
	ReportedModel *ReportedModel `yaml:"reported_model,omitempty" json:"reported_model,omitempty"`
}

// ResponseShape names where a target's stream chunks carry each field.
// Content and Reasoning are keys of choices[0].delta. Model, Usage, Error
// and Refusal are paths from the chunk root, segments joined by ".", where
// a segment of digits indexes an array. An empty field takes its default.
type ResponseShape struct {
	// Content is the visible-answer key (default "content").
	Content string `yaml:"content,omitempty" json:"content,omitempty"`
	// Reasoning lists the keys recorded as reasoning, apart from the
	// visible answer (default none).
	Reasoning []string `yaml:"reasoning,omitempty" json:"reasoning,omitempty"`
	// Model is the reported model id (default "model").
	Model string `yaml:"model,omitempty" json:"model,omitempty"`
	// Usage lists where a usage object may appear (default "usage").
	Usage []string `yaml:"usage,omitempty" json:"usage,omitempty"`
	// Error lists where an in-band error object may appear (default
	// "error").
	Error []string `yaml:"error,omitempty" json:"error,omitempty"`
	// Refusal lists where a refusal field may appear (default none).
	Refusal []string `yaml:"refusal,omitempty" json:"refusal,omitempty"`
}

// Shape returns the target's response shape with defaults filled in.
func (t *Target) Shape() ResponseShape {
	s := ResponseShape{Content: "content", Model: "model", Usage: []string{"usage"}, Error: []string{"error"}}
	if t.ResponseShape == nil {
		return s
	}
	if t.ResponseShape.Content != "" {
		s.Content = t.ResponseShape.Content
	}
	s.Reasoning = t.ResponseShape.Reasoning
	if t.ResponseShape.Model != "" {
		s.Model = t.ResponseShape.Model
	}
	if len(t.ResponseShape.Usage) > 0 {
		s.Usage = t.ResponseShape.Usage
	}
	if len(t.ResponseShape.Error) > 0 {
		s.Error = t.ResponseShape.Error
	}
	s.Refusal = t.ResponseShape.Refusal
	return s
}

// credentialHeaders are never recorded, whatever the allowlist says.
var credentialHeaders = []string{"Authorization", "Proxy-Authorization", "Cookie", "Set-Cookie", "X-Api-Key", "Api-Key"}

// CredentialHeader reports whether name carries a credential.
func CredentialHeader(name string) bool {
	for _, c := range credentialHeaders {
		if strings.EqualFold(name, c) {
			return true
		}
	}
	return false
}

// HeaderAllowed reports whether a response header name matches an entry
// of target.response_headers and carries no credential.
func HeaderAllowed(allow []string, name string) bool {
	if CredentialHeader(name) {
		return false
	}
	for _, e := range allow {
		if headerMatch(e, name) {
			return true
		}
	}
	return false
}

// RequestIDHeader reports whether name identifies a request: without
// regard to case, "-" or "_", it ends in "requestid" (X-Request-Id,
// x-amzn-RequestId) and contains no "ratelimit".
func RequestIDHeader(name string) bool {
	n := strings.NewReplacer("-", "", "_", "").Replace(strings.ToLower(name))
	return strings.HasSuffix(n, "requestid") && !strings.Contains(n, "ratelimit")
}

// RetainedHeaderValue stands in the attempts file and the probe records
// for each value of a header target.retained_headers names.
const RetainedHeaderValue = "[retained]"

// HeaderRetained reports whether a response header name matches an entry
// of target.retained_headers.
func (t *Target) HeaderRetained(name string) bool {
	for _, e := range t.RetainedHeaders {
		if headerMatch(e, name) {
			return true
		}
	}
	return false
}

// headerCovers reports whether every name entry matches also matches
// allowlist entry a.
func headerCovers(a, entry string) bool {
	if p, ok := strings.CutSuffix(a, "*"); ok {
		name := strings.TrimSuffix(entry, "*")
		return len(name) >= len(p) && strings.EqualFold(name[:len(p)], p)
	}
	return !strings.HasSuffix(entry, "*") && strings.EqualFold(a, entry)
}

func headerMatch(entry, name string) bool {
	if p, ok := strings.CutSuffix(entry, "*"); ok {
		return len(name) >= len(p) && strings.EqualFold(name[:len(p)], p)
	}
	return strings.EqualFold(entry, name)
}

// Fault is the orchestrator plan (§1, §2). Timestamps for armed/fire/expiry
// are recorded by the orchestrator at run time, not configured.
type Fault struct {
	Variant string `yaml:"variant" json:"variant"`
	// TInjectOffsetS is T_inject as an offset in seconds from the start of
	// the measured run (end of warm-up). §1 pins the phase sequence with
	// the fault immediately after the baseline: in the experiment profile
	// this must equal baseline_s exactly; in the ac profile it must be
	// ≥ baseline_s so windows never straddle T_inject (§3).
	TInjectOffsetS float64 `yaml:"t_inject_offset_s" json:"t_inject_offset_s"`
	// InjectionToleranceMs is the AC3 assertion bound; pinned 500.
	InjectionToleranceMs int `yaml:"injection_tolerance_ms" json:"injection_tolerance_ms"`
	// EndpointStalenessMinS is the §1(ii)/§10 G4 black-hole gate: minimum
	// observed ready-EndpointSlice staleness window; pinned 20.
	EndpointStalenessMinS int `yaml:"endpoint_staleness_min_s" json:"endpoint_staleness_min_s"`
	// PartitionDurationS is the black-hole pre-armed expiry; pinned 120 and
	// above the recorded node-monitor-grace-period (§1). The injector
	// takes the duration from here, never from a command-line flag.
	PartitionDurationS int `yaml:"partition_duration_s,omitempty" json:"partition_duration_s,omitempty"`
}

// Pins is the §6 configuration-control pin list the Phase 0 schema
// carries. Every field is required except Container, which the
// process-kill variant requires and every other variant omits. Phase 0
// (mock) configs record explicit "n/a-phase0-mock" values rather than
// omitting fields, and Phase 1 replaces the placeholders with real pins;
// the calibration values live in Config.Calibration, and the remaining
// Phase 1 infrastructure pins land with the Phase 1 schema.
type Pins struct {
	VLLM       VLLMPins       `yaml:"vllm" json:"vllm"`
	Model      ModelPins      `yaml:"model" json:"model"`
	Engine     EnginePins     `yaml:"engine" json:"engine"`
	GPU        GPUPins        `yaml:"gpu" json:"gpu"`
	Kubernetes KubernetesPins `yaml:"kubernetes" json:"kubernetes"`
	Readiness  ReadinessProbe `yaml:"readiness_probe" json:"readiness_probe"`
	Storage    StoragePins    `yaml:"storage" json:"storage"`
	Container  *ContainerPins `yaml:"container,omitempty" json:"container,omitempty"`
}

type VLLMPins struct {
	Version     string `yaml:"version" json:"version"`
	ImageDigest string `yaml:"image_digest" json:"image_digest"`
}

type ModelPins struct {
	Name         string `yaml:"name" json:"name"`
	Revision     string `yaml:"revision" json:"revision"`
	Quantization string `yaml:"quantization" json:"quantization"`
}

// OnOff is an engine feature toggle carried in the §6 pin list as the
// declared setting; the §6 check against server metrics is Phase 1 work the
// harness does not yet make.
type OnOff string

const (
	OnOffOn  OnOff = "on"
	OnOffOff OnOff = "off"
)

type EnginePins struct {
	// KVCacheGB is the KV-cache budget in absolute gigabytes (§6).
	KVCacheGB         float64 `yaml:"kv_cache_gb" json:"kv_cache_gb"`
	MaxNumSeqs        int     `yaml:"max_num_seqs" json:"max_num_seqs"`
	SchedulerSettings string  `yaml:"scheduler_settings" json:"scheduler_settings"`
	ChunkedPrefill    OnOff   `yaml:"chunked_prefill" json:"chunked_prefill"` // "on" | "off"
	CUDAGraphs        OnOff   `yaml:"cuda_graphs" json:"cuda_graphs"`         // "on" | "off"
	// PrefixCaching must be declared "off" (§6); vLLM defaults are
	// version-dependent, so the declaration is checked at load.
	PrefixCaching OnOff `yaml:"prefix_caching" json:"prefix_caching"`
	// ContinuousBatching must be declared "on" (§6).
	ContinuousBatching OnOff `yaml:"continuous_batching" json:"continuous_batching"`
}

type GPUPins struct {
	SKU    string `yaml:"sku" json:"sku"`
	Driver string `yaml:"driver" json:"driver"`
	CUDA   string `yaml:"cuda" json:"cuda"`
	CUDNN  string `yaml:"cudnn" json:"cudnn"`
	NCCL   string `yaml:"nccl" json:"nccl"`
	// ClockPowerPolicy is asserted equal across runs via a per-replica
	// per-run nvidia-smi fingerprint at Phase 1 (§6).
	ClockPowerPolicy string `yaml:"clock_power_policy" json:"clock_power_policy"`
}

// DataplanesBalancingPerRequest are the recorded dataplane modes that route
// at layer 7 (application level) and so assign each request to an endpoint
// independently. A layer-4 (connection-level) dataplane, eBPF ones
// included, binds a connection to one endpoint for its lifetime, which
// makes the §1 per-replica share a binomial draw over the connection count
// rather than a property of the target (§1).
var DataplanesBalancingPerRequest = map[string]bool{
	"l7-envoy-cilium-ingress": true,
	"l7-gateway-api":          true,
}

// BalancesPerRequest reports whether the recorded dataplane routes at layer
// 7. §1 classifies conservatively: a mode that does not positively document
// a request-aware layer-7 mechanism is per-connection, so the §1 band is
// enforced only where the topology can satisfy it (§1).
func BalancesPerRequest(dataplaneMode string) bool {
	return DataplanesBalancingPerRequest[dataplaneMode]
}

type KubernetesPins struct {
	Version string `yaml:"version" json:"version"`
	CNI     string `yaml:"cni" json:"cni"`
	// DataplaneMode records the routing layer (§1): "l7-envoy-cilium-ingress"
	// and "l7-gateway-api" are per-request; "kube-proxy-iptables",
	// "kube-proxy-ipvs", and "ebpf-cilium" are per-connection.
	DataplaneMode string `yaml:"dataplane_mode" json:"dataplane_mode"`
	KubeProxyMode string `yaml:"kube_proxy_mode" json:"kube_proxy_mode"`
	// NodeMonitorGracePeriodS records the cluster's actual value (§1).
	NodeMonitorGracePeriodS int `yaml:"node_monitor_grace_period_s" json:"node_monitor_grace_period_s"`
}

type ReadinessProbe struct {
	Path             string `yaml:"path" json:"path"`
	PeriodS          int    `yaml:"period_s" json:"period_s"`
	TimeoutS         int    `yaml:"timeout_s" json:"timeout_s"`
	FailureThreshold int    `yaml:"failure_threshold" json:"failure_threshold"`
}

type StoragePins struct {
	WeightsMedium string `yaml:"weights_medium" json:"weights_medium"`
}

// ContainerPins is the §6 pin list for a container restarted in place.
type ContainerPins struct {
	Runtime       string `yaml:"runtime" json:"runtime"`               // the per-run fingerprint records the server version
	RestartPolicy string `yaml:"restart_policy" json:"restart_policy"` // pinned "on-failure"
	Name          string `yaml:"name" json:"name"`
	CompileCache  string `yaml:"compile_cache" json:"compile_cache"`
	HFHubOffline  string `yaml:"hf_hub_offline" json:"hf_hub_offline"` // "unset" or the value
}

// ---------------------------------------------------------------------------
// Mock inference server (Phase 0, §2 "Local-first").
// ---------------------------------------------------------------------------

// Mock fault modes (§2): stall, error, throttle (429), stream-abort,
// slow-reload-on-reschedule (see Mock.SlowReload), and silent-hang (no RST).
const (
	MockFaultStall       = "stall"
	MockFaultError       = "error"
	MockFaultThrottle    = "throttle"
	MockFaultStreamAbort = "stream_abort"
	MockFaultSilentHang  = "silent_hang"
)

// Mock configures the mock inference server: an OpenAI-compatible SSE
// server with configurable TTFT and per-token latency and scriptable
// fault modes.
type Mock struct {
	ListenAddr string `yaml:"listen_addr" json:"listen_addr"`
	Seed       int64  `yaml:"seed" json:"seed"`

	TTFT LatencyDist `yaml:"ttft" json:"ttft"`
	ITL  LatencyDist `yaml:"itl" json:"itl"`

	// SlowReload models slow weight-load on reschedule: for DurationS
	// after process start the server is not ready (health and inference
	// return 503). It is a startup property, not a scheduled window: a
	// rescheduled pod exhibits it on every start.
	SlowReload SlowReload `yaml:"slow_reload" json:"slow_reload"`

	// ServeHealthDuringSilentHang, when true, keeps /health answering
	// during a silent_hang window. The zero value (false) is the
	// full-node-partition behavior (/health blackholes with the data
	// plane), so an omitted field defaults to it. The /admin and /metrics
	// endpoints always stay reachable: they are harness instrumentation
	// outside the emulated data plane.
	ServeHealthDuringSilentHang bool `yaml:"serve_health_during_silent_hang" json:"serve_health_during_silent_hang"`

	// FaultSchedule is the config-scripted fault plan, offsets measured
	// on the monotonic clock from server start. Windows must not overlap.
	// Faults may also be armed at run time via POST /admin/faults (the
	// chaos orchestrator's path); armed/fire/expiry timestamps are
	// recorded for both sources.
	FaultSchedule []MockFault `yaml:"fault_schedule" json:"fault_schedule"`
}

// Distribution is the latency-distribution kind for a LatencyDist (§8 AC1).
// Only distributions with closed-form analytic quantiles are admitted, so
// the harness can be validated against a known injected latency.
type Distribution string

const (
	DistributionFixed   Distribution = "fixed"
	DistributionUniform Distribution = "uniform"
)

// LatencyDist is a known injected latency distribution (AC1 requires the
// harness to be checked against one). Distributions with analytic
// quantiles only.
type LatencyDist struct {
	Distribution Distribution `yaml:"distribution" json:"distribution"` // "fixed" | "uniform"
	FixedMs      float64      `yaml:"fixed_ms,omitempty" json:"fixed_ms,omitempty"`
	MinMs        float64      `yaml:"min_ms,omitempty" json:"min_ms,omitempty"`
	MaxMs        float64      `yaml:"max_ms,omitempty" json:"max_ms,omitempty"`
}

type SlowReload struct {
	Enabled   bool    `yaml:"enabled" json:"enabled"`
	DurationS float64 `yaml:"duration_s" json:"duration_s"`
}

// MockFault is one scheduled fault window.
type MockFault struct {
	Mode         string  `yaml:"mode" json:"mode"`
	StartOffsetS float64 `yaml:"start_offset_s" json:"start_offset_s"`
	DurationS    float64 `yaml:"duration_s" json:"duration_s"`
	// AbortAfterTokens applies to stream_abort only: new streams admitted
	// during the window are RST after this many tokens (in-flight streams
	// are RST immediately at fire time).
	AbortAfterTokens int `yaml:"abort_after_tokens,omitempty" json:"abort_after_tokens,omitempty"`
}
