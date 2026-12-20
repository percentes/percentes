package config

import (
	"errors"
	"fmt"
	"math"
	"net/url"
	"reflect"
	"sort"
	"strings"
)

// checkFinite refuses not-a-number (NaN) values and infinities anywhere
// in the configuration: the relational validators below pass vacuously
// on NaN, so ordered comparisons alone cannot hold the pins.
func checkFinite(v *validator, val reflect.Value, path string) {
	switch val.Kind() {
	case reflect.Float32, reflect.Float64:
		if f := val.Float(); math.IsNaN(f) || math.IsInf(f, 0) {
			v.errf("%s: non-finite value %v refuses to load", path, f)
		}
	case reflect.Struct:
		for i := 0; i < val.NumField(); i++ {
			name, _, _ := strings.Cut(val.Type().Field(i).Tag.Get("yaml"), ",")
			if name == "" || name == "-" {
				name = val.Type().Field(i).Name
			}
			checkFinite(v, val.Field(i), path+"."+name)
		}
	case reflect.Slice, reflect.Array:
		for i := 0; i < val.Len(); i++ {
			checkFinite(v, val.Index(i), fmt.Sprintf("%s[%d]", path, i))
		}
	case reflect.Map:
		for _, k := range val.MapKeys() {
			checkFinite(v, val.MapIndex(k), fmt.Sprintf("%s[%v]", path, k.Interface()))
		}
	case reflect.Pointer, reflect.Interface:
		if !val.IsNil() {
			checkFinite(v, val.Elem(), path)
		}
	}
}

// Validate enforces the schema. Pre-registered numbers (SPEC.md §§1-6, 8)
// are enforced as equalities: a config that widens a tolerance or weakens
// a gate is rejected, not warned about.
func (c *Config) Validate() error {
	v := &validator{}
	checkFinite(v, reflect.ValueOf(*c), "config")

	if c.SchemaVersion != 1 {
		v.errf("schema_version: must be 1, got %d", c.SchemaVersion)
	}
	switch c.Profile {
	case ProfileExperiment, ProfileAC:
	case ProfilePilot:
		c.validatePilot(v)
		return v.result()
	case ProfileRelease:
		c.validateRelease(v)
		return v.result()
	default:
		v.errf("profile: must be %q, %q, %q or %q, got %q", ProfileExperiment, ProfileAC, ProfilePilot, ProfileRelease, c.Profile)
	}
	if c.Pilot != nil {
		v.errf("pilot: must be absent unless profile is %q", ProfilePilot)
	}
	if c.Release != nil {
		v.errf("release: must be absent unless profile is %q", ProfileRelease)
	}

	c.validateRun(v)
	c.validateLoad(v)
	c.validateClient(v)
	c.validateSLO(v)
	c.validateHistogram(v)
	c.validateDetector(v)
	c.validateClientValidity(v)
	c.validateShareGate(v)
	c.validateTarget(v)
	c.validateFault(v)
	c.validatePins(v)
	c.validateMock(v)

	return v.result()
}

func (c *Config) validateRun(v *validator) {
	if c.Run.Name == "" {
		v.errf("run.name: required")
	}
	p := c.Run.Phases
	if c.Profile == ProfileExperiment {
		v.pinF("run.phases.warmup_s", p.WarmupS, PinnedWarmupS)
		v.pinF("run.phases.baseline_s", p.BaselineS, PinnedBaselineS)
		v.pinF("run.phases.fault_window_timeout_s", p.FaultWindowTimeoutS, PinnedFaultWindowTimeoutS)
		v.pinF("run.phases.cooldown_s", p.CooldownS, PinnedCooldownS)
		v.pinI("run.repetitions", c.Run.Repetitions, PinnedRepetitions)
	} else {
		if p.WarmupS < 0 || p.BaselineS <= 0 || p.FaultWindowTimeoutS <= 0 || p.CooldownS < 0 {
			v.errf("run.phases: ac profile requires warmup_s >= 0, baseline_s > 0, fault_window_timeout_s > 0, cooldown_s >= 0")
		}
		if c.Run.Repetitions < 1 {
			v.errf("run.repetitions: must be >= 1, got %d", c.Run.Repetitions)
		}
	}
}

func (c *Config) validateLoad(v *validator) {
	if c.Profile == ProfileAC {
		// §8: reference conditions for the AC suite are lambda=20 rps.
		v.pinF("load.rate_rps", c.Load.RateRPS, PinnedAmbientRateRPS)
	} else if c.Load.RateRPS <= 0 {
		v.errf("load.rate_rps: must be > 0, got %g", c.Load.RateRPS)
	}
	// §10: once calibration is recorded, lambda_r is the pinned fraction
	// of lambda_max and the offered load is replicas x lambda_r.
	if cal := c.Calibration; cal != nil {
		// A §10 result is a passing rate of the ramp, so it is at least
		// the start rate.
		if cal.LambdaMaxRPS < PinnedCalibrationStartRPS {
			v.errf("calibration.lambda_max_rps: must be >= %g, the §10 start rate, got %g", PinnedCalibrationStartRPS, cal.LambdaMaxRPS)
		} else {
			if want := PinnedLambdaRFrac * cal.LambdaMaxRPS; !closeF(cal.LambdaRRPS, want) {
				v.errf("calibration.lambda_r_rps: must be %g x lambda_max_rps = %g (§10), got %g", PinnedLambdaRFrac, want, cal.LambdaRRPS)
			}
			want := float64(c.Target.Replicas) * cal.LambdaRRPS
			if math.IsInf(want, 0) {
				v.errf("load.rate_rps: %d x calibration.lambda_r_rps overflows", c.Target.Replicas)
			} else if !closeF(c.Load.RateRPS, want) {
				v.errf("load.rate_rps: must be %d x calibration.lambda_r_rps = %g (§10), got %g", c.Target.Replicas, want, c.Load.RateRPS)
			}
		}
		if cal.TraceSHA256 == "" {
			v.errf("calibration.trace_sha256: required (§6: the full calibration trace is recorded)")
		}
	}
	switch c.Load.ArrivalProcess {
	case "poisson":
	case "deterministic":
		if c.Profile == ProfileExperiment {
			v.errf("load.arrival_process: pinned \"poisson\" for the experiment profile (§1, §10)")
		}
	default:
		v.errf("load.arrival_process: must be \"poisson\" or \"deterministic\", got %q", c.Load.ArrivalProcess)
	}
	if c.Load.InputLengthTokens <= 0 {
		v.errf("load.input_length_tokens: must be > 0 (fixed input length, §1), got %d", c.Load.InputLengthTokens)
	}
	v.pinI("load.max_tokens", c.Load.MaxTokens, PinnedMaxTokens)
	// §6: the flag never reaches a hosted wire, so the pin is
	// mode-conditional and states what the request carries.
	if c.Target.Hosted && c.Load.IgnoreEOS {
		v.errf("load.ignore_eos: pinned false for a hosted target (§6)")
	}
	if !c.Target.Hosted && !c.Load.IgnoreEOS {
		v.errf("load.ignore_eos: pinned true for self-hosted and mock targets (§6)")
	}
	if !c.Load.UniquePrefixes {
		v.errf("load.unique_prefixes: pinned true (§6: unique per-request prefixes regardless)")
	}
	if minConns := PinnedConnMultiplier * c.Target.Replicas; c.Load.Connections < minConns {
		v.errf("load.connections: must be >= %d (4 x %d replicas, §6), got %d", minConns, c.Target.Replicas, c.Load.Connections)
	}
	refuseConnectionsAhead(v, &c.Load)
}

func (c *Config) validateClient(v *validator) {
	v.pinI("client.http_timeout_s", c.Client.HTTPTimeoutS, PinnedClientTimeoutS)
	v.pinI("client.retries", c.Client.Retries, PinnedClientRetries)
	if c.Profile == ProfileExperiment {
		if !c.Client.Placement.DedicatedNode {
			v.errf("client.placement.dedicated_node: pinned true in experiment profile (§6)")
		}
		if c.Client.Placement.NodeClass != NodeClassNonSpot {
			v.errf("client.placement.node_class: pinned \"non-spot\" in experiment profile (§6), got %q", c.Client.Placement.NodeClass)
		}
		if !c.Client.Placement.RecordRTT {
			v.errf("client.placement.record_rtt: pinned true in experiment profile (§6)")
		}
		if c.Client.Placement.Zone == "" || c.Client.Placement.Subnet == "" {
			v.errf("client.placement: zone and subnet required in experiment profile (§6)")
		}
	}
}

func (c *Config) validateSLO(v *validator) {
	v.pinI("slo.ttft_ms", c.SLO.TTFTMs, PinnedSLOTTFTMs)
	v.pinI("slo.e2e_ms", c.SLO.E2EMs, PinnedSLOE2EMs)
	v.pinList("slo.sweep.ttft_ms", c.SLO.Sweep.TTFTMs, PinnedSLOSweepTTFTMs)
	v.pinList("slo.sweep.e2e_ms", c.SLO.Sweep.E2EMs, PinnedSLOSweepE2EMs)
}

func (c *Config) validateHistogram(v *validator) {
	h := c.Histogram
	if h.Unit != PinnedHistogramUnit {
		v.errf("histogram.unit: pinned %q, got %q", PinnedHistogramUnit, h.Unit)
	}
	if h.LowestDiscernibleValue != PinnedHistogramLowest {
		v.errf("histogram.lowest_discernible_value: pinned %d, got %d", PinnedHistogramLowest, h.LowestDiscernibleValue)
	}
	if h.SignificantFigures != PinnedHistogramSigFigs {
		v.errf("histogram.significant_figures: pinned %d, got %d", PinnedHistogramSigFigs, h.SignificantFigures)
	}
	// §3: highestTrackableValue at least the run timeout, one configuration
	// across ALL runs and windows, so the bound is the pinned 600 s
	// experiment timeout regardless of profile (lossless merge requires
	// identical configuration everywhere).
	if h.HighestTrackableValue < PinnedHistogramMinHighest {
		v.errf("histogram.highest_trackable_value: must be >= %d us (run timeout, §3), got %d", PinnedHistogramMinHighest, h.HighestTrackableValue)
	}
}

func (c *Config) validateDetector(v *validator) {
	d := c.RecoveryDetector
	v.pinI("recovery_detector.window_s", d.WindowS, PinnedDetectorWindowS)
	v.pinI("recovery_detector.entry_pct", d.EntryPct, PinnedDetectorEntryPct)
	v.pinI("recovery_detector.exit_pct", d.ExitPct, PinnedDetectorExitPct)
	v.pinI("recovery_detector.hold_s", d.HoldS, PinnedDetectorHoldS)
	v.pinList("recovery_detector.sensitivity.entry_pct", d.Sensitivity.EntryPct, PinnedSensitivityEntryPct)
	v.pinList("recovery_detector.sensitivity.window_s", d.Sensitivity.WindowS, PinnedSensitivityWindowS)
	v.pinList("recovery_detector.sensitivity.hold_s", d.Sensitivity.HoldS, PinnedSensitivityHoldS)
}

func (c *Config) validateClientValidity(v *validator) {
	g := c.ClientValidity
	v.pinI("client_validity.send_skew_p99_ms", g.SendSkewP99Ms, PinnedSendSkewP99Ms)
	v.pinI("client_validity.send_skew_max_ms", g.SendSkewMaxMs, PinnedSendSkewMaxMs)
	v.pinI("client_validity.max_cpu_pct", g.MaxCPUPct, PinnedClientCPUPct)
	v.pinI("client_validity.cpu_window_s", g.CPUWindowS, PinnedCPUWindowS)
	v.pinI("client_validity.go_gc_pause_p99_ms", g.GoGCPauseP99Ms, PinnedGoGCPauseP99Ms)
}

func (c *Config) validateShareGate(v *validator) {
	v.pinI("share_gate.min_pct", c.ShareGate.MinPct, PinnedShareMinPct)
	v.pinI("share_gate.max_pct", c.ShareGate.MaxPct, PinnedShareMaxPct)
}

func (c *Config) validateTarget(v *validator) {
	if c.Target.BaseURL == "" {
		v.errf("target.base_url: required")
	} else if err := CheckBaseURL(c.Target.BaseURL); err != nil {
		v.errf("target.base_url: %v", err)
	}
	if c.Profile == ProfileExperiment {
		want := PinnedExperimentReplicas
		if c.Fault.Variant == VariantProcessKill {
			want = PinnedProcessKillReplicas
		}
		v.pinI("target.replicas", c.Target.Replicas, want)
	} else if c.Target.Replicas < 1 {
		v.errf("target.replicas: must be >= 1, got %d", c.Target.Replicas)
	}
	if c.Target.Hosted {
		if c.Target.ModelName == "" {
			v.errf("target.model_name: required for a hosted target")
		}
		if c.Target.APIKeyEnv == "" {
			v.errf("target.api_key_env: required for a hosted target (name of the env var holding the key; never the key itself)")
		}
	}
	if t := c.Target; t.Name != "" || t.EndpointURL != "" || t.Params != nil || len(t.NotApplied) > 0 || t.Probe != nil {
		v.errf("target: name, endpoint_url, params, not_applied and probe are set on pilot.targets entries and the release profile's target only")
	}
	refuseReleaseFields(v, "target", &c.Target)
	validateTargetRequest(v, "target", c.Profile, &c.Target)
	validateResponseHeaders(v, "target", &c.Target)
	validateResponseShape(v, "target", &c.Target)
	// §10 G7: the scrape needs one endpoint per replica and a gauge name;
	// a hosted target has no replica endpoints (§6).
	if n := len(c.Target.MetricsURLs); n > 0 {
		if c.Target.Hosted {
			v.errf("target.metrics_urls: not read for a hosted target (§6)")
		}
		if n != c.Target.Replicas {
			v.errf("target.metrics_urls: %d entries for %d replicas (one per replica, §10 G7)", n, c.Target.Replicas)
		}
		for i, u := range c.Target.MetricsURLs {
			if !parsesAsURL(u) {
				v.errf("target.metrics_urls[%d]: not an http or https URL with a host", i)
			}
		}
		if c.Target.QueueGauge == "" {
			v.errf("target.queue_gauge: required when target.metrics_urls is set (§10 G7)")
		}
		seen := map[string]bool{}
		for i, f := range c.Target.MetricsFamilies {
			switch {
			case strings.TrimSpace(f) == "":
				v.errf("target.metrics_families[%d]: empty", i)
			case seen[f]:
				v.errf("target.metrics_families[%d]: %q listed twice", i, f)
			}
			seen[f] = true
		}
		if c.Target.TTFTHistogram != "" && !seen[c.Target.TTFTHistogram] {
			v.errf("target.ttft_histogram: %q is not in target.metrics_families", c.Target.TTFTHistogram)
		}
	} else {
		if c.Target.QueueGauge != "" {
			v.errf("target.queue_gauge: set without target.metrics_urls")
		}
		if len(c.Target.MetricsFamilies) > 0 {
			v.errf("target.metrics_families: set without target.metrics_urls")
		}
		if c.Target.TTFTHistogram != "" {
			v.errf("target.ttft_histogram: set without target.metrics_urls")
		}
	}
}

// validateResponseHeaders refuses an allowlist entry that is not a header
// name (with an optional trailing "*"), repeats another, or could match a
// credential header.
func validateResponseHeaders(v *validator, field string, t *Target) {
	seen := map[string]bool{}
	for i, e := range t.ResponseHeaders {
		name := strings.TrimSuffix(e, "*")
		if !headerToken(name) {
			v.errf("%s.response_headers[%d]: %q is not a header name, optionally ending in *", field, i, e)
			continue
		}
		key := strings.ToLower(e)
		if seen[key] {
			v.errf("%s.response_headers[%d]: %q listed twice", field, i, e)
		}
		seen[key] = true
		for _, cred := range credentialHeaders {
			if headerMatch(e, cred) {
				v.errf("%s.response_headers[%d]: %q matches %s, which is never recorded", field, i, e, cred)
			}
		}
	}
}

// validateResponseShape refuses a key or path segment outside
// [A-Za-z0-9_-], a repeated entry, and a reasoning key equal to the
// content key.
func validateResponseShape(v *validator, field string, t *Target) {
	s := t.ResponseShape
	if s == nil {
		return
	}
	content := t.Shape().Content
	if s.Content != "" && !fieldKey(s.Content) {
		v.errf("%s.response_shape.content: %q is not a key", field, s.Content)
	}
	seen := map[string]bool{}
	for i, k := range s.Reasoning {
		switch {
		case !fieldKey(k):
			v.errf("%s.response_shape.reasoning[%d]: %q is not a key", field, i, k)
		case k == content:
			v.errf("%s.response_shape.reasoning[%d]: %q is the content key", field, i, k)
		case seen[k]:
			v.errf("%s.response_shape.reasoning[%d]: %q listed twice", field, i, k)
		}
		seen[k] = true
	}
	if s.Model != "" && !fieldPath(s.Model) {
		v.errf("%s.response_shape.model: %q is not a path", field, s.Model)
	}
	for _, f := range []struct {
		name  string
		paths []string
	}{{"usage", s.Usage}, {"error", s.Error}, {"refusal", s.Refusal}} {
		seen := map[string]bool{}
		for i, p := range f.paths {
			switch {
			case !fieldPath(p):
				v.errf("%s.response_shape.%s[%d]: %q is not a path", field, f.name, i, p)
			case seen[p]:
				v.errf("%s.response_shape.%s[%d]: %q listed twice", field, f.name, i, p)
			}
			seen[p] = true
		}
	}
}

// fieldPath accepts one or more keys joined by ".".
func fieldPath(s string) bool {
	for _, seg := range strings.Split(s, ".") {
		if !fieldKey(seg) {
			return false
		}
	}
	return true
}

// fieldKey accepts one or more characters from a-z, A-Z, 0-9, underscore
// and hyphen.
func fieldKey(s string) bool {
	if len(s) == 0 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '_' || c == '-') {
			return false
		}
	}
	return true
}

// headerToken accepts one or more characters from a-z, A-Z, 0-9 and hyphen.
func headerToken(s string) bool {
	if len(s) == 0 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '-') {
			return false
		}
	}
	return true
}

func (c *Config) validateFault(v *validator) {
	switch c.Fault.Variant {
	case VariantCleanDelete, VariantBlackHole:
		if c.Profile == ProfileAC {
			v.errf("fault.variant: ac profile (Phase 0) is mock-only, got %q", c.Fault.Variant)
		}
		if c.Mock != nil {
			v.errf("mock: must be absent when fault.variant is %q", c.Fault.Variant)
		}
	case VariantMock:
		if c.Mock == nil {
			v.errf("mock: required when fault.variant is \"mock\"")
		}
	case VariantProcessKill:
		// The ac profile kills the mock server's process; the experiment
		// profile kills vLLM.
		if c.Profile == ProfileExperiment && c.Mock != nil {
			v.errf("mock: must be absent when fault.variant is %q", c.Fault.Variant)
		}
		if c.Profile == ProfileAC && c.Mock == nil {
			v.errf("mock: required when fault.variant is %q under the ac profile", VariantProcessKill)
		}
		if c.Fault.PartitionDurationS != 0 {
			v.errf("fault.partition_duration_s: must be 0 for fault.variant %q (no partition), got %d", VariantProcessKill, c.Fault.PartitionDurationS)
		}
	case VariantNone:
		// §6: a no-fault run arms nothing, so it carries no injection
		// instant and no injection option.
		if c.Mock != nil {
			v.errf("mock: must be absent when fault.variant is %q", VariantNone)
		}
		if c.Fault.TInjectOffsetS != 0 || c.Fault.InjectionToleranceMs != 0 ||
			c.Fault.EndpointStalenessMinS != 0 || c.Fault.PartitionDurationS != 0 {
			v.errf("fault: variant %q takes no injection options (t_inject_offset_s, injection_tolerance_ms, endpoint_staleness_min_s, partition_duration_s; §6)", VariantNone)
		}
		return
	default:
		v.errf("fault.variant: must be one of %q, %q, %q, %q, %q; got %q", VariantCleanDelete, VariantBlackHole, VariantMock, VariantNone, VariantProcessKill, c.Fault.Variant)
	}
	if c.Profile == ProfileExperiment {
		// §1 phase sequence has no gap: the fault immediately follows the
		// pinned 300 s baseline.
		v.pinF("fault.t_inject_offset_s", c.Fault.TInjectOffsetS, c.Run.Phases.BaselineS)
	} else if c.Fault.TInjectOffsetS < c.Run.Phases.BaselineS {
		v.errf("fault.t_inject_offset_s: must be >= baseline_s (%g) so windows never straddle T_inject (§3), got %g", c.Run.Phases.BaselineS, c.Fault.TInjectOffsetS)
	}
	v.pinI("fault.injection_tolerance_ms", c.Fault.InjectionToleranceMs, PinnedInjectionToleranceMs)
	v.pinI("fault.endpoint_staleness_min_s", c.Fault.EndpointStalenessMinS, PinnedEndpointStalenessMinS)
	if c.Fault.Variant == VariantBlackHole {
		v.pinI("fault.partition_duration_s", c.Fault.PartitionDurationS, PinnedPartitionDurationS)
		// §1: the node stays Ready until the grace period expires, so a
		// value at or above the duration leaves no staleness window in it.
		if g := c.Pins.Kubernetes.NodeMonitorGracePeriodS; g > 0 && g >= c.Fault.PartitionDurationS {
			v.errf("pins.kubernetes.node_monitor_grace_period_s: must be below fault.partition_duration_s (%d, §1 black-hole variant), got %d", c.Fault.PartitionDurationS, g)
		}
	}
}

func (c *Config) validatePins(v *validator) {
	p := c.Pins
	req := func(field, val string) {
		if strings.TrimSpace(val) == "" {
			v.errf("pins.%s: required (§6 pin list; Phase 0 mock configs record an explicit placeholder such as \"n/a-phase0-mock\")", field)
		}
	}
	req("vllm.version", p.VLLM.Version)
	req("vllm.image_digest", p.VLLM.ImageDigest)
	req("model.name", p.Model.Name)
	req("model.revision", p.Model.Revision)
	req("model.quantization", p.Model.Quantization)
	// The mock has no key-value (KV) cache or scheduler: numeric engine
	// pins take real values in the experiment profile and explicit zeros
	// (recorded n/a) in the Phase 0 ac profile. The fields themselves are
	// always carried.
	if c.Profile == ProfileExperiment {
		if p.Engine.KVCacheGB <= 0 {
			v.errf("pins.engine.kv_cache_gb: must be > 0 (absolute gigabytes, §6), got %g", p.Engine.KVCacheGB)
		}
		if p.Engine.MaxNumSeqs <= 0 {
			v.errf("pins.engine.max_num_seqs: must be > 0, got %d", p.Engine.MaxNumSeqs)
		}
	} else {
		if p.Engine.KVCacheGB < 0 {
			v.errf("pins.engine.kv_cache_gb: must be >= 0, got %g", p.Engine.KVCacheGB)
		}
		if p.Engine.MaxNumSeqs < 0 {
			v.errf("pins.engine.max_num_seqs: must be >= 0, got %d", p.Engine.MaxNumSeqs)
		}
	}
	req("engine.scheduler_settings", p.Engine.SchedulerSettings)
	if p.Engine.ChunkedPrefill != OnOffOn && p.Engine.ChunkedPrefill != OnOffOff {
		v.errf("pins.engine.chunked_prefill: must be \"on\" or \"off\", got %q", p.Engine.ChunkedPrefill)
	}
	if p.Engine.CUDAGraphs != OnOffOn && p.Engine.CUDAGraphs != OnOffOff {
		v.errf("pins.engine.cuda_graphs: must be \"on\" or \"off\", got %q", p.Engine.CUDAGraphs)
	}
	if p.Engine.PrefixCaching != OnOffOff {
		v.errf("pins.engine.prefix_caching: pinned \"off\" (§6), got %q", p.Engine.PrefixCaching)
	}
	if p.Engine.ContinuousBatching != OnOffOn {
		v.errf("pins.engine.continuous_batching: pinned \"on\" (§6), got %q", p.Engine.ContinuousBatching)
	}
	req("gpu.sku", p.GPU.SKU)
	req("gpu.driver", p.GPU.Driver)
	req("gpu.cuda", p.GPU.CUDA)
	req("gpu.cudnn", p.GPU.CUDNN)
	req("gpu.nccl", p.GPU.NCCL)
	req("gpu.clock_power_policy", p.GPU.ClockPowerPolicy)
	if c.Fault.Variant == VariantProcessKill {
		validateProcessKillPins(v, p, req)
	} else {
		if p.Container != nil {
			v.errf("pins.container: must be absent unless fault.variant is %q", VariantProcessKill)
		}
		req("kubernetes.version", p.Kubernetes.Version)
		req("kubernetes.cni", p.Kubernetes.CNI)
		req("kubernetes.dataplane_mode", p.Kubernetes.DataplaneMode)
		req("kubernetes.kube_proxy_mode", p.Kubernetes.KubeProxyMode)
		if p.Kubernetes.NodeMonitorGracePeriodS <= 0 {
			v.errf("pins.kubernetes.node_monitor_grace_period_s: must be > 0 (record the cluster's actual value, §1), got %d", p.Kubernetes.NodeMonitorGracePeriodS)
		}
		req("readiness_probe.path", p.Readiness.Path)
		if p.Readiness.PeriodS <= 0 || p.Readiness.TimeoutS <= 0 || p.Readiness.FailureThreshold <= 0 {
			v.errf("pins.readiness_probe: period_s, timeout_s, failure_threshold must all be > 0")
		}
	}
	req("storage.weights_medium", p.Storage.WeightsMedium)
}

// validateProcessKillPins holds the §6 pins of a container restarted in
// place: no Kubernetes, no readiness probe, and the container pin list.
func validateProcessKillPins(v *validator, p Pins, req func(field, val string)) {
	none := func(field, val string) {
		if val != "none" {
			v.errf("pins.%s: pinned \"none\" for fault.variant %q (no Kubernetes, §6), got %q", field, VariantProcessKill, val)
		}
	}
	none("kubernetes.version", p.Kubernetes.Version)
	none("kubernetes.cni", p.Kubernetes.CNI)
	none("kubernetes.dataplane_mode", p.Kubernetes.DataplaneMode)
	none("kubernetes.kube_proxy_mode", p.Kubernetes.KubeProxyMode)
	if p.Kubernetes.NodeMonitorGracePeriodS != 0 {
		v.errf("pins.kubernetes.node_monitor_grace_period_s: must be 0 for fault.variant %q (no Kubernetes, §6), got %d", VariantProcessKill, p.Kubernetes.NodeMonitorGracePeriodS)
	}
	if p.Readiness.Path != "none" {
		v.errf("pins.readiness_probe.path: pinned \"none\" for fault.variant %q (the runner's readiness wait replaces the probe, §6), got %q", VariantProcessKill, p.Readiness.Path)
	}
	if p.Readiness.PeriodS != 0 || p.Readiness.TimeoutS != 0 || p.Readiness.FailureThreshold != 0 {
		v.errf("pins.readiness_probe: period_s, timeout_s, failure_threshold must all be 0 for fault.variant %q (§6)", VariantProcessKill)
	}
	ct := p.Container
	if ct == nil {
		v.errf("pins.container: required when fault.variant is %q (§6)", VariantProcessKill)
		return
	}
	req("container.runtime", ct.Runtime)
	if ct.RestartPolicy != PinnedContainerRestartPolicy {
		v.errf("pins.container.restart_policy: pinned %q (§6), got %q", PinnedContainerRestartPolicy, ct.RestartPolicy)
	}
	req("container.name", ct.Name)
	req("container.compile_cache", ct.CompileCache)
	req("container.hf_hub_offline", ct.HFHubOffline)
}

func (c *Config) validateMock(v *validator) {
	m := c.Mock
	if m == nil {
		return
	}
	if m.ListenAddr == "" {
		v.errf("mock.listen_addr: required")
	}
	validateDist(v, "mock.ttft", m.TTFT)
	validateDist(v, "mock.itl", m.ITL)
	if m.SlowReload.Enabled && m.SlowReload.DurationS <= 0 {
		v.errf("mock.slow_reload.duration_s: must be > 0 when enabled, got %g", m.SlowReload.DurationS)
	}

	type window struct{ start, end float64 }
	windows := make([]window, 0, len(m.FaultSchedule))
	for i, f := range m.FaultSchedule {
		field := fmt.Sprintf("mock.fault_schedule[%d]", i)
		switch f.Mode {
		case MockFaultStall, MockFaultError, MockFaultThrottle, MockFaultStreamAbort, MockFaultSilentHang:
		default:
			v.errf("%s.mode: must be one of %q, %q, %q, %q, %q; got %q", field,
				MockFaultStall, MockFaultError, MockFaultThrottle, MockFaultStreamAbort, MockFaultSilentHang, f.Mode)
			continue
		}
		if f.StartOffsetS < 0 {
			v.errf("%s.start_offset_s: must be >= 0, got %g", field, f.StartOffsetS)
		}
		if f.DurationS <= 0 {
			v.errf("%s.duration_s: must be > 0, got %g", field, f.DurationS)
		}
		if f.AbortAfterTokens != 0 && f.Mode != MockFaultStreamAbort {
			v.errf("%s.abort_after_tokens: only valid for mode %q", field, MockFaultStreamAbort)
		}
		if f.AbortAfterTokens < 0 {
			v.errf("%s.abort_after_tokens: must be >= 0, got %d", field, f.AbortAfterTokens)
		}
		windows = append(windows, window{f.StartOffsetS, f.StartOffsetS + f.DurationS})
	}
	sort.Slice(windows, func(a, b int) bool { return windows[a].start < windows[b].start })
	for i := 1; i < len(windows); i++ {
		if windows[i].start < windows[i-1].end {
			v.errf("mock.fault_schedule: windows overlap ([%g,%g) and [%g,%g)); one fault at a time",
				windows[i-1].start, windows[i-1].end, windows[i].start, windows[i].end)
		}
	}
}

func validateDist(v *validator, field string, d LatencyDist) {
	switch d.Distribution {
	case DistributionFixed:
		if d.FixedMs <= 0 {
			v.errf("%s.fixed_ms: must be > 0 for fixed distribution, got %g", field, d.FixedMs)
		}
		if d.MinMs != 0 || d.MaxMs != 0 {
			v.errf("%s: min_ms/max_ms not valid for fixed distribution", field)
		}
	case DistributionUniform:
		if d.MinMs <= 0 || d.MaxMs < d.MinMs {
			v.errf("%s: uniform distribution requires 0 < min_ms <= max_ms, got [%g, %g]", field, d.MinMs, d.MaxMs)
		}
		if d.FixedMs != 0 {
			v.errf("%s: fixed_ms not valid for uniform distribution", field)
		}
	default:
		v.errf("%s.distribution: must be \"fixed\" or \"uniform\", got %q", field, d.Distribution)
	}
}

// validator accumulates field-scoped errors.
type validator struct{ errs []string }

func (v *validator) errf(format string, args ...any) {
	v.errs = append(v.errs, fmt.Sprintf(format, args...))
}

// pinI enforces a pre-registered integer equality.
func (v *validator) pinI(field string, got, want int) {
	if got != want {
		v.errf("%s: pre-registered value is %d (SPEC.md), got %d", field, want, got)
	}
}

// closeF compares a rate to a positive expected rate, to one part in a
// million of the expected rate.
func closeF(got, want float64) bool {
	return want > 0 && math.Abs(got-want) <= 1e-6*want
}

// pinF enforces a pre-registered float equality.
func (v *validator) pinF(field string, got, want float64) {
	if got != want {
		v.errf("%s: pre-registered value is %g (SPEC.md), got %g", field, want, got)
	}
}

// pinList enforces a pre-registered list, order included.
func (v *validator) pinList(field string, got, want []int) {
	if len(got) != len(want) {
		v.errf("%s: pre-registered grid is %v (SPEC.md), got %v", field, want, got)
		return
	}
	for i := range want {
		if got[i] != want[i] {
			v.errf("%s: pre-registered grid is %v (SPEC.md), got %v", field, want, got)
			return
		}
	}
}

func (v *validator) result() error {
	if len(v.errs) == 0 {
		return nil
	}
	return errors.New("invalid config:\n  - " + strings.Join(v.errs, "\n  - "))
}

// CheckBaseURL reports why s cannot take /v1/chat/completions appended:
// it must parse as an http or https URL with a host and carry no query,
// fragment or trailing slash.
func CheckBaseURL(s string) error {
	if !parsesAsURL(s) {
		return errors.New("not an http or https URL with a host")
	}
	u, _ := url.Parse(s)
	if strings.ContainsAny(s, "?#") || strings.HasSuffix(u.Path, "/") {
		return errors.New("no query, fragment or trailing slash; /v1/chat/completions is appended to it")
	}
	return nil
}

// parsesAsURL reports whether s parses with an http or https scheme and a host.
func parsesAsURL(s string) bool {
	u, err := url.Parse(s)
	return err == nil && (u.Scheme == "http" || u.Scheme == "https") && u.Host != ""
}
