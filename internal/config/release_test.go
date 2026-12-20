package config

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

const releaseRef = "../../configs/release.reference.yaml"

func TestReleaseReferenceLoads(t *testing.T) {
	c := loadRef(t, releaseRef)
	if c.Profile != ProfileRelease || c.Release == nil || c.Pilot != nil {
		t.Fatalf("release reference: profile %q, release %v, pilot %v", c.Profile, c.Release, c.Pilot)
	}
	if c.Target.Name != "groq" || c.Target.Adapter != AdapterChatCompletions || !c.Target.Hosted {
		t.Errorf("target: %+v", c.Target)
	}
	if want := []ModelHost{{Route: "baseten", Model: "openai/gpt-oss-120b"}}; !slices.Equal(c.Release.OtherHosts, want) {
		t.Errorf("other hosts %+v", c.Release.OtherHosts)
	}
	if got := c.Target.Limits[0].Retrieved; got != "2026-10-07" {
		t.Errorf("retrieved %q", got)
	}
	if got := c.ReleaseConnectionProvision(75.454); got != 13613 {
		t.Errorf("connection provision %d, want int(2 x 75.454 rps x 90 s) + 32 = 13613", got)
	}
	if c.Release.AccountGroup != "groq" || c.Load.ArrivalProcess != PinnedReleaseArrivalProcess || c.Release.Ladder.StepS != 240 {
		t.Errorf("account group %q, arrival process %q, step %g s", c.Release.AccountGroup, c.Load.ArrivalProcess, c.Release.Ladder.StepS)
	}
	c.Release.Shape.CeilingTokens = 1024
	c.Target.Body = strings.Replace(c.Target.Body, `"max_completion_tokens": 512`, `"max_completion_tokens": 1024`, 1)
	if err := c.Validate(); err != nil {
		t.Errorf("fallback ceiling 1024: %v", err)
	}
}

// shapeRConfig is the release reference turned into a Shape R route at
// ceiling, with the fallback line given (none where empty).
func shapeRConfig(t *testing.T, bound, ceiling int, fallback string) (*Config, error) {
	t.Helper()
	raw, err := os.ReadFile(releaseRef)
	if err != nil {
		t.Fatal(err)
	}
	s := string(raw)
	for _, r := range [][2]string{
		{"    name: S ", "    name: R "},
		{"    input_bound_tokens: 1200 ", fmt.Sprintf("    input_bound_tokens: %d ", bound)},
		{"    ceiling_tokens: 512 ", fmt.Sprintf("    ceiling_tokens: %d ", ceiling)},
		{`"max_completion_tokens": 512`, fmt.Sprintf(`"max_completion_tokens": %d`, ceiling)},
		{"    deadline_s: 30\n", "    deadline_s: 30\n" + fallback},
	} {
		if !strings.Contains(s, r[0]) {
			t.Fatalf("reference no longer carries %q", r[0])
		}
		s = strings.Replace(s, r[0], r[1], 1)
	}
	return Parse([]byte(s))
}

// Shape R takes its own input bound and ceilings, its fallback only where
// declared; Shape S keeps 512 and 1,024.
func TestReleaseShapePins(t *testing.T) {
	for _, tc := range []struct {
		name           string
		bound, ceiling int
		fallback, want string
		permitted      []int
	}{
		{"16, no fallback", 128, 16, "    fallback: false\n", "", []int{16}},
		{"16, fallback declared", 128, 16, "    fallback: true\n", "", []int{16, 256}},
		{"256, fallback declared", 128, 256, "    fallback: true\n", "", []int{16, 256}},
		{"256 without the fallback", 128, 256, "    fallback: false\n", "release.shape.ceiling_tokens: must be one of [16] for Shape R as declared", nil},
		{"512", 128, 512, "    fallback: true\n", "release.shape.ceiling_tokens: must be one of [16 256] for Shape R", nil},
		{"1024", 128, 1024, "    fallback: true\n", "release.shape.ceiling_tokens", nil},
		{"fallback undeclared", 128, 16, "", "release.shape.fallback: required for Shape R", nil},
		{"Shape S bound", 1200, 16, "    fallback: false\n", "release.shape.input_bound_tokens: pinned 128 for Shape R", nil},
	} {
		c, err := shapeRConfig(t, tc.bound, tc.ceiling, tc.fallback)
		switch {
		case tc.want == "" && err != nil:
			t.Errorf("%s: must load, got %v", tc.name, err)
		case tc.want == "" && !slices.Equal(c.Release.Shape.Ceilings(), tc.permitted):
			t.Errorf("%s: permitted ceilings %v, want %v", tc.name, c.Release.Shape.Ceilings(), tc.permitted)
		case tc.want != "" && (err == nil || !strings.Contains(err.Error(), tc.want)):
			t.Errorf("%s: must fail naming %q, got: %v", tc.name, tc.want, err)
		}
	}
	c := loadRef(t, releaseRef)
	if got := c.Release.Shape.Ceilings(); !slices.Equal(got, []int{512, 1024}) {
		t.Errorf("Shape S ceilings %v", got)
	}
	if got := (&Shape{Name: "L"}).Ceilings(); got != nil {
		t.Errorf("unknown shape ceilings %v", got)
	}
}

// Step rates are each fraction of the binding rate frozen rounded down,
// rounded down to 0.001 requests per second.
func TestReleaseStepRates(t *testing.T) {
	l := Ladder{StepFractions: PinnedReleaseStepFractions}
	for _, tc := range []struct {
		route string
		exact float64
		want  []float64
	}{
		{"anthropic-R 16", 75.454545, []float64{18.863, 37.727, 56.590, 67.908, 75.454}},
		{"azure-S 512", 2.429285, []float64{0.607, 1.214, 1.821, 2.186, 2.429}},
		{"azure-S 1024", 1.863561, []float64{0.465, 0.931, 1.397, 1.676, 1.863}},
		{"azure-R 16", 3.636364, []float64{0.909, 1.818, 2.727, 3.272, 3.636}},
		{"gemini-S 512, k = 3", 4.010028, []float64{1.002, 2.005, 3.007, 3.609, 4.010}},
		{"gemini-S 1024", 2.385631, []float64{0.596, 1.192, 1.788, 2.146, 2.385}},
		{"baseten-S", 0.249584, []float64{0.062, 0.124, 0.186, 0.224, 0.249}},
	} {
		if got := l.StepRates(tc.exact); !slices.Equal(got, tc.want) {
			t.Errorf("%s: step rates %v, want %v", tc.route, got, tc.want)
		}
		if got := l.StepRates(tc.want[4]); !slices.Equal(got, tc.want) {
			t.Errorf("%s: step rates at the frozen %g: %v, want %v", tc.route, tc.want[4], got, tc.want)
		}
	}
	for _, tc := range []struct{ in, want float64 }{
		{75.454545, 75.454}, {12.819987, 12.819}, {2.429, 2.429}, {0.0009, 0}, {-1, 0}, {math.NaN(), 0}, {math.Inf(1), 0},
	} {
		if got := RoundDownRPS(tc.in); got != tc.want {
			t.Errorf("RoundDownRPS(%g) = %g, want %g", tc.in, got, tc.want)
		}
	}
}

// Each mutation breaks one release pin; the error names the field.
func TestReleaseRefusals(t *testing.T) {
	limit := func(c *Config) *Limit { return &c.Target.Limits[0] }
	doc := func(c *Config) *StatusDoc {
		c.Target.StatusDocs = []StatusDoc{{Status: 529, Meaning: "overloaded", Source: "errors.png", Retrieved: "2026-10-07"}}
		return &c.Target.StatusDocs[0]
	}
	tpm := func(c *Config) *Limit { return &c.Target.Limits[1] }
	edoc := func(c *Config) *ErrorDoc {
		c.Target.ErrorDocs = []ErrorDoc{{Type: "overloaded_error", Status: 529, Meaning: "overloaded", Source: "errors.png", Retrieved: "2026-10-07"}}
		return &c.Target.ErrorDocs[0]
	}
	unpub := func(c *Config) *UnpublishedLimit {
		c.Target.UnpublishedLimits = []UnpublishedLimit{{Dimension: "acceleration", Source: "limits.png", Retrieved: "2026-10-07", SHA256: strings.Repeat("0", 64), Ruled: "2026-10-08", Ruling: "rulings.md"}}
		return &c.Target.UnpublishedLimits[0]
	}
	bal := func(c *Config) *BalanceUnavailable {
		c.Target.Limits = append(c.Target.Limits, Limit{Dimension: LimitSpendMonth, Value: 10, OperatorSet: true, Marking: MarkingPublic, Source: "spend-limit.png", Retrieved: "2026-10-07", SHA256: strings.Repeat("0", 64)})
		c.Target.BalanceUnavailable = &BalanceUnavailable{Kind: BalancePostpaid, Reason: "postpaid account", Ruled: "2026-10-07", Ruling: "rulings.md"}
		return c.Target.BalanceUnavailable
	}
	bill := func(c *Config) *BillingRefusal {
		c.Target.BillingRefusals = []BillingRefusal{{Status: 400, BodyContains: "blocked_api_access", Meaning: "spend limit reached", Source: "errors.png", Retrieved: "2026-10-07"}}
		return &c.Target.BillingRefusals[0]
	}
	for _, tc := range []struct {
		name   string
		mutate func(*Config)
		want   string
	}{
		{"no release section", func(c *Config) { c.Release = nil }, "release: required"},
		{"four steps", func(c *Config) { c.Release.Ladder.StepFractions = []float64{0.25, 0.5, 0.75, 0.9} }, "release.ladder.step_fractions: pinned [0.25 0.5 0.75 0.9 1]"},
		{"descending steps", func(c *Config) { c.Release.Ladder.StepFractions = []float64{1, 0.9, 0.75, 0.5, 0.25} }, "release.ladder.step_fractions"},
		{"HA3 rates", func(c *Config) { c.Release.Ladder.StepFractions = []float64{0.25, 0.5, 1, 2, 4} }, "release.ladder.step_fractions"},
		{"step above the binding rate", func(c *Config) { c.Release.Ladder.StepFractions[4] = 1.1 }, "release.ladder.step_fractions"},
		{"warm-up", func(c *Config) { c.Release.Ladder.WarmupS = 30 }, "release.ladder.warmup_s: pinned 60"},
		{"step window 480", func(c *Config) { c.Release.Ladder.StepS = 480 }, "release.ladder.step_s: pinned 240"},
		{"drain", func(c *Config) { c.Release.Ladder.DrainS = 30 }, "release.ladder.drain_s: pinned 90"},
		{"ip family 5", func(c *Config) { c.Target.IPFamily = 5 }, "target.ip_family: 4 or 6, or absent, got 5"},
		{"ip family -4", func(c *Config) { c.Target.IPFamily = -4 }, "target.ip_family: 4 or 6, or absent, got -4"},
		{"ip family 46", func(c *Config) { c.Target.IPFamily = 46 }, "target.ip_family: 4 or 6, or absent, got 46"},
		{"connections ahead 1", func(c *Config) { c.Load.ConnectionsAhead = 1 }, "load.connections_ahead: pinned 4 where set under the release profile (SPEC-HOSTED HA5), got 1"},
		{"connections ahead 8", func(c *Config) { c.Load.ConnectionsAhead = 8 }, "load.connections_ahead: pinned 4 where set under the release profile (SPEC-HOSTED HA5), got 8"},
		{"connections ahead -4", func(c *Config) { c.Load.ConnectionsAhead = -4 }, "load.connections_ahead: pinned 4 where set under the release profile (SPEC-HOSTED HA5), got -4"},
		{"connections ahead over http", func(c *Config) {
			c.Load.ConnectionsAhead = 4
			c.Target.EndpointURL = "http://127.0.0.1:8080/v1/chat/completions"
		}, "load.connections_ahead: set only on a hosted target whose endpoint_url is https"},
		{"connections ahead, target not hosted", func(c *Config) {
			c.Load.ConnectionsAhead = 4
			c.Target.Hosted = false
		}, "load.connections_ahead: set only on a hosted target whose endpoint_url is https"},
		{"shape name", func(c *Config) { c.Release.Shape.Name = "L" }, "release.shape.name: must be one of [\"S\" \"R\"]"},
		{"input bound", func(c *Config) { c.Release.Shape.InputBoundTokens = 8000 }, "release.shape.input_bound_tokens: pinned 1200 for Shape S"},
		{"Shape S at the Shape R bound", func(c *Config) { c.Release.Shape.InputBoundTokens = 128 }, "release.shape.input_bound_tokens: pinned 1200 for Shape S"},
		{"Shape S at 16", func(c *Config) { c.Release.Shape.CeilingTokens = 16 }, "release.shape.ceiling_tokens: must be one of [512 1024] for Shape S"},
		{"Shape S at 256", func(c *Config) { c.Release.Shape.CeilingTokens = 256 }, "release.shape.ceiling_tokens: must be one of [512 1024]"},
		{"ceiling 2048", func(c *Config) { c.Release.Shape.CeilingTokens = 2048 }, "release.shape.ceiling_tokens"},
		{"Shape S declares a fallback", func(c *Config) { c.Release.Shape.Fallback = new(bool) }, "release.shape.fallback: must be absent for Shape S"},
		{"no account group", func(c *Config) { c.Release.AccountGroup = "" }, "release.account_group: the provider account or deployment"},
		{"account group name", func(c *Config) { c.Release.AccountGroup = "azure east" }, "release.account_group"},
		{"deadline", func(c *Config) { c.Release.Shape.DeadlineS = 60 }, "release.shape.deadline_s: pinned 30"},
		{"no caps", func(c *Config) { c.Release.Caps = LedgerCaps{} }, "release.caps.route_usd: a positive decimal number of US dollars required"},
		{"no global cap", func(c *Config) { c.Release.Caps.GlobalUSD = "" }, "release.caps.global_usd: a positive decimal number"},
		{"zero route cap", func(c *Config) { c.Release.Caps.RouteUSD = "0" }, "release.caps.route_usd"},
		{"cap in exponent form", func(c *Config) { c.Release.Caps.RouteUSD = "1e1" }, "release.caps.route_usd"},
		{"cap with a currency sign", func(c *Config) { c.Release.Caps.GlobalUSD = "$1400" }, "release.caps.global_usd"},
		{"route cap over global", func(c *Config) { c.Release.Caps.RouteUSD = "1400.01" }, "release.caps.route_usd: 1400.01 exceeds global_usd 1400"},
		{"other host is the route", func(c *Config) { c.Release.OtherHosts[0].Route = "groq" }, `release.other_hosts[0].route: "groq" is target.name or listed twice`},
		{"other host twice", func(c *Config) { c.Release.OtherHosts = append(c.Release.OtherHosts, c.Release.OtherHosts[0]) }, `release.other_hosts[1].route: "baseten" is target.name or listed twice`},
		{"other host name", func(c *Config) { c.Release.OtherHosts[0].Route = "base ten" }, "release.other_hosts[0].route: one or more of"},
		{"other host model", func(c *Config) { c.Release.OtherHosts[0].Model = " " }, "release.other_hosts[0].model: required"},
		{"hard timeout 30", func(c *Config) { c.Client.HTTPTimeoutS = 30 }, "client.http_timeout_s: the hard timeout, pinned 90"},
		{"retries", func(c *Config) { c.Client.Retries = 1 }, "client.retries"},
		{"poisson", func(c *Config) { c.Load.ArrivalProcess = "poisson" }, "load.arrival_process: pinned \"deterministic\""},
		{"single rate", func(c *Config) { c.Load.RateRPS = 0.5 }, "load.rate_rps: must be absent"},
		{"load max_tokens", func(c *Config) { c.Load.MaxTokens = 512 }, "load.max_tokens"},
		{"load input length", func(c *Config) { c.Load.InputLengthTokens = 1200 }, "load.input_length_tokens"},
		{"ignore_eos", func(c *Config) { c.Load.IgnoreEOS = true }, "load.ignore_eos: pinned false"},
		{"no unique prefixes", func(c *Config) { c.Load.UniquePrefixes = false }, "load.unique_prefixes: pinned true"},
		{"connections", func(c *Config) { c.Load.Connections = 64 }, "load.connections: pinned 32"},
		{"phases", func(c *Config) { c.Run.Phases.BaselineS = 1200 }, "run.phases: must be absent"},
		{"repetitions", func(c *Config) { c.Run.Repetitions = 1 }, "run.repetitions: must be absent"},
		{"no run name", func(c *Config) { c.Run.Name = "" }, "run.name: required"},
		{"histogram", func(c *Config) { c.Histogram.SignificantFigures = 2 }, "histogram.significant_figures"},
		{"client validity", func(c *Config) { c.ClientValidity.MaxCPUPct = 90 }, "client_validity.max_cpu_pct"},
		{"slo", func(c *Config) { c.SLO.TTFTMs = PinnedSLOTTFTMs }, "slo: must be absent"},
		{"detector", func(c *Config) { c.RecoveryDetector.WindowS = PinnedDetectorWindowS }, "recovery_detector: must be absent"},
		{"share gate", func(c *Config) { c.ShareGate.MinPct = PinnedShareMinPct }, "share_gate: must be absent"},
		{"fault", func(c *Config) { c.Fault.Variant = VariantNone }, "fault: must be absent"},
		{"pins", func(c *Config) { c.Pins.VLLM.Version = "v0" }, "pins: must be absent"},
		{"mock", func(c *Config) { c.Mock = &Mock{} }, "mock: must be absent"},
		{"calibration", func(c *Config) { c.Calibration = &Calibration{} }, "calibration: must be absent"},
		{"pilot", func(c *Config) { c.Pilot = &Pilot{} }, "pilot: must be absent"},
		{"not hosted", func(c *Config) { c.Target.Hosted = false }, "target.hosted: pinned true"},
		{"no name", func(c *Config) { c.Target.Name = "" }, "target.name"},
		{"no model", func(c *Config) { c.Target.ModelName = "" }, "target.model_name: required"},
		{"no key env", func(c *Config) { c.Target.APIKeyEnv = "" }, "target.api_key_env: required"},
		{"unknown key header", func(c *Config) { c.Target.AuthHeader = "bearer" }, "target.auth_header: must be one of"},
		{"no endpoint", func(c *Config) { c.Target.EndpointURL = "" }, "target.endpoint_url"},
		{"endpoint without path", func(c *Config) { c.Target.EndpointURL = "https://api.groq.com" }, "complete request path"},
		{"base url", func(c *Config) { c.Target.BaseURL = "https://api.groq.com/openai" }, "target.base_url: must be absent"},
		{"replicas", func(c *Config) { c.Target.Replicas = 1 }, "target.replicas: must be absent"},
		{"metrics", func(c *Config) { c.Target.MetricsURLs = []string{"http://x/metrics"} }, "not read for a hosted target"},
		{"params", func(c *Config) { c.Target.Params = &Params{MaxTokens: 512} }, "target.params: set on pilot.targets entries only"},
		{"not_applied sampling control", func(c *Config) { c.Target.NotApplied = []string{"temperature"} }, `target.not_applied[0]: "temperature" is not one of the "chat_completions" adapter's parameters`},
		{"not_applied ceiling key", func(c *Config) { c.Target.NotApplied = []string{"max_completion_tokens"} }, `target.not_applied[0]: "max_completion_tokens" is not one of`},
		{"not_applied of the other adapter", func(c *Config) { c.Target.NotApplied = []string{"thinking"} }, `target.not_applied[0]: "thinking" is not one of the "chat_completions" adapter's parameters`},
		{"not_applied sent", func(c *Config) { c.Target.NotApplied = []string{"reasoning_format"} }, `target.not_applied[0]: "reasoning_format" is sent in target.body`},
		{"not_applied listed twice", func(c *Config) {
			c.Target.Body = strings.Replace(c.Target.Body, `, "reasoning_format": "parsed"`, "", 1)
			c.Target.NotApplied = []string{"reasoning_format", "reasoning_format"}
		}, `target.not_applied[1]: "reasoning_format" listed twice`},
		{"no adapter", func(c *Config) { c.Target.Adapter = "" }, "target.adapter: must be one of"},
		{"unknown adapter", func(c *Config) { c.Target.Adapter = "responses" }, "target.adapter: must be one of"},
		{"response shape on messages", func(c *Config) {
			c.Target.Adapter = AdapterMessages
			c.Target.Body = strings.Replace(c.Target.Body, `"max_completion_tokens"`, `"max_tokens"`, 1)
			c.Target.ResponseShape = &ResponseShape{Reasoning: []string{"thinking"}}
		}, "target.response_shape: must be absent for the \"messages\" adapter"},
		{"no body", func(c *Config) { c.Target.Body = "" }, "target.body: required under the \"release\" profile"},
		{"body without slot", func(c *Config) { c.Target.Body = `{"stream":true,"max_completion_tokens":512}` }, "target.body: \"{{case}}\" must appear once"},
		{"body ceiling off the shape", func(c *Config) { c.Release.Shape.CeilingTokens = 1024 }, "\"max_completion_tokens\" must be release.shape.ceiling_tokens (1024), got 512"},
		{"probe status", func(c *Config) { c.Target.Probe = &TargetProbe{AccountLimitStatuses: []int{401}} }, "target.probe.account_limit_statuses[0]"},
		{"credential header recorded", func(c *Config) { c.Target.ResponseHeaders = []string{"Authorization"} }, "never recorded"},
		{"no response headers", func(c *Config) { c.Target.ResponseHeaders = nil }, "target.response_headers: must record Retry-After"},
		{"Retry-After unrecorded", func(c *Config) { c.Target.ResponseHeaders = []string{"x-ratelimit-*"} }, "target.response_headers: must record Retry-After"},
		{"no limits", func(c *Config) { c.Target.Limits = nil }, "target.limits: required"},
		{"limit dimension", func(c *Config) { limit(c).Dimension = "rpm" }, "target.limits[0].dimension: must be one of"},
		{"limit value", func(c *Config) { limit(c).Value = 0 }, "target.limits[0].value: must be > 0"},
		{"limit with no marking", func(c *Config) { limit(c).Marking = "" }, "target.limits[0].marking: must be one of [\"public\" \"confidential\"], got \"\""},
		{"limit marking", func(c *Config) { limit(c).Marking = "private" }, "target.limits[0].marking: must be one of"},
		{"limit window off a window dimension", func(c *Config) { limit(c).WindowS = 600 }, "target.limits[0].window_s: set for \"spend_per_window_usd\" only"},
		{"spend window without window", func(c *Config) { limit(c).Dimension = LimitSpendWindow }, "target.limits[0].window_s: must be > 0"},
		{"token limit without counting", func(c *Config) { tpm(c).Counting = "" }, "target.limits[1].counting: must be one of"},
		{"unknown counting", func(c *Config) { tpm(c).Counting = "actual" }, "target.limits[1].counting: must be one of"},
		{"counting on a request limit", func(c *Config) { limit(c).Counting = CountingInput }, "target.limits[0].counting: set for \"tokens_per_minute\" and \"tokens_per_day\" only"},
		{"burndown without a factor", func(c *Config) { tpm(c).Counting = CountingOutputBurndown }, "target.limits[1].output_burndown: must be >= 1"},
		{"burndown below one", func(c *Config) { tpm(c).Counting, tpm(c).OutputBurndown = CountingOutputBurndown, 0.5 }, "target.limits[1].output_burndown: must be >= 1"},
		{"factor without burndown", func(c *Config) { tpm(c).OutputBurndown = 15 }, "target.limits[1].output_burndown: set for counting \"output_burndown\" only"},
		{"generation on a request limit", func(c *Config) { limit(c).OutputAtGeneration = true }, "target.limits[0].output_at_generation: set for \"output_tokens_per_minute\", \"tokens_per_minute\" counting output and \"spend_per_window_usd\" only"},
		{"generation on an input-only token limit", func(c *Config) { tpm(c).Counting, tpm(c).OutputAtGeneration = CountingInput, true }, "target.limits[1].output_at_generation: set for"},
		{"generation on a daily token limit", func(c *Config) {
			tpm(c).Dimension, tpm(c).ResetZone, tpm(c).OutputAtGeneration = LimitTPD, "America/Los_Angeles", true
		}, "target.limits[1].output_at_generation: set for"},
		{"windows off a window dimension", func(c *Config) { limit(c).Dimension, limit(c).EvaluationWindowsS = LimitConcurrency, []float64{60} }, "target.limits[0].evaluation_windows_s: set for rate, token and spend-window limits only"},
		{"windows not ending at the stated window", func(c *Config) { limit(c).EvaluationWindowsS = []float64{1, 10} }, "target.limits[0].evaluation_windows_s: positive seconds in ascending order, each once, ending at the 60 s the value is stated over, got [1 10]"},
		{"windows descending", func(c *Config) { limit(c).EvaluationWindowsS = []float64{10, 1, 60} }, "ending at the 60 s the value is stated over, got [10 1 60]"},
		{"window twice", func(c *Config) { limit(c).EvaluationWindowsS = []float64{1, 1, 60} }, "got [1 1 60]"},
		{"window zero", func(c *Config) { limit(c).EvaluationWindowsS = []float64{0, 60} }, "got [0 60]"},
		{"spend windows past the spend window", func(c *Config) {
			limit(c).Dimension, limit(c).WindowS, limit(c).EvaluationWindowsS = LimitSpendWindow, 600, []float64{60, 3600}
		}, "ending at the 600 s the value is stated over, got [60 3600]"},
		{"daily limit without a reset zone", func(c *Config) { limit(c).Dimension = LimitRPD }, "target.limits[0].reset_zone: required for \"requests_per_day\" and \"tokens_per_day\""},
		{"daily token limit without a reset zone", func(c *Config) { tpm(c).Dimension = LimitTPD }, "target.limits[1].reset_zone: required"},
		{"reset zone not a zone", func(c *Config) { limit(c).Dimension, limit(c).ResetZone = LimitRPD, "Pacific" }, "target.limits[0].reset_zone: \"Pacific\" is not an IANA time zone name"},
		{"reset zone local", func(c *Config) { limit(c).Dimension, limit(c).ResetZone = LimitRPD, "Local" }, "target.limits[0].reset_zone: \"Local\" is not an IANA"},
		{"reset zone on a minute limit", func(c *Config) { limit(c).ResetZone = "America/Los_Angeles" }, "target.limits[0].reset_zone: set for \"requests_per_day\" and \"tokens_per_day\" only"},
		{"limit source", func(c *Config) { limit(c).Source = " " }, "target.limits[0].source: required"},
		{"limit source scheme", func(c *Config) { limit(c).Source = "ftp://example.com/limits" }, "target.limits[0].source: \"ftp://example.com/limits\" is not an http"},
		{"limit date", func(c *Config) { limit(c).Retrieved = "7 October 2026" }, "target.limits[0].retrieved: a date as YYYY-MM-DD"},
		{"limit no date", func(c *Config) { limit(c).Retrieved = "" }, "target.limits[0].retrieved"},
		{"limit hash", func(c *Config) { limit(c).SHA256 = strings.Repeat("A", 64) }, "target.limits[0].sha256: 64 lowercase hex"},
		{"limit short hash", func(c *Config) { limit(c).SHA256 = "abc" }, "target.limits[0].sha256"},
		{"public limit keyed hash", func(c *Config) { limit(c).HMACSHA256 = strings.Repeat("0", 64) }, "target.limits[0].hmac_sha256: set for a confidential limit only"},
		{"confidential limit sha256", func(c *Config) { tpm(c).Marking = MarkingConfidential }, "target.limits[1].sha256: a confidential limit records hmac_sha256, the retained copy's HMAC-SHA256 under the release key"},
		{"confidential limit no keyed hash", func(c *Config) { tpm(c).Marking, tpm(c).SHA256 = MarkingConfidential, "" }, "target.limits[1].hmac_sha256: 64 lowercase hex characters required, got \"\""},
		{"confidential limit short keyed hash", func(c *Config) { tpm(c).Marking, tpm(c).SHA256, tpm(c).HMACSHA256 = MarkingConfidential, "", "abc" }, "target.limits[1].hmac_sha256: 64 lowercase hex"},
		{"unpublished dimension unset", func(c *Config) { unpub(c).Dimension = "" }, "target.unpublished_limits[0].dimension: one or more of a-z, 0-9 and _, starting with a letter, required, got \"\""},
		{"unpublished dimension spaced", func(c *Config) { unpub(c).Dimension = "acceleration limit" }, "target.unpublished_limits[0].dimension: one or more"},
		{"unpublished dimension upper case", func(c *Config) { unpub(c).Dimension = "Acceleration" }, "target.unpublished_limits[0].dimension: one or more"},
		{"unpublished dimension with a value", func(c *Config) { unpub(c).Dimension = LimitTPM }, "target.unpublished_limits[0].dimension: \"tokens_per_minute\" is recorded with a value or listed twice"},
		{"unpublished dimension listed twice", func(c *Config) {
			unpub(c)
			c.Target.UnpublishedLimits = append(c.Target.UnpublishedLimits, c.Target.UnpublishedLimits[0])
		}, "target.unpublished_limits[1].dimension: \"acceleration\" is recorded with a value or listed twice"},
		{"unpublished source", func(c *Config) { unpub(c).Source = " " }, "target.unpublished_limits[0].source: required"},
		{"unpublished source scheme", func(c *Config) { unpub(c).Source = "ftp://example.com/limits" }, "target.unpublished_limits[0].source: \"ftp://example.com/limits\" is not an http"},
		{"unpublished retrieved", func(c *Config) { unpub(c).Retrieved = "7 October 2026" }, "target.unpublished_limits[0].retrieved: a date as YYYY-MM-DD"},
		{"unpublished hash", func(c *Config) { unpub(c).SHA256 = "abc" }, "target.unpublished_limits[0].sha256: 64 lowercase hex"},
		{"unpublished ruling undated", func(c *Config) { unpub(c).Ruled = "" }, "target.unpublished_limits[0].ruled: a date as YYYY-MM-DD required, got \"\""},
		{"unpublished ruling date", func(c *Config) { unpub(c).Ruled = "8 October 2026" }, "target.unpublished_limits[0].ruled: a date as YYYY-MM-DD"},
		{"unpublished ruling before retrieval", func(c *Config) { unpub(c).Ruled = "2026-10-06" }, "target.unpublished_limits[0].ruled: 2026-10-06 is before retrieved 2026-10-07"},
		{"unpublished ruling unrecorded", func(c *Config) { unpub(c).Ruling = " " }, "target.unpublished_limits[0].ruling: required"},
		{"retained header name", func(c *Config) { c.Target.RetainedHeaders = []string{"X Ratelimit"} }, `target.retained_headers[0]: "X Ratelimit" is not a header name, optionally ending in *`},
		{"retained header listed twice", func(c *Config) {
			c.Target.RetainedHeaders = []string{"x-ratelimit-limit-requests", "X-Ratelimit-Limit-Requests"}
		}, `target.retained_headers[1]: "X-Ratelimit-Limit-Requests" listed twice`},
		{"retained header not recorded", func(c *Config) { c.Target.RetainedHeaders = []string{"x-request-id"} }, `target.retained_headers[0]: "x-request-id" matches names target.response_headers does not record`},
		{"retained pattern wider than recorded", func(c *Config) { c.Target.RetainedHeaders = []string{"x-rate*"} }, `target.retained_headers[0]: "x-rate*" matches names target.response_headers does not record`},
		{"retained pattern over a literal", func(c *Config) {
			c.Target.ResponseHeaders = []string{"Retry-After", "x-ratelimit-limit-requests"}
			c.Target.RetainedHeaders = []string{"x-ratelimit-limit-*"}
		}, `target.retained_headers[0]: "x-ratelimit-limit-*" matches names target.response_headers does not record`},
		{"retained Retry-After", func(c *Config) { c.Target.RetainedHeaders = []string{"retry-after"} }, `target.retained_headers[0]: "retry-after" matches Retry-After, whose values the per-step tables print`},
		{"retained pattern over Retry-After", func(c *Config) {
			c.Target.ResponseHeaders = []string{"Retry-*", "x-ratelimit-*"}
			c.Target.RetainedHeaders = []string{"x-ratelimit-*", "retry-*"}
		}, `target.retained_headers[1]: "retry-*" matches Retry-After, whose values the per-step tables print`},
		{"no naming", func(c *Config) { c.Target.Naming = nil }, "target.naming: required"},
		{"naming provider", func(c *Config) { c.Target.Naming.Provider = "" }, "target.naming.provider: required"},
		{"naming lines", func(c *Config) { c.Target.Naming.Lines = nil }, "target.naming.lines: required"},
		{"naming empty line", func(c *Config) { c.Target.Naming.Lines[1] = " " }, "target.naming.lines[1]: empty"},
		{"naming repeated line", func(c *Config) { c.Target.Naming.Lines[1] = c.Target.Naming.Lines[0] }, "target.naming.lines[1]: listed twice"},
		{"permission unrecorded", func(c *Config) { c.Target.Naming.PermissionRequired = true }, "target.naming.permission_record: required"},
		{"status 200 documented", func(c *Config) { doc(c).Status = 200 }, "target.status_docs[0].status: an HTTP status from 100 to 599 other than 200 required, got 200"},
		{"status 600 documented", func(c *Config) { doc(c).Status = 600 }, "target.status_docs[0].status: an HTTP status"},
		{"status unset", func(c *Config) { doc(c).Status = 0 }, "target.status_docs[0].status: an HTTP status"},
		{"status documented twice", func(c *Config) {
			doc(c)
			c.Target.StatusDocs = append(c.Target.StatusDocs, c.Target.StatusDocs[0])
		}, "target.status_docs[1].status: 529 documented twice"},
		{"status meaning", func(c *Config) { doc(c).Meaning = " " }, "target.status_docs[0].meaning: required"},
		{"status source", func(c *Config) { doc(c).Source = "" }, "target.status_docs[0].source: required"},
		{"status source scheme", func(c *Config) { doc(c).Source = "ftp://example.com/errors" }, "target.status_docs[0].source: \"ftp://example.com/errors\" is not an http"},
		{"status date", func(c *Config) { doc(c).Retrieved = "7 October 2026" }, "target.status_docs[0].retrieved: a date as YYYY-MM-DD"},
		{"error type unset", func(c *Config) { edoc(c).Type = "" }, "target.error_docs[0].type: an error type with no surrounding space required, got \"\""},
		{"error type spaced", func(c *Config) { edoc(c).Type = " overloaded_error" }, "target.error_docs[0].type: an error type"},
		{"error type documented twice", func(c *Config) {
			edoc(c)
			c.Target.ErrorDocs = append(c.Target.ErrorDocs, c.Target.ErrorDocs[0])
		}, "target.error_docs[1].type: \"overloaded_error\" documented twice"},
		{"error status 200", func(c *Config) { edoc(c).Status = 200 }, "target.error_docs[0].status: 0 or an HTTP status from 100 to 599 other than 200 required, got 200"},
		{"error status 99", func(c *Config) { edoc(c).Status = 99 }, "target.error_docs[0].status: 0 or an HTTP status"},
		{"error meaning", func(c *Config) { edoc(c).Meaning = "" }, "target.error_docs[0].meaning: required"},
		{"error source", func(c *Config) { edoc(c).Source = " " }, "target.error_docs[0].source: required"},
		{"error source scheme", func(c *Config) { edoc(c).Source = "ftp://example.com/errors" }, "target.error_docs[0].source: \"ftp://example.com/errors\" is not an http"},
		{"error date", func(c *Config) { edoc(c).Retrieved = "2026-13-01" }, "target.error_docs[0].retrieved: a date as YYYY-MM-DD"},
		{"billing status 200", func(c *Config) { bill(c).Status = 200 }, "target.billing_refusals[0].status: a 4xx or 5xx status required, got 200"},
		{"billing status 600", func(c *Config) { bill(c).Status = 600 }, "target.billing_refusals[0].status: a 4xx or 5xx status required"},
		{"billing body spaced", func(c *Config) { bill(c).BodyContains = "blocked_api_access " }, "target.billing_refusals[0].body_contains: surrounding space"},
		{"billing recorded twice", func(c *Config) {
			b := bill(c)
			c.Target.BillingRefusals = append(c.Target.BillingRefusals, *b)
			c.Target.BillingRefusals[1].Meaning = "other words"
		}, "target.billing_refusals[1]: status 400 with body \"blocked_api_access\" recorded twice"},
		{"billing meaning", func(c *Config) { bill(c).Meaning = "" }, "target.billing_refusals[0].meaning: required"},
		{"billing source", func(c *Config) { bill(c).Source = "" }, "target.billing_refusals[0].source: required"},
		{"billing date", func(c *Config) { bill(c).Retrieved = "2026-10" }, "target.billing_refusals[0].retrieved: a date as YYYY-MM-DD"},
		{"balance kind", func(c *Config) { bal(c).Kind = "console_only" }, "target.balance_unavailable.kind: must be one of [\"prepaid\" \"postpaid\"], got \"console_only\""},
		{"balance postpaid uncovered", func(c *Config) {
			bal(c)
			c.Target.Limits = c.Target.Limits[:len(c.Target.Limits)-1]
		}, "target.balance_unavailable.kind: postpaid needs target.limits to record spend_per_month_usd"},
		{"balance prepaid uncovered", func(c *Config) { bal(c).Kind = BalancePrepaid }, "target.balance_unavailable.kind: prepaid needs target.limits to record auto_reload_threshold_usd"},
		{"balance reason", func(c *Config) { bal(c).Reason = " " }, "target.balance_unavailable.reason: required"},
		{"balance ruled", func(c *Config) { bal(c).Ruled = "7 October 2026" }, "target.balance_unavailable.ruled: a date as YYYY-MM-DD required, got \"7 October 2026\""},
		{"balance ruling", func(c *Config) { bal(c).Ruling = "" }, "target.balance_unavailable.ruling: required"},
	} {
		c := loadRef(t, releaseRef)
		tc.mutate(c)
		if err := c.Validate(); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: must fail naming %q, got: %v", tc.name, tc.want, err)
		}
	}
}

// Operator-set limits, rolling spend windows, token countings, URL
// sources, recorded permission, documented statuses, documented in-band
// error types, with and without a status, and billing refusals, with and
// without a body string, load.
// A rate, token or spend-window limit is evaluated over the windows it
// records, by default the window its value is stated over; no other
// limit has a window.
func TestLimitWindows(t *testing.T) {
	for _, c := range []struct {
		l    Limit
		want []float64
	}{
		{Limit{Dimension: LimitRPM}, []float64{60}},
		{Limit{Dimension: LimitRPM, EvaluationWindowsS: []float64{1, 10, 60}}, []float64{1, 10, 60}},
		{Limit{Dimension: LimitRPS}, []float64{1}},
		{Limit{Dimension: LimitTPM}, []float64{60}},
		{Limit{Dimension: LimitInputTPM}, []float64{60}},
		{Limit{Dimension: LimitOutputTPM}, []float64{60}},
		{Limit{Dimension: LimitSpendWindow, WindowS: 600}, []float64{600}},
		{Limit{Dimension: LimitRPD}, nil},
		{Limit{Dimension: LimitConcurrency}, nil},
		{Limit{Dimension: LimitSpendMonth}, nil},
	} {
		if got := c.l.WindowsS(); !slices.Equal(got, c.want) {
			t.Errorf("%s: windows %v, want %v", c.l.Dimension, got, c.want)
		}
	}
	cfg, err := LoadFile("../../configs/release.reference.yaml")
	if err != nil {
		t.Fatal(err)
	}
	cfg.Target.Limits[0].EvaluationWindowsS = []float64{1, 10, 60}
	if err := cfg.Validate(); err != nil {
		t.Errorf("windows 1, 10 and 60 s on requests_per_minute: %v", err)
	}
}

func TestReleaseLimitAndNamingForms(t *testing.T) {
	c := loadRef(t, releaseRef)
	c.Target.Limits = append(c.Target.Limits,
		Limit{Dimension: LimitSpendWindow, Value: 10, WindowS: 600, Marking: MarkingPublic, OutputAtGeneration: true, Source: "https://ai.google.dev/gemini-api/docs/rate-limits", Retrieved: "2026-10-07", SHA256: strings.Repeat("ab", 32)},
		Limit{Dimension: LimitOutputTPM, Value: 1e6, Marking: MarkingPublic, OutputAtGeneration: true, Source: "https://example.test/limits", Retrieved: "2026-10-07", SHA256: strings.Repeat("0", 64)},
		Limit{Dimension: LimitTPM, Value: 1e6, Marking: MarkingPublic, Counting: CountingOutputBurndown, OutputBurndown: 5, OutputAtGeneration: true, Source: "https://example.test/limits", Retrieved: "2026-10-07", SHA256: strings.Repeat("0", 64)},
		Limit{Dimension: LimitSpendMonth, Value: 10, OperatorSet: true, Marking: MarkingPublic, Source: "spend-limit.png", Retrieved: "2026-10-07", SHA256: strings.Repeat("0", 64)},
		Limit{Dimension: LimitTPD, Value: 7e8, Marking: MarkingPublic, Counting: CountingOutputBurndown, OutputBurndown: 15, ResetZone: "UTC", Source: "quotas.png", Retrieved: "2026-10-07", SHA256: strings.Repeat("0", 64)},
		Limit{Dimension: LimitRPD, Value: 10000, Marking: MarkingPublic, ResetZone: "America/Los_Angeles", Source: "quotas.png", Retrieved: "2026-10-07", SHA256: strings.Repeat("0", 64)},
		Limit{Dimension: LimitTPM, Value: 1e6, Marking: MarkingConfidential, Counting: CountingInput, Source: "limits.png", Retrieved: "2026-10-07", HMACSHA256: strings.Repeat("0", 64)},
	)
	c.Target.RetainedHeaders = []string{"x-ratelimit-*"}
	c.Target.Naming.PermissionRequired, c.Target.Naming.PermissionRecord = true, "manifest: written permission"
	c.Target.StatusDocs = []StatusDoc{
		{Status: 529, Meaning: "overloaded", Source: "https://example.test/errors", Retrieved: "2026-10-07"},
		{Status: 503, Meaning: "service unavailable", Source: "errors.png", Retrieved: "2026-10-07"},
	}
	c.Target.ErrorDocs = []ErrorDoc{
		{Type: "overloaded_error", Status: 529, Meaning: "overloaded", Source: "https://example.test/errors", Retrieved: "2026-10-07"},
		{Type: "server_error", Meaning: "server error", Source: "errors.png", Retrieved: "2026-10-07"},
	}
	c.Target.BillingRefusals = []BillingRefusal{
		{Status: 400, BodyContains: "blocked_api_access", Meaning: "spend limit reached", Source: "https://example.test/errors", Retrieved: "2026-10-07"},
		{Status: 400, BodyContains: "usage limits", Meaning: "spend limit reached", Source: "errors.png", Retrieved: "2026-10-07"},
		{Status: 402, Meaning: "balance exhausted", Source: "errors.png", Retrieved: "2026-10-07"},
	}
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}
}

// target.probe.limits_retained loads from YAML on a release target with
// a limits read, and is refused without one.
func TestReleaseLimitsRetained(t *testing.T) {
	raw, err := os.ReadFile(releaseRef)
	if err != nil {
		t.Fatal(err)
	}
	line := "  response_headers: [Retry-After, x-ratelimit-*]\n"
	read := "    limits_url: https://api.groq.com/openai/v1/models\n    limits_auth_scheme: Bearer\n"
	for _, tc := range []struct {
		name, probe, want string
	}{
		{"with a limits read", read + "    limits_retained: true\n", ""},
		{"without a limits read", "    limits_retained: true\n", "target.probe.limits_retained: set without limits_url"},
	} {
		edited := strings.Replace(string(raw), line, line+"  probe:\n"+tc.probe, 1)
		if edited == string(raw) {
			t.Fatal("reference no longer carries the response_headers line this test edits")
		}
		c, err := Parse([]byte(edited))
		switch {
		case tc.want == "" && (err != nil || c.Target.Probe == nil || !c.Target.Probe.LimitsRetained):
			t.Errorf("%s: must load with limits_retained set, got %v", tc.name, err)
		case tc.want != "" && (err == nil || !strings.Contains(err.Error(), tc.want)):
			t.Errorf("%s: must fail naming %q, got: %v", tc.name, tc.want, err)
		}
	}
}

// withBalanceRuling is the release reference with a limit of dimension
// added and a balance_unavailable ruling of kind, its kind line left out
// where kind is empty.
func withBalanceRuling(t *testing.T, kind, dimension string) string {
	t.Helper()
	raw, err := os.ReadFile(releaseRef)
	if err != nil {
		t.Fatal(err)
	}
	const limits, naming = "  limits:\n", "  naming:\n"
	if strings.Count(string(raw), limits) != 1 || strings.Count(string(raw), naming) != 1 {
		t.Fatal("reference no longer carries the limits and naming lines this test edits")
	}
	limit := "    - dimension: " + dimension + "\n      value: 10\n      marking: public\n      operator_set: true\n" +
		"      source: spend-limit.png\n      retrieved: 2026-10-07\n      sha256: \"" + strings.Repeat("0", 64) + "\"\n"
	ruling := "  balance_unavailable:\n"
	if kind != "" {
		ruling += "    kind: " + kind + "\n"
	}
	ruling += "    reason: shown in the console only\n    ruled: 2026-10-07\n    ruling: rulings.md\n"
	edited := strings.Replace(string(raw), limits, limits+limit, 1)
	return strings.Replace(edited, naming, ruling+naming, 1)
}

// A balance_unavailable ruling loads from YAML beside the limit its kind
// names, and is refused beside the other kind's limit or without a kind.
func TestReleaseBalanceRuling(t *testing.T) {
	for _, tc := range []struct {
		name, kind, dimension, want string
	}{
		{"postpaid with a monthly spend limit", BalancePostpaid, LimitSpendMonth, ""},
		{"prepaid with an auto-reload threshold", BalancePrepaid, LimitReloadThreshold, ""},
		{"postpaid with an auto-reload threshold", BalancePostpaid, LimitReloadThreshold, "target.balance_unavailable.kind: postpaid needs target.limits to record spend_per_month_usd"},
		{"prepaid with a monthly spend limit", BalancePrepaid, LimitSpendMonth, "target.balance_unavailable.kind: prepaid needs target.limits to record auto_reload_threshold_usd"},
		{"no kind", "", LimitSpendMonth, "target.balance_unavailable.kind: must be one of [\"prepaid\" \"postpaid\"], got \"\""},
	} {
		c, err := Parse([]byte(withBalanceRuling(t, tc.kind, tc.dimension)))
		switch {
		case tc.want == "" && (err != nil || c.Target.BalanceUnavailable == nil || c.Target.BalanceUnavailable.Kind != tc.kind):
			t.Errorf("%s: must load with kind %q, got %v", tc.name, tc.kind, err)
		case tc.want != "" && (err == nil || !strings.Contains(err.Error(), tc.want)):
			t.Errorf("%s: must fail naming %q, got: %v", tc.name, tc.want, err)
		}
	}
}

// Unpublished limits load from YAML, with URL and file sources and a
// ruling on the retrieval date or later, beside a recorded limit of
// another dimension.
func TestReleaseUnpublishedLimits(t *testing.T) {
	raw, err := os.ReadFile(releaseRef)
	if err != nil {
		t.Fatal(err)
	}
	const entries = `  unpublished_limits:
    - dimension: acceleration
      source: https://example.test/rate-limits
      retrieved: 2026-10-07
      sha256: "abababababababababababababababababababababababababababababababab"
      ruled: 2026-10-07
      ruling: rulings/2026-10-07-acceleration.md
    - dimension: concurrent_requests
      source: limits.png
      retrieved: 2026-10-07
      sha256: "0000000000000000000000000000000000000000000000000000000000000000"
      ruled: 2026-10-09
      ruling: rulings/2026-10-09-concurrency.md
  naming:
`
	with := strings.Replace(string(raw), "  naming:\n", entries, 1)
	if with == string(raw) {
		t.Fatal("no naming block in the reference")
	}
	c, err := Parse([]byte(with))
	if err != nil {
		t.Fatal(err)
	}
	want := []UnpublishedLimit{
		{Dimension: "acceleration", Source: "https://example.test/rate-limits", Retrieved: "2026-10-07", SHA256: strings.Repeat("ab", 32), Ruled: "2026-10-07", Ruling: "rulings/2026-10-07-acceleration.md"},
		{Dimension: LimitConcurrency, Source: "limits.png", Retrieved: "2026-10-07", SHA256: strings.Repeat("0", 64), Ruled: "2026-10-09", Ruling: "rulings/2026-10-09-concurrency.md"},
	}
	if !slices.Equal(c.Target.UnpublishedLimits, want) {
		t.Errorf("unpublished limits %+v", c.Target.UnpublishedLimits)
	}
	if _, err := Parse([]byte(strings.Replace(with, "      ruled: 2026-10-09\n", "      ruled: 2026-10-09\n      cap_rps: 1\n", 1))); err == nil || !strings.Contains(err.Error(), "cap_rps") {
		t.Errorf("an unknown field in an entry: got %v", err)
	}
}

// Retained headers load from YAML as literal names and prefixes inside
// the recorded allowlist, and match without regard to case.
func TestReleaseRetainedHeaders(t *testing.T) {
	raw, err := os.ReadFile(releaseRef)
	if err != nil {
		t.Fatal(err)
	}
	with := strings.Replace(string(raw), "  naming:\n", "  retained_headers: [x-ratelimit-limit-*, X-Ratelimit-Remaining-Tokens]\n  naming:\n", 1)
	if with == string(raw) {
		t.Fatal("no naming block in the reference")
	}
	c, err := Parse([]byte(with))
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{"x-ratelimit-limit-*", "X-Ratelimit-Remaining-Tokens"}; !slices.Equal(c.Target.RetainedHeaders, want) {
		t.Errorf("retained headers %q, want %q", c.Target.RetainedHeaders, want)
	}
	for name, want := range map[string]bool{
		"X-Ratelimit-Limit-Requests":     true,
		"x-ratelimit-limit-tokens":       true,
		"X-Ratelimit-Remaining-Tokens":   true,
		"X-Ratelimit-Remaining-Requests": false,
		"X-Ratelimit-Limit":              false,
		"Retry-After":                    false,
	} {
		if got := c.Target.HeaderRetained(name); got != want {
			t.Errorf("HeaderRetained(%q) = %v, want %v", name, got, want)
		}
	}
}

// A target with a confidential limit retains each recorded header other
// than Retry-After and a request identifier named in full, and the limits
// body where it reads one.
func TestReleaseConfidentialRetention(t *testing.T) {
	read := &TargetProbe{LimitsURL: "https://api.groq.com/openai/v1/models", LimitsAuthScheme: "Bearer"}
	kept := &TargetProbe{LimitsURL: read.LimitsURL, LimitsAuthScheme: read.LimitsAuthScheme, LimitsRetained: true}
	for _, tc := range []struct {
		name               string
		confidential       bool
		recorded, retained []string
		probe              *TargetProbe
		want               string
	}{
		{"public limits", false, []string{"Retry-After", "x-ratelimit-*"}, nil, read, ""},
		{"prefix retained", true, []string{"Retry-After", "x-ratelimit-*"}, []string{"x-ratelimit-*"}, nil, ""},
		{"name retained in another case", true, []string{"Retry-After", "x-ratelimit-limit-tokens", "x-request-id"}, []string{"X-RateLimit-Limit-Tokens"}, nil, ""},
		{"limits body retained", true, []string{"Retry-After"}, nil, kept, ""},
		{"request identifiers in any case", true, []string{"RETRY-AFTER", "request-id", "x-amzn-RequestId"}, nil, nil, ""},
		{"quota name retained", true, []string{"Retry-After", "x-quota-remaining-tokens"}, []string{"X-Quota-Remaining-Tokens"}, nil, ""},
		{"prefix not retained", true, []string{"Retry-After", "x-ratelimit-*"}, nil, nil, `target.response_headers[1]: "x-ratelimit-*" is neither Retry-After nor a request identifier and no retained_headers entry covers it`},
		{"prefix retained in part", true, []string{"Retry-After", "x-ratelimit-*"}, []string{"x-ratelimit-limit-*"}, nil, `target.response_headers[1]: "x-ratelimit-*" is neither`},
		{"name not retained", true, []string{"Retry-After", "anthropic-RateLimit-tokens-limit"}, nil, nil, `target.response_headers[1]: "anthropic-RateLimit-tokens-limit" is neither`},
		{"another prefix", true, []string{"Retry-After", "x-request-*"}, nil, nil, `target.response_headers[1]: "x-request-*" is neither`},
		{"quota name not retained", true, []string{"Retry-After", "x-quota-remaining-tokens"}, nil, nil, `target.response_headers[1]: "x-quota-remaining-tokens" is neither`},
		{"request identifier prefix", true, []string{"Retry-After", "x-request-id*"}, nil, nil, `target.response_headers[1]: "x-request-id*" is neither`},
		{"Retry-After prefix", true, []string{"Retry-After", "Retry-*"}, nil, nil, `target.response_headers[1]: "Retry-*" is neither`},
		{"limits body published", true, []string{"Retry-After"}, nil, read, "target.probe.limits_retained: required with limits_url on a target with a confidential limit"},
	} {
		c := loadRef(t, releaseRef)
		if tc.confidential {
			l := &c.Target.Limits[1]
			l.Marking, l.SHA256, l.HMACSHA256 = MarkingConfidential, "", l.SHA256
		}
		c.Target.ResponseHeaders, c.Target.RetainedHeaders, c.Target.Probe = tc.recorded, tc.retained, tc.probe
		err := c.Validate()
		switch {
		case tc.want == "" && err != nil:
			t.Errorf("%s: must load, got: %v", tc.name, err)
		case tc.want != "" && (err == nil || !strings.Contains(err.Error(), tc.want)):
			t.Errorf("%s: must fail naming %q, got: %v", tc.name, tc.want, err)
		}
	}
}

func TestRequestIDHeader(t *testing.T) {
	for name, want := range map[string]bool{
		"X-Request-Id":          true,
		"request-id":            true,
		"x-amzn-RequestId":      true,
		"X_REQUEST_ID":          true,
		"x-request-id-tokens":   false,
		"x-ratelimit-requestid": false,
		"x-quota-remaining":     false,
		"Retry-After":           false,
	} {
		if got := RequestIDHeader(name); got != want {
			t.Errorf("RequestIDHeader(%q) = %v, want %v", name, got, want)
		}
	}
}

// Retry-After is recorded by a literal name or a prefix, in any case; a
// near miss does not record it.
func TestReleaseRetryAfterRecorded(t *testing.T) {
	for _, tc := range []struct {
		allow    []string
		recorded bool
	}{
		{[]string{"retry-after"}, true},
		{[]string{"RETRY-AFTER"}, true},
		{[]string{"x-ratelimit-*", "Retry-*"}, true},
		{[]string{"Retry-After-*"}, false},
		{[]string{"Retry"}, false},
		{[]string{"x-retry-after"}, false},
	} {
		c := loadRef(t, releaseRef)
		c.Target.ResponseHeaders = tc.allow
		err := c.Validate()
		refused := err != nil && strings.Contains(err.Error(), "target.response_headers: must record Retry-After")
		if refused == tc.recorded || (tc.recorded && err != nil) {
			t.Errorf("%q: recorded %v, got: %v", tc.allow, tc.recorded, err)
		}
	}
}

// A parameter the target rejects loads as not applied, from YAML for a
// chat-completions target and for each Messages parameter, when the body
// omits it.
func TestReleaseNotApplied(t *testing.T) {
	raw, err := os.ReadFile(releaseRef)
	if err != nil {
		t.Fatal(err)
	}
	with := strings.Replace(string(raw), `, "reasoning_format": "parsed"}`, "}", 1)
	with = strings.Replace(with, "  naming:\n", "  not_applied: [reasoning_format]\n  naming:\n", 1)
	if strings.Contains(with, "reasoning_format\": ") || !strings.Contains(with, "not_applied: [reasoning_format]") {
		t.Fatal("the reference no longer carries the body line or the naming block this test edits")
	}
	c, err := Parse([]byte(with))
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(c.Target.NotApplied, []string{"reasoning_format"}) {
		t.Errorf("not_applied %q", c.Target.NotApplied)
	}

	const messages = `{"model":"openai/gpt-oss-120b","system":"s","messages":[{"role":"user","content":"{{case}}"}],"stream":true,"max_tokens":512%s}`
	for _, tc := range []struct{ body, notApplied string }{
		{`,"output_config":{"effort":"low"}`, "thinking"},
		{`,"thinking":{"type":"between_tools"}`, "output_config"},
	} {
		c := loadRef(t, releaseRef)
		c.Target.Adapter = AdapterMessages
		c.Target.Body = strings.Replace(messages, "%s", tc.body, 1)
		c.Target.NotApplied = []string{tc.notApplied}
		if err := c.Validate(); err != nil {
			t.Errorf("messages, %s not applied: %v", tc.notApplied, err)
		}
	}
}

func TestReleaseBody(t *testing.T) {
	const chat = `{"model":"openai/gpt-oss-120b","messages":[{"role":"user","content":"{{case}}"}],"stream":true,%s}`
	const messages = `{"model":"openai/gpt-oss-120b","system":"s","messages":[{"role":"user","content":"{{case}}"}],"stream":true,%s}`
	for _, tc := range []struct {
		name, adapter, body, want string
	}{
		{"chat max_completion_tokens", AdapterChatCompletions, `"max_completion_tokens":512`, ""},
		{"chat max_tokens", AdapterChatCompletions, `"max_tokens":512`, ""},
		{"messages max_tokens", AdapterMessages, `"max_tokens":512`, ""},
		{"messages max_completion_tokens", AdapterMessages, `"max_completion_tokens":512`, `"max_completion_tokens" is not the ceiling key of the "messages" adapter`},
		{"chat both keys", AdapterChatCompletions, `"max_tokens":512,"max_completion_tokens":512`, `["max_tokens" "max_completion_tokens"] both set`},
		{"chat no ceiling", AdapterChatCompletions, `"reasoning_effort":"low"`, `one ceiling key of ["max_tokens" "max_completion_tokens"] required`},
		{"messages no ceiling", AdapterMessages, `"thinking":{"type":"between_tools"}`, `one ceiling key of ["max_tokens"] required`},
		{"ceiling off", AdapterChatCompletions, `"max_tokens":513`, `"max_tokens" must be release.shape.ceiling_tokens (512), got 513`},
		{"ceiling as a string", AdapterChatCompletions, `"max_tokens":"512"`, `"max_tokens" must be release.shape.ceiling_tokens (512), got "512"`},
		{"temperature", AdapterChatCompletions, `"max_tokens":512,"temperature":0`, `"temperature" is not sent`},
		{"top_p", AdapterMessages, `"max_tokens":512,"top_p":1`, `"top_p" is not sent`},
		{"ignore_eos", AdapterChatCompletions, `"max_tokens":512,"ignore_eos":false`, `"ignore_eos" is not sent`},
		{"min_tokens", AdapterChatCompletions, `"max_tokens":512,"min_tokens":512`, `"min_tokens" is not sent`},
	} {
		tmpl := chat
		if tc.adapter == AdapterMessages {
			tmpl = messages
		}
		c := loadRef(t, releaseRef)
		c.Target.Adapter = tc.adapter
		c.Target.Body = strings.Replace(tmpl, "%s", tc.body, 1)
		err := c.Validate()
		switch {
		case tc.want == "" && err != nil:
			t.Errorf("%s: must validate: %v", tc.name, err)
		case tc.want != "" && (err == nil || !strings.Contains(err.Error(), "target.body: "+tc.want)):
			t.Errorf("%s: must fail naming %q, got: %v", tc.name, tc.want, err)
		}
	}
}

// A release body's top-level "model", where present, is the string
// target.model_name.
func TestReleaseBodyModel(t *testing.T) {
	const chat = `{%s"messages":[{"role":"user","content":"{{case}}"}],"stream":true,"max_completion_tokens":512}`
	for _, tc := range []struct{ name, model, want string }{
		{"same", `"model":"openai/gpt-oss-120b",`, ""},
		{"absent", ``, ""},
		{"other", `"model":"openai/gpt-oss-20b",`, `target.body: "model" must be target.model_name ("openai/gpt-oss-120b"), got "openai/gpt-oss-20b"`},
		{"case differs", `"model":"OpenAI/gpt-oss-120b",`, `got "OpenAI/gpt-oss-120b"`},
		{"escaped same", `"model":"openai\/gpt-oss-120b",`, ""},
		{"null", `"model":null,`, `target.body: "model" must be target.model_name ("openai/gpt-oss-120b"), got null`},
		{"not a string", `"model":["openai/gpt-oss-120b"],`, `got ["openai/gpt-oss-120b"]`},
		{"nested only", `"metadata":{"model":"x"},`, ""},
	} {
		c := loadRef(t, releaseRef)
		c.Target.NotApplied = nil
		c.Target.Body = strings.Replace(chat, "%s", tc.model, 1)
		err := c.Validate()
		switch {
		case tc.want == "" && err != nil:
			t.Errorf("%s: must validate: %v", tc.name, err)
		case tc.want != "" && (err == nil || !strings.Contains(err.Error(), tc.want)):
			t.Errorf("%s: must fail naming %q, got: %v", tc.name, tc.want, err)
		}
	}
}

// ReleaseBodyAt changes the top-level ceiling key's number and no other
// byte; the reference's body at 1024 differs from its own in that number.
func TestReleaseBodyAt(t *testing.T) {
	c := loadRef(t, releaseRef)
	const at512, at1024 = `"max_completion_tokens": 512,`, `"max_completion_tokens": 1024,`
	if got, err := ReleaseBodyAt(c.Target.Body, c.Target.Adapter, 1024); err != nil || strings.Count(c.Target.Body, at512) != 1 ||
		got != strings.Replace(c.Target.Body, at512, at1024, 1) {
		t.Fatalf("reference at 1024: %v\n%s", err, got)
	}
	if got, err := ReleaseBodyAt(c.Target.Body, c.Target.Adapter, 512); err != nil || got != c.Target.Body {
		t.Fatalf("reference at 512: %v", err)
	}
	for _, tc := range []struct {
		name, adapter, body, want string
	}{
		{"spaces kept", AdapterChatCompletions, `{ "max_tokens" :  512 , "stream":true}`, `{ "max_tokens" :  1024 , "stream":true}`},
		{"last key", AdapterChatCompletions, `{"stream":true,"max_completion_tokens":512}`, `{"stream":true,"max_completion_tokens":1024}`},
		{"nested key kept", AdapterMessages, `{"thinking":{"max_tokens":512},"max_tokens":512,"x":[512]}`, `{"thinking":{"max_tokens":512},"max_tokens":1024,"x":[512]}`},
		{"key in a string kept", AdapterMessages, `{"system":"\"max_tokens\": 512","max_tokens":512}`, `{"system":"\"max_tokens\": 512","max_tokens":1024}`},
		{"messages has one ceiling key", AdapterMessages, `{"max_completion_tokens":512,"max_tokens":512}`, `{"max_completion_tokens":512,"max_tokens":1024}`},
		{"not an object", AdapterChatCompletions, `[512]`, "not a JSON object"},
		{"no ceiling key", AdapterMessages, `{"stream":true}`, `one ceiling key of ["max_tokens"] required, got 0`},
		{"both keys", AdapterChatCompletions, `{"max_tokens":512,"max_completion_tokens":512}`, `one ceiling key of ["max_tokens" "max_completion_tokens"] required, got 2`},
		{"string ceiling", AdapterChatCompletions, `{"max_tokens":"512"}`, `ceiling key "max_tokens" is not a number`},
	} {
		got, err := ReleaseBodyAt(tc.body, tc.adapter, 1024)
		if err != nil {
			got = err.Error()
		}
		if got != tc.want {
			t.Errorf("%s: got %s, want %s", tc.name, got, tc.want)
		}
	}
}

// The reference keeps model output under a Groq terms record; none
// stops the frame store keeping it; each part of the record is required
// under the release profile. A target with no retention keeps output.
func TestReleaseRetention(t *testing.T) {
	c := loadRef(t, releaseRef)
	r := c.Target.Retention
	if r == nil || r.ModelOutput != RetainProtocolPeriod || r.Source != "https://console.groq.com/docs/legal/services-agreement" || r.Retrieved != "2026-10-12" ||
		!strings.HasPrefix(r.Provision, "Groq Services Agreement, section 1:") || !strings.HasPrefix(r.Deletion, "None on the customer:") || !c.Target.KeepsModelOutput() {
		t.Fatalf("reference retention %+v", r)
	}
	c.Target.Retention.ModelOutput = RetainNone
	if err := c.Validate(); err != nil || c.Target.KeepsModelOutput() {
		t.Fatalf("none: %v, keeps %v", err, c.Target.KeepsModelOutput())
	}
	if !(&Target{}).KeepsModelOutput() {
		t.Error("a target with no retention keeps no output")
	}
	for _, tc := range []struct {
		name string
		edit func(*Target)
		want string
	}{
		{"absent", func(t *Target) { t.Retention = nil }, "target.retention: required under the release profile"},
		{"model_output empty", func(t *Target) { t.Retention.ModelOutput = "" }, `target.retention.model_output: must be one of ["protocol_period" "none"], got ""`},
		{"model_output unknown", func(t *Target) { t.Retention.ModelOutput = "12_months" }, `target.retention.model_output: must be one of ["protocol_period" "none"], got "12_months"`},
		{"no provision", func(t *Target) { t.Retention.Provision = " " }, "target.retention.provision: required"},
		{"no deletion", func(t *Target) { t.Retention.Deletion = "" }, "target.retention.deletion: required"},
		{"no source", func(t *Target) { t.Retention.Source = "" }, "target.retention.source: required"},
		{"bad source", func(t *Target) { t.Retention.Source = "https://" }, `target.retention.source: "https://" is not an http or https URL with a host`},
		{"bad date", func(t *Target) { t.Retention.Retrieved = "12 Oct 2026" }, `target.retention.retrieved: a date as YYYY-MM-DD required, got "12 Oct 2026"`},
		{"bad hash", func(t *Target) { t.Retention.SHA256 = strings.Repeat("A", 64) }, "target.retention.sha256: 64 lowercase hex characters required"},
	} {
		c := loadRef(t, releaseRef)
		tc.edit(&c.Target)
		if err := c.Validate(); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: want %q, got %v", tc.name, tc.want, err)
		}
	}
	c = loadRef(t, releaseRef)
	c.Target.Retention.Source = "groq-services-agreement.html"
	if err := c.Validate(); err != nil {
		t.Errorf("retained copy as source: %v", err)
	}
}

// A recorded reported_model becomes the expected identifier; without one
// it is model_name. Each part of the record is required, and its name
// must differ from model_name.
func TestReleaseReportedModel(t *testing.T) {
	c := loadRef(t, releaseRef)
	if c.Target.ReportedModel != nil || c.Target.ExpectedModel() != c.Target.ModelName {
		t.Fatalf("reference: reported_model %+v, expected %q", c.Target.ReportedModel, c.Target.ExpectedModel())
	}
	c.Target.ReportedModel = &ReportedModel{Name: "m-2026-10-01", Source: "https://example.com/models", Retrieved: "2026-10-12", SHA256: strings.Repeat("0", 64)}
	if err := c.Validate(); err != nil || c.Target.ExpectedModel() != "m-2026-10-01" {
		t.Fatalf("recorded: %v, expected %q", err, c.Target.ExpectedModel())
	}
	for _, tc := range []struct {
		name string
		edit func(*ReportedModel)
		want string
	}{
		{"no name", func(r *ReportedModel) { r.Name = "" }, `target.reported_model.name: a model identifier with no surrounding space required, got ""`},
		{"spaced name", func(r *ReportedModel) { r.Name = " m" }, `target.reported_model.name: a model identifier with no surrounding space required, got " m"`},
		{"model_name", func(r *ReportedModel) { r.Name = "openai/gpt-oss-120b" }, `target.reported_model.name: "openai/gpt-oss-120b" is target.model_name`},
		{"no source", func(r *ReportedModel) { r.Source = " " }, "target.reported_model.source: required"},
		{"bad source", func(r *ReportedModel) { r.Source = "https://" }, `target.reported_model.source: "https://" is not an http or https URL with a host`},
		{"bad date", func(r *ReportedModel) { r.Retrieved = "12 Oct 2026" }, `target.reported_model.retrieved: a date as YYYY-MM-DD required, got "12 Oct 2026"`},
		{"bad hash", func(r *ReportedModel) { r.SHA256 = "" }, "target.reported_model.sha256: 64 lowercase hex characters required"},
	} {
		c := loadRef(t, releaseRef)
		c.Target.ReportedModel = &ReportedModel{Name: "m-2026-10-01", Source: "models.html", Retrieved: "2026-10-12", SHA256: strings.Repeat("0", 64)}
		tc.edit(c.Target.ReportedModel)
		if err := c.Validate(); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: want %q, got %v", tc.name, tc.want, err)
		}
	}
}

// The release section and the release-only target fields refuse to load
// under every other profile.
func TestReleaseFieldsRefusedElsewhere(t *testing.T) {
	rel := loadRef(t, releaseRef)
	for _, ref := range []string{acRef, experimentRef, pilotRef} {
		c := loadRef(t, ref)
		c.Release = rel.Release
		want := "release: must be absent unless profile is \"release\""
		if ref == pilotRef {
			want = "release: must be absent under the pilot profile"
		}
		if err := c.Validate(); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: release section: got %v", ref, err)
		}
	}
	for _, f := range []func(*Target){
		func(t *Target) { t.Adapter = AdapterChatCompletions },
		func(t *Target) { t.Limits = rel.Target.Limits },
		func(t *Target) {
			t.UnpublishedLimits = []UnpublishedLimit{{Dimension: "acceleration", Source: "limits.png", Retrieved: "2026-10-07", SHA256: strings.Repeat("0", 64), Ruled: "2026-10-07", Ruling: "rulings.md"}}
		},
		func(t *Target) {
			t.ResponseHeaders = []string{"x-ratelimit-*"}
			t.RetainedHeaders = []string{"x-ratelimit-*"}
		},
		func(t *Target) { t.Naming = rel.Target.Naming },
		func(t *Target) {
			t.StatusDocs = []StatusDoc{{Status: 529, Meaning: "overloaded", Source: "errors.png", Retrieved: "2026-10-07"}}
		},
		func(t *Target) {
			t.ErrorDocs = []ErrorDoc{{Type: "overloaded_error", Meaning: "overloaded", Source: "errors.png", Retrieved: "2026-10-07"}}
		},
		func(t *Target) {
			t.BillingRefusals = []BillingRefusal{{Status: 402, Meaning: "balance exhausted", Source: "errors.png", Retrieved: "2026-10-07"}}
		},
		func(t *Target) {
			t.BalanceUnavailable = &BalanceUnavailable{Kind: BalancePostpaid, Reason: "postpaid account", Ruled: "2026-10-07", Ruling: "rulings.md"}
		},
		func(t *Target) { t.Retention = rel.Target.Retention },
		func(t *Target) {
			t.ReportedModel = &ReportedModel{Name: "m-2026-10-01", Source: "models.html", Retrieved: "2026-10-12", SHA256: strings.Repeat("0", 64)}
		},
		func(t *Target) { t.IPFamily = 4 },
	} {
		for _, ref := range []string{acRef, experimentRef} {
			c := loadRef(t, ref)
			f(&c.Target)
			if err := c.Validate(); err == nil || !strings.Contains(err.Error(), "target: adapter, limits, unpublished_limits, retained_headers, naming, status_docs, error_docs, billing_refusals, balance_unavailable, retention, reported_model and ip_family are set on the release profile's target only") {
				t.Errorf("%s: got %v", ref, err)
			}
		}
		p := loadRef(t, pilotRef)
		f(&p.Pilot.Targets[1])
		if err := p.Validate(); err == nil || !strings.Contains(err.Error(), "pilot.targets[1]: adapter, limits, unpublished_limits, retained_headers, naming, status_docs, error_docs, billing_refusals, balance_unavailable, retention, reported_model and ip_family are set on the release profile's target only") {
			t.Errorf("pilot: got %v", err)
		}
	}
}

// A typo in a release field never silently drops the pin.
func TestReleaseUnknownFieldRejected(t *testing.T) {
	raw := withBalanceRuling(t, BalancePostpaid, LimitSpendMonth)
	for _, from := range []string{"    drain_s: 90", "    deadline_s: 30", "    route_usd: \"10\"", "      retrieved: 2026-10-07", "    ruled: 2026-10-07"} {
		bad := strings.Replace(raw, from, from+"\n"+strings.Repeat(" ", len(from)-len(strings.TrimLeft(from, " ")))+"drain_ss: 90", 1)
		if bad == raw {
			t.Fatalf("%q not in the reference", from)
		}
		if _, err := Parse([]byte(bad)); err == nil || !strings.Contains(err.Error(), "drain_ss") {
			t.Errorf("unknown field after %q: got %v", from, err)
		}
	}
}

// A billing refusal matches its status and, where it names one, a body
// carrying its string.
func TestBillingRefusalMatches(t *testing.T) {
	body := []byte(`{"error":{"message":"You have reached your specified API usage limits."}}`)
	for _, tc := range []struct {
		b      BillingRefusal
		status int
		want   bool
	}{
		{BillingRefusal{Status: 400, BodyContains: "specified API usage limits"}, 400, true},
		{BillingRefusal{Status: 400, BodyContains: "specified API usage limits"}, 429, false},
		{BillingRefusal{Status: 400, BodyContains: "blocked_api_access"}, 400, false},
		{BillingRefusal{Status: 402}, 402, true},
		{BillingRefusal{Status: 402}, 400, false},
	} {
		if got := tc.b.Matches(tc.status, body); got != tc.want {
			t.Errorf("%+v on %d: %v, want %v", tc.b, tc.status, got, tc.want)
		}
	}
}

// ip_family loads as 0, 4 or 6 on the release profile's target.
func TestReleaseIPFamilyLoads(t *testing.T) {
	raw, err := os.ReadFile(releaseRef)
	if err != nil {
		t.Fatal(err)
	}
	for _, family := range []int{0, 4, 6} {
		b := bytes.Replace(raw, []byte("\n  adapter: chat_completions\n"), []byte(fmt.Sprintf("\n  adapter: chat_completions\n  ip_family: %d\n", family)), 1)
		if bytes.Equal(b, raw) {
			t.Fatal("no target.adapter line in the release reference")
		}
		c, err := Parse(b)
		if err != nil {
			t.Errorf("ip_family %d: %v", family, err)
			continue
		}
		if c.Target.IPFamily != family {
			t.Errorf("ip_family %d: loaded %d", family, c.Target.IPFamily)
		}
	}
}

// Release 1's configurations load with no address family and marshal with
// no ip_family key.
func TestRelease1ConfigsCarryNoIPFamily(t *testing.T) {
	paths, err := filepath.Glob("../../configs/release1/*.yaml")
	if err != nil || len(paths) == 0 {
		t.Fatalf("release 1 configurations: %v, %v", paths, err)
	}
	for _, p := range paths {
		c := loadRef(t, p)
		if c.Target.IPFamily != 0 {
			t.Errorf("%s: ip_family %d", p, c.Target.IPFamily)
		}
		y, err := yaml.Marshal(c)
		if err != nil {
			t.Fatal(err)
		}
		j, err := json.Marshal(c)
		if err != nil {
			t.Fatal(err)
		}
		if bytes.Contains(y, []byte("ip_family")) || bytes.Contains(j, []byte("ip_family")) {
			t.Errorf("%s: marshalled with an ip_family key", p)
		}
	}
}

// connections_ahead loads as 0 or 4 under the release profile, over an
// https endpoint with the scheme in either case.
func TestReleaseConnectionsAheadLoads(t *testing.T) {
	raw, err := os.ReadFile(releaseRef)
	if err != nil {
		t.Fatal(err)
	}
	const line = "\n  connections: 32           # pinned (HA3 point 5)\n"
	for _, ahead := range []int{0, PinnedReleaseConnectionsAhead} {
		b := bytes.Replace(raw, []byte(line), []byte(fmt.Sprintf("%s  connections_ahead: %d\n", line, ahead)), 1)
		if bytes.Equal(b, raw) {
			t.Fatal("no load.connections line in the release reference")
		}
		c, err := Parse(b)
		if err != nil {
			t.Errorf("connections_ahead %d: %v", ahead, err)
			continue
		}
		if c.Load.ConnectionsAhead != ahead {
			t.Errorf("connections_ahead %d: loaded %d", ahead, c.Load.ConnectionsAhead)
		}
	}
	c := loadRef(t, releaseRef)
	c.Load.ConnectionsAhead = PinnedReleaseConnectionsAhead
	c.Target.EndpointURL = "HTTPS" + strings.TrimPrefix(c.Target.EndpointURL, "https")
	if err := c.Validate(); err != nil {
		t.Errorf("connections_ahead %d over %s: %v", PinnedReleaseConnectionsAhead, c.Target.EndpointURL, err)
	}
}

// load.connections_ahead refuses to load under every other profile.
func TestConnectionsAheadRefusedElsewhere(t *testing.T) {
	for _, ref := range []string{acRef, experimentRef, processKillRef, processKillMock, pilotRef} {
		for _, ahead := range []int{1, PinnedReleaseConnectionsAhead, -1} {
			c := loadRef(t, ref)
			c.Load.ConnectionsAhead = ahead
			want := fmt.Sprintf("load.connections_ahead: set under the release profile only, got %d", ahead)
			if err := c.Validate(); err == nil || !strings.Contains(err.Error(), want) {
				t.Errorf("%s: connections_ahead %d: got %v", ref, ahead, err)
			}
		}
	}
}

// Release 1's configurations load with no connections opened ahead and
// marshal with no connections_ahead key; the release reference marshals
// with the key only where it is set.
func TestRelease1ConfigsCarryNoConnectionsAhead(t *testing.T) {
	paths, err := filepath.Glob("../../configs/release1/*.yaml")
	if err != nil || len(paths) == 0 {
		t.Fatalf("release 1 configurations: %v, %v", paths, err)
	}
	marshal := func(c *Config) (y, j []byte) {
		y, err := yaml.Marshal(c)
		if err != nil {
			t.Fatal(err)
		}
		j, err = json.Marshal(c)
		if err != nil {
			t.Fatal(err)
		}
		return y, j
	}
	for _, p := range paths {
		c := loadRef(t, p)
		if c.Load.ConnectionsAhead != 0 {
			t.Errorf("%s: connections_ahead %d", p, c.Load.ConnectionsAhead)
		}
		if y, j := marshal(c); bytes.Contains(y, []byte("connections_ahead")) || bytes.Contains(j, []byte("connections_ahead")) {
			t.Errorf("%s: marshalled with a connections_ahead key", p)
		}
	}
	c := loadRef(t, releaseRef)
	y0, j0 := marshal(c)
	c.Load.ConnectionsAhead = PinnedReleaseConnectionsAhead
	y4, j4 := marshal(c)
	if want := bytes.Replace(y0, []byte("    connections: 32\n"), []byte("    connections: 32\n    connections_ahead: 4\n"), 1); !bytes.Equal(y4, want) || bytes.Equal(y4, y0) {
		t.Errorf("YAML with connections_ahead 4 differs from the YAML without it by more than the one line")
	}
	if want := bytes.Replace(j0, []byte(`"connections":32}`), []byte(`"connections":32,"connections_ahead":4}`), 1); !bytes.Equal(j4, want) || bytes.Equal(j4, j0) {
		t.Errorf("JSON with connections_ahead 4 differs from the JSON without it by more than the one key")
	}
}
