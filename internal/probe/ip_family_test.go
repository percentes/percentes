package probe

import (
	"crypto/x509"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
)

// The probe and the ceiling check build their transports for the
// target's ip_family; a check of a family the server does not listen on
// reaches no connection.
func TestProbeAndCheckDialTheTargetFamily(t *testing.T) {
	noSpacing(t)
	var families []int
	old := newTransport
	t.Cleanup(func() { newTransport = old })
	newTransport = func(p int, roots *x509.CertPool, family int) *http.Transport {
		families = append(families, family)
		return old(p, roots, family)
	}
	srv := httptest.NewServer(sseHandler(answerFrame, stopFrame, doneFrame))
	defer srv.Close()
	pilot, tg := reference(t, srv.URL+"/openai/v1/chat/completions")
	tg.IPFamily = 4
	probe(t, Input{Pilot: pilot, Target: tg, CaseText: caseText})
	cfg := releaseConfig(t, srv.URL+"/v1/chat/completions")
	cfg.Target.IPFamily = 6
	rec := releaseProbe(t, ReleaseInput{Config: cfg, Texts: texts(0), ByteCap: byteCap})
	if !slices.Equal(families, []int{4, 6}) {
		t.Fatalf("transport families %v, want [4 6]", families)
	}
	if rec.Outcome() != CheckStopped || rec.Sent() != 0 || !strings.Contains(rec.Unreached, "no suitable address") {
		t.Fatalf("family 6 against 127.0.0.1: outcome %s, %d sent, unreached %q", rec.Outcome(), rec.Sent(), rec.Unreached)
	}
}
