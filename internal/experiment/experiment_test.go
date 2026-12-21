package experiment

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"net/url"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"

	"research-orchestrator/internal/model"
)

func artifactByName(t *testing.T, artifacts []model.Artifact, name string) model.Artifact {
	t.Helper()
	for _, artifact := range artifacts {
		if artifact.Name == name {
			return artifact
		}
	}
	t.Fatalf("artifact %q not found", name)
	return model.Artifact{}
}

func TestNumericalReplay(t *testing.T) {
	call := model.ToolCall{Program: `{"rows":5,"map":{"x":"i*2","y":"i*4+1"},"aggregate":{"mean":{"op":"mean","expr":"x"},"variance":{"op":"variance","expr":"x"},"correlation":{"op":"correlation","expr":"x","expr2":"y"},"median":{"op":"median","expr":"x"},"count":{"op":"count"}}}`}
	tools := model.Tools{Compute: true}
	first, err := Execute(context.Background(), tools, call, nil)
	if err != nil {
		t.Fatal(err)
	}
	second, err := Execute(context.Background(), tools, call, nil)
	if err != nil || !reflect.DeepEqual(first, second) {
		t.Fatalf("numerical replay differs: %v", err)
	}
	var statistics map[string]float64
	if err := json.Unmarshal([]byte(artifactByName(t, first, "statistics").Content), &statistics); err != nil {
		t.Fatal(err)
	}
	for name, expected := range map[string]float64{"mean": 4, "variance": 10, "correlation": 1, "median": 4, "count": 5} {
		if math.Abs(statistics[name]-expected) > 1e-12 {
			t.Errorf("%s=%g, want %g", name, statistics[name], expected)
		}
	}
	var provenance manifest
	if err := json.Unmarshal([]byte(artifactByName(t, first, "manifest").Content), &provenance); err != nil {
		t.Fatal(err)
	}
	if provenance.Program != call.Program || len(provenance.Outputs) != 2 || provenance.Outputs[0] != digest(first[0]) || provenance.Outputs[1] != digest(first[1]) {
		t.Fatalf("incorrect reproducibility manifest: %+v", provenance)
	}
}

func TestNumericalInputAndFiltering(t *testing.T) {
	input := model.Artifact{Name: "measurements", Format: "csv", Content: "year,actual value,prediction\n2024,10,9\n2025,15,12\n2026,20,19\n", Attempt: 2}
	call := model.ToolCall{Input: "data/measurements", Program: `{"filter":"year >= 2025","map":{"squared_error":"pow(col(\"actual value\")-prediction,2)"},"aggregate":{"mse":{"op":"mean","expr":"squared_error"},"rows":{"op":"count"}}}`}
	results, err := Execute(context.Background(), model.Tools{Compute: true}, call, &input)
	if err != nil {
		t.Fatal(err)
	}
	if got := artifactByName(t, results, "statistics").Content; got != `{"mse":5,"rows":2}` {
		t.Fatalf("unexpected calculation: %s", got)
	}
	var provenance manifest
	_ = json.Unmarshal([]byte(artifactByName(t, results, "manifest").Content), &provenance)
	if provenance.InputData == nil || *provenance.InputData != digest(input) {
		t.Fatalf("input provenance missing: %+v", provenance)
	}
}

func TestRejectUnsafeNumericalPrograms(t *testing.T) {
	for _, program := range []string{
		`{"rows":10001,"map":{"x":"i"}}`,
		`{"rows":2,"map":{"x":"os.Getenv(\"SECRET\")"}}`,
		`{"rows":2,"map":{"x":"exec(\"cmd\")"}}`,
		`{"rows":2,"map":{"x":"func() float64 { return 1 }()"}}`,
		`{"rows":2,"map":{"x":"1/0"}}`,
		`{"rows":2,"map":{"x":"sqrt(-1)"}}`,
		`{"rows":2,"map":{"x":"unknown_column"}}`,
		`{"rows":1,"aggregate":{"v":{"op":"variance","expr":"i"}}}`,
		`{"rows":2,"aggregate":{"c":{"op":"correlation","expr":"1","expr2":"i"}}}`,
		`{"rows":2,"filter":"0","map":{"x":"i"}}`,
		`{"rows":2,"map":{"x":"i"},"shell":"echo bad"}`,
	} {
		if _, err := Execute(context.Background(), model.Tools{Compute: true}, model.ToolCall{Program: program}, nil); err == nil {
			t.Fatalf("unsafe or invalid program accepted: %s", program)
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := Execute(ctx, model.Tools{Compute: true}, model.ToolCall{Program: `{"rows":2,"map":{"x":"i"}}`}, nil); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled computation: %v", err)
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

// Test-only routing of the preconfigured public HTTPS URL to a TLS fixture.
// Production execution always uses the DNS-validating transport.
func fixtureClient(t *testing.T, server *httptest.Server) *http.Client {
	t.Helper()
	target, err := url.Parse(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	transport := server.Client().Transport
	return &http.Client{CheckRedirect: secureClient().CheckRedirect, Transport: roundTripFunc(func(request *http.Request) (*http.Response, error) {
		clone := request.Clone(request.Context())
		clone.URL.Host, clone.URL.Scheme = target.Host, target.Scheme
		return transport.RoundTrip(clone)
	})}
}

func TestTLSAcquisitionCredentialAndCompute(t *testing.T) {
	const secret = "test-bearer-credential-123456"
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/data" || r.Header.Get("Authorization") != "Bearer "+secret {
			t.Error("incorrect configured HTTP request")
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, `{"rows":[{"x":2},{"x":4},{"x":6}]}`)
	}))
	defer server.Close()
	tools := model.Tools{Compute: true, Sources: map[string]model.Source{"remote": {URL: "https://example.com/data", Format: "json", CredentialEnv: "ORCHESTRATOR_TEST_SECRET"}}}
	call := model.ToolCall{Source: "remote", Program: `{"path":"rows","aggregate":{"mean":{"op":"mean","expr":"x"}}}`}
	t.Setenv("ORCHESTRATOR_TEST_SECRET", "different-environment-value")
	results, err := execute(context.Background(), tools, call, nil, secret, fixtureClient(t, server))
	if err != nil {
		t.Fatal(err)
	}
	if artifactByName(t, results, "statistics").Content != `{"mean":4}` || !strings.Contains(artifactByName(t, results, "dataset").Content, `"x":6`) {
		t.Fatal("actual acquired data did not drive calculation")
	}
	for _, artifact := range results {
		if strings.Contains(artifact.Content, secret) || strings.Contains(artifact.Content, "ORCHESTRATOR_TEST_SECRET") {
			t.Fatal("credential leaked into a tool artifact")
		}
	}
	var provenance manifest
	_ = json.Unmarshal([]byte(artifactByName(t, results, "manifest").Content), &provenance)
	if provenance.SourceURL != tools.Sources["remote"].URL || provenance.FetchedAt == nil || provenance.InputData == nil || *provenance.InputData != digest(results[0]) {
		t.Fatalf("acquisition provenance missing: %+v", provenance)
	}
	t.Setenv("ORCHESTRATOR_TEST_SECRET", secret)
	if _, err := execute(context.Background(), tools, call, nil, "", fixtureClient(t, server)); err != nil {
		t.Fatalf("configured environment credential fallback: %v", err)
	}
}

func TestMissingCredentialAndRejectedResponse(t *testing.T) {
	t.Setenv("ORCHESTRATOR_TEST_MISSING_SECRET", "")
	tools := model.Tools{Sources: map[string]model.Source{"remote": {URL: "https://example.com/data", Format: "json", CredentialEnv: "ORCHESTRATOR_TEST_MISSING_SECRET"}}}
	call := model.ToolCall{Source: "remote"}
	var required *CredentialRequiredError
	if _, err := Execute(context.Background(), tools, call, nil); !errors.As(err, &required) || required.Source != "remote" {
		t.Fatalf("missing credential not classified: %v", err)
	}
	const secret = "reflected-token"
	for _, test := range []struct {
		name   string
		status int
		body   string
	}{
		{"reflection", 200, `{"data":"reflected-token"}`},
		{"escaped reflection", 200, `{"data":"\u0072eflected-token"}`},
		{"redirect", 302, `{}`},
		{"oversized", 200, strings.Repeat("a", MaxDataBytes+1)},
		{"invalid dataset", 200, `not JSON`},
		{"denied credential", 401, `{"error":"reflected-token"}`},
	} {
		t.Run(test.name, func(t *testing.T) {
			var calls atomic.Int32
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				w.Header().Set("Location", "https://example.com/redirect")
				w.WriteHeader(test.status)
				fmt.Fprint(w, test.body)
			}))
			defer server.Close()
			artifacts, err := execute(context.Background(), tools, call, nil, secret, fixtureClient(t, server))
			if err == nil || len(artifacts) != 0 || strings.Contains(err.Error(), secret) || calls.Load() != 1 {
				t.Fatalf("unsafe source outcome: artifacts=%d, err=%v, requests=%d", len(artifacts), err, calls.Load())
			}
		})
	}
}

func TestSourceCapabilityAndAddressValidation(t *testing.T) {
	for _, address := range []string{"127.0.0.1", "10.1.1.1", "100.64.1.1", "169.254.169.254", "192.168.1.1", "::1", "::ffff:127.0.0.1", "fe80::1", "fc00::1", "64:ff9b::a00:1", "2002:7f00:1::"} {
		if publicAddresses([]netip.Addr{netip.MustParseAddr("8.8.8.8"), netip.MustParseAddr(address)}) {
			t.Errorf("nonpublic DNS address accepted: %s", address)
		}
	}
	if !publicAddresses([]netip.Addr{netip.MustParseAddr("8.8.8.8"), netip.MustParseAddr("2606:4700:4700::1111")}) {
		t.Error("public addresses rejected")
	}
	if connection, err := publicDialContext(context.Background(), "tcp", "127.0.0.1:443"); err == nil {
		connection.Close()
		t.Error("private literal dial accepted")
	}
	for _, sourceURL := range []string{"http://example.com/data", "https://127.0.0.1/data", "https://[::1]/data", "https://user:pass@example.com/data", "https://example.com/data?token=secret", "https://example.com#fragment"} {
		if err := (model.Source{URL: sourceURL, Format: "json"}).Validate(); err == nil {
			t.Errorf("unsafe source URL accepted: %s", sourceURL)
		}
	}
	if _, err := Execute(context.Background(), model.Tools{}, model.ToolCall{Source: "https://example.com/data"}, nil); err == nil {
		t.Error("unconfigured source permitted")
	}
	if _, err := Execute(context.Background(), model.Tools{}, model.ToolCall{Program: `{"rows":2,"map":{"x":"i"}}`}, nil); err == nil {
		t.Error("disabled computation permitted")
	}
}
