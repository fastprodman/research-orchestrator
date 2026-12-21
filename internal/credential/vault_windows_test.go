package credential

import (
	"os"
	"research-orchestrator/internal/model"
	"strings"
	"testing"
)

func TestDPAPIProvision(t *testing.T) {
	v := Vault{Root: t.TempDir()}
	src := model.Source{URL: "https://example.org/data", CredentialEnv: "SAMPLE_AUTH", Format: "json"}
	const token = "test-only-secret"
	if err := v.Save("one", "api", src, token); err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(v.path("one", "api", src))
	if err != nil || strings.Contains(string(b), token) {
		t.Fatalf("invalid DPAPI envelope: %v", err)
	}
	got, err := v.Read("one", "api", src)
	if err != nil || got != token {
		t.Fatalf("failed to retrieve credential: %v", err)
	}
	if got, err := v.Read("two", "api", src); got != "" || err != nil {
		t.Fatal("cross-project credential exposure")
	}
	src.URL = "https://example.org/other"
	if got, err := v.Read("one", "api", src); got != "" || err != nil {
		t.Fatal("credential was reused for a different endpoint")
	}
}
