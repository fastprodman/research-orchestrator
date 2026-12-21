package model

import (
	"errors"
	"fmt"
	"net/netip"
	"net/url"
	"regexp"
	"sort"
	"strconv"
	"strings"
)

// Tools exposes only project-level capabilities configured by the operator.
type Tools struct {
	Sources map[string]Source `json:"sources,omitempty"`
	Compute bool              `json:"compute,omitempty"`
}

type Source struct {
	URL               string `json:"url"`
	Format            string `json:"format"`
	CredentialEnv     string `json:"credential_env,omitempty"`
	RequirePermission bool   `json:"require_permission,omitempty"`
}

// ToolCall selects a configured source or an identified dependency artifact,
// optionally followed by an isolated numerical program.
type ToolCall struct {
	Source  string `json:"source"`
	Input   string `json:"input"`
	Program string `json:"program"`
}

const MaxProgramBytes = 32 * 1024

var credentialEnvName = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]{0,127}$`)

func (t Tools) Validate() error {
	names := make([]string, 0, len(t.Sources))
	for name := range t.Sources {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		if !ValidID(name) {
			return fmt.Errorf("invalid tool source name %q", name)
		}
		if err := t.Sources[name].Validate(); err != nil {
			return fmt.Errorf("source %q: %w", name, err)
		}
	}
	return nil
}

func (s Source) Validate() error {
	if s.Format != "json" && s.Format != "csv" {
		return errors.New("format must be json or csv")
	}
	if s.CredentialEnv != "" && !credentialEnvName.MatchString(s.CredentialEnv) {
		return errors.New("invalid credential environment variable name")
	}
	if len(s.URL) > 4096 {
		return errors.New("source URL is too long")
	}
	u, err := url.Parse(s.URL)
	if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || u.Fragment != "" || u.Opaque != "" {
		return errors.New("source must be an absolute HTTPS URL without user information or fragments")
	}
	if addr, err := netip.ParseAddr(u.Hostname()); err == nil && !PublicSourceIP(addr) {
		return errors.New("source address is not public")
	}
	if port := u.Port(); port != "" {
		n, err := strconv.Atoi(port)
		if err != nil || n <= 0 || n > 65535 {
			return errors.New("invalid source port")
		}
	}
	query, err := url.ParseQuery(u.RawQuery)
	if err != nil {
		return errors.New("invalid source query")
	}
	for key := range query {
		switch strings.ToLower(key) {
		case "key", "api_key", "apikey", "access_token", "token", "authorization", "password", "secret", "signature":
			return errors.New("source credentials must be supplied through the configured environment variable")
		}
	}
	return nil
}

func (t Tools) ValidateCall(call ToolCall) error {
	if call.Source == "" && call.Program == "" {
		return errors.New("tool call requires a source or numerical program")
	}
	if call.Source != "" {
		if !ValidID(call.Source) {
			return errors.New("invalid tool source selector")
		}
		source, ok := t.Sources[call.Source]
		if !ok {
			return errors.New("tool source is not configured")
		}
		if err := source.Validate(); err != nil {
			return err
		}
		if call.Input != "" {
			return errors.New("tool call cannot combine an external source and dependency input")
		}
	}
	if call.Program != "" {
		if !t.Compute {
			return errors.New("numerical computation is not enabled")
		}
		if strings.TrimSpace(call.Program) == "" || len(call.Program) > MaxProgramBytes {
			return errors.New("invalid numerical program length")
		}
	} else if call.Input != "" {
		return errors.New("dependency input requires a numerical program")
	}
	if len(call.Input) > 256 {
		return errors.New("dependency artifact selector is too long")
	}
	return nil
}

var nonpublicSourceRanges = []netip.Prefix{
	netip.MustParsePrefix("0.0.0.0/8"), netip.MustParsePrefix("100.64.0.0/10"),
	netip.MustParsePrefix("192.0.0.0/24"), netip.MustParsePrefix("192.0.2.0/24"),
	netip.MustParsePrefix("192.88.99.0/24"), netip.MustParsePrefix("198.18.0.0/15"),
	netip.MustParsePrefix("198.51.100.0/24"), netip.MustParsePrefix("203.0.113.0/24"),
	netip.MustParsePrefix("240.0.0.0/4"), netip.MustParsePrefix("2001::/23"),
	netip.MustParsePrefix("2001:db8::/32"), netip.MustParsePrefix("2002::/16"),
}

// PublicSourceIP is used both when validating literal addresses and at actual
// connection time, after DNS resolution, to prevent access to local networks.
func PublicSourceIP(addr netip.Addr) bool {
	addr = addr.Unmap()
	if !addr.IsValid() || addr.Zone() != "" || !addr.IsGlobalUnicast() || addr.IsPrivate() {
		return false
	}
	if addr.Is6() && !netip.MustParsePrefix("2000::/3").Contains(addr) {
		return false
	}
	for _, prefix := range nonpublicSourceRanges {
		if prefix.Contains(addr) {
			return false
		}
	}
	return true
}
