// Package experiment executes explicitly enabled, bounded research tools.
package experiment

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/base64"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"strings"
	"time"
	"unicode/utf8"

	"research-orchestrator/internal/model"
)

const MaxDataBytes = 2 * 1024 * 1024

const Instructions = `Tool calls select a configured source name (fixed HTTPS GET) or a dependency artifact as input. A numerical program is a JSON string containing an object such as {"rows":100,"map":{"x":"i*0.1","y":"sin(i*0.1)"},"aggregate":{"mean_y":{"op":"mean","expr":"y"},"variance_y":{"op":"variance","expr":"y"}}}. Set rows only for synthetic data (i is the zero-based row index); omit rows for source/input datasets. CSV uses the header row as column names. JSON accepts an array of flat objects, a single object, or an optional dot-separated path selecting nested rows. Columns must be numeric when referenced; use col("header name") for headers that are not identifiers. An optional filter expression selects rows where the result is nonzero. Map expressions evaluate against the original row, preserving original numeric columns. Aggregates evaluate after mapping. Arithmetic supports +, -, *, /, %, comparisons and logical operators; functions abs, sqrt, pow, exp, log, log10, sin, cos, tan, floor, ceil, round, min, max and col. Aggregates: count (optional expr), sum, mean, variance (sample), population_variance, stddev (sample), min, max, median, covariance and correlation (expr and expr2). Programs have bounded input, output, expression complexity and row counts. Results include computed rows, statistics and a reproducibility manifest with SHA-256 digests. Source acquisition records actual data; do not fabricate measurements. Never include secret values in URLs, programs, findings or requests.`

type CredentialRequiredError struct{ Source string }

var errCredentialRejected = errors.New("configured source rejected its credential")

func (e *CredentialRequiredError) Error() string {
	return fmt.Sprintf("credential required for configured source %q", e.Source)
}

// Execute is called by the trusted scheduler after any required operator
// permission is granted. The model cannot supply URLs, credentials or headers.
func Execute(ctx context.Context, tools model.Tools, call model.ToolCall, input *model.Artifact) ([]model.Artifact, error) {
	return ExecuteWithCredential(ctx, tools, call, input, "")
}

// ExecuteWithCredential accepts an externally resolved credential only for a
// source explicitly configured to use one. The secret never becomes an artifact.
func ExecuteWithCredential(ctx context.Context, tools model.Tools, call model.ToolCall, input *model.Artifact, secret string) ([]model.Artifact, error) {
	client := secureClient()
	defer client.CloseIdleConnections()
	return execute(ctx, tools, call, input, secret, client)
}

type artifactDigest struct {
	Name    string `json:"name"`
	Format  string `json:"format"`
	SHA256  string `json:"sha256"`
	Attempt int    `json:"attempt,omitempty"`
}

func digest(artifact model.Artifact) artifactDigest {
	return artifactDigest{artifact.Name, artifact.Format, fmt.Sprintf("%x", sha256.Sum256([]byte(artifact.Content))), artifact.Attempt}
}

type manifest struct {
	Version   int              `json:"version"`
	Source    string           `json:"source,omitempty"`
	SourceURL string           `json:"source_url,omitempty"`
	FetchedAt *time.Time       `json:"fetched_at,omitempty"`
	Input     string           `json:"input,omitempty"`
	InputData *artifactDigest  `json:"input_data,omitempty"`
	Program   string           `json:"program,omitempty"`
	Outputs   []artifactDigest `json:"outputs"`
}

func execute(ctx context.Context, tools model.Tools, call model.ToolCall, input *model.Artifact, secret string, client *http.Client) ([]model.Artifact, error) {
	if err := tools.ValidateCall(call); err != nil {
		return nil, err
	}
	if (input == nil) != (call.Input == "") {
		return nil, errors.New("resolved input artifact disagrees with the tool call")
	}
	ctx, cancel := context.WithTimeout(ctx, 45*time.Second)
	defer cancel()
	var artifacts []model.Artifact
	record := manifest{Version: 1, Source: call.Source, Input: call.Input, Program: call.Program}
	if call.Source != "" {
		source := tools.Sources[call.Source]
		if secret != "" && source.CredentialEnv == "" {
			return nil, errors.New("source is not configured for credentials")
		}
		if source.CredentialEnv != "" {
			if secret == "" {
				secret = os.Getenv(source.CredentialEnv)
			}
			if secret == "" {
				return nil, &CredentialRequiredError{Source: call.Source}
			}
			if strings.ContainsAny(secret, "\r\n") || strings.TrimSpace(secret) != secret || len(secret) > 8192 {
				return nil, errors.New("configured credential is invalid")
			}
			if containsSecret(source.URL, secret) || containsSecret(call.Program, secret) {
				return nil, errors.New("credential appears outside the authorized request header")
			}
		}
		artifact, err := acquire(ctx, client, source, secret)
		if err != nil {
			if errors.Is(err, errCredentialRejected) {
				return nil, &CredentialRequiredError{Source: call.Source}
			}
			return nil, err
		}
		artifacts = append(artifacts, artifact)
		input = &artifact
		fetched := time.Now().UTC()
		record.SourceURL, record.FetchedAt = source.URL, &fetched
	} else if secret != "" {
		return nil, errors.New("credentials are only available to configured sources")
	}
	if input != nil {
		if err := validateData(*input); err != nil {
			return nil, err
		}
		inputDigest := digest(*input)
		record.InputData = &inputDigest
	}
	if call.Program != "" {
		computed, err := compute(ctx, call.Program, input)
		if err != nil {
			if secret != "" && containsSecret(err.Error(), secret) {
				return nil, errors.New("numerical program failed for acquired dataset")
			}
			return nil, err
		}
		artifacts = append(artifacts, computed...)
	}
	for _, artifact := range artifacts {
		if secret != "" && containsSecret(artifact.Content, secret) {
			return nil, errors.New("source credential appears in tool output")
		}
		record.Outputs = append(record.Outputs, digest(artifact))
	}
	manifestData, err := json.MarshalIndent(record, "", "  ")
	if err != nil {
		return nil, err
	}
	if secret != "" && containsSecret(string(manifestData), secret) {
		return nil, errors.New("source credential appears in tool provenance")
	}
	artifacts = append(artifacts, model.Artifact{Name: "manifest", Format: "json", Content: string(manifestData)})
	return artifacts, nil
}

func validateData(artifact model.Artifact) error {
	if artifact.Format != "csv" && artifact.Format != "json" {
		return errors.New("numerical input must be JSON or CSV")
	}
	if len(artifact.Content) > MaxDataBytes || !utf8.ValidString(artifact.Content) {
		return errors.New("dataset is too large or contains invalid UTF-8")
	}
	return artifact.Validate()
}

func containsSecret(text, secret string) bool {
	if secret == "" {
		return false
	}
	encoded, _ := json.Marshal(secret)
	for _, representation := range []string{secret, url.QueryEscape(secret), url.PathEscape(secret), string(encoded[1 : len(encoded)-1]),
		base64.StdEncoding.EncodeToString([]byte(secret)), base64.RawStdEncoding.EncodeToString([]byte(secret)),
		base64.URLEncoding.EncodeToString([]byte(secret)), base64.RawURLEncoding.EncodeToString([]byte(secret))} {
		if strings.Contains(text, representation) {
			return true
		}
	}
	return false
}

func secureClient() *http.Client {
	return &http.Client{Timeout: 30 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		Transport: &http.Transport{
			DialContext: publicDialContext, TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS12},
			TLSHandshakeTimeout: 10 * time.Second, ResponseHeaderTimeout: 15 * time.Second,
			MaxResponseHeaderBytes: 64 * 1024,
		}}
}

func publicDialContext(ctx context.Context, network, address string) (net.Conn, error) {
	host, port, err := net.SplitHostPort(address)
	if err != nil {
		return nil, errors.New("invalid source network address")
	}
	addresses, err := net.DefaultResolver.LookupNetIP(ctx, "ip", host)
	if err != nil || len(addresses) == 0 {
		return nil, errors.New("source DNS lookup failed")
	}
	if !publicAddresses(addresses) {
		return nil, errors.New("source DNS resolves to a nonpublic network")
	}
	// Dial validated literal IP addresses, preventing a second DNS lookup
	// from bypassing the address checks. TLS still validates the original host.
	dialer := net.Dialer{Timeout: 10 * time.Second}
	for _, ip := range addresses {
		connection, err := dialer.DialContext(ctx, network, net.JoinHostPort(ip.String(), port))
		if err == nil {
			return connection, nil
		}
	}
	return nil, errors.New("source connection failed")
}

func publicAddresses(addresses []netip.Addr) bool {
	if len(addresses) == 0 {
		return false
	}
	for _, address := range addresses {
		if !model.PublicSourceIP(address) {
			return false
		}
	}
	return true
}

func acquire(ctx context.Context, client *http.Client, source model.Source, secret string) (model.Artifact, error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, source.URL, nil)
	if err != nil {
		return model.Artifact{}, errors.New("unable to construct configured source request")
	}
	if source.Format == "csv" {
		request.Header.Set("Accept", "text/csv")
	} else {
		request.Header.Set("Accept", "application/json")
	}
	if secret != "" {
		request.Header.Set("Authorization", "Bearer "+secret)
	}
	response, err := client.Do(request)
	if err != nil {
		// Transport errors may contain credential-bearing headers or URLs.
		return model.Artifact{}, errors.New("configured source request failed")
	}
	defer response.Body.Close()
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		if secret != "" && (response.StatusCode == http.StatusUnauthorized || response.StatusCode == http.StatusForbidden) {
			return model.Artifact{}, errCredentialRejected
		}
		return model.Artifact{}, fmt.Errorf("configured source returned HTTP %d", response.StatusCode)
	}
	if response.ContentLength > MaxDataBytes {
		return model.Artifact{}, errors.New("source response exceeds dataset limit")
	}
	data, err := io.ReadAll(io.LimitReader(response.Body, MaxDataBytes+1))
	if err != nil || len(data) > MaxDataBytes {
		return model.Artifact{}, errors.New("source response could not be read within the dataset limit")
	}
	content := string(data)
	if secret != "" && datasetContainsSecret(content, source.Format, secret) {
		return model.Artifact{}, errors.New("source response reflects the configured credential")
	}
	artifact := model.Artifact{Name: "dataset", Format: source.Format, Content: content}
	if err := validateData(artifact); err != nil {
		// Never expose raw data or parse-error excerpts from an external API.
		return model.Artifact{}, errors.New("source returned an invalid dataset")
	}
	return artifact, nil
}

func datasetContainsSecret(content, format, secret string) bool {
	if containsSecret(content, secret) {
		return true
	}
	if format == "csv" {
		reader := csv.NewReader(strings.NewReader(content))
		for {
			fields, err := reader.Read()
			if err != nil {
				return false
			}
			for _, field := range fields {
				if containsSecret(field, secret) {
					return true
				}
			}
		}
	}
	decoder := json.NewDecoder(strings.NewReader(content))
	decoder.UseNumber()
	for {
		token, err := decoder.Token()
		if err != nil {
			return false
		}
		if text, ok := token.(string); ok && containsSecret(text, secret) {
			return true
		}
	}
}
