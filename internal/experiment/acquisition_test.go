package experiment

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"research-orchestrator/internal/model"
)

func TestAcquisitionBatchesPaginationAndCheckpoint(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		q := r.URL.Query()
		if r.URL.Path != "/observations" || q.Get("fixed") != "yes" || q.Get("year") != "2026" {
			t.Error("configured endpoint or common parameter changed")
		}
		switch q.Get("offset") {
		case "0":
			fmt.Fprint(w, `{"results":[{"x":1},{"x":2}]}`)
		case "2":
			fmt.Fprint(w, `{"results":[{"x":3}]}`)
		default:
			t.Error("unexpected offset")
			w.WriteHeader(400)
		}
	}))
	defer server.Close()
	config := model.AcquisitionConfig{
		Parameters: map[string][]string{"year": {"2026"}, "region": {"north", "south"}},
		MaxBatches: 2, MaxRetries: 1,
		Pagination: &model.PaginationConfig{Mode: "offset", Parameter: "offset", Step: 2, PageSize: 2, MaxPages: 3, RowsPath: "results"},
	}
	tools := model.Tools{Sources: map[string]model.Source{"sample": {URL: "https://acq-offset.example.com/observations?fixed=yes", Format: "json", Acquisition: &config}}}
	call := model.ToolCall{Source: "sample", Parameters: []model.QueryParameter{{Key: "year", Values: []string{"2026"}}}, Batches: [][]model.QueryParameter{
		{{Key: "region", Values: []string{"north"}}},
		{{Key: "region", Values: []string{"south"}}},
	}}
	var saved []model.Artifact
	interrupted := errors.New("checkpoint interrupted test")
	callback := func(pair []model.Artifact) error {
		if len(pair) != 2 {
			t.Fatal("expected incremental page and record")
		}
		if len(saved) == 2 {
			return interrupted
		}
		for i := range pair {
			pair[i].Attempt = 1
		}
		saved = append(saved, pair...)
		return nil
	}
	_, err := executeCheckpoint(context.Background(), tools, call, nil, "", fixtureClient(t, server), nil, callback)
	if !errors.Is(err, interrupted) || calls.Load() != 2 || len(saved) != 2 {
		t.Fatalf("interruption error=%v calls=%d artifacts=%d", err, calls.Load(), len(saved))
	}
	artifacts, err := executeCheckpoint(context.Background(), tools, call, nil, "", fixtureClient(t, server), saved, nil)
	if err != nil {
		t.Fatal(err)
	}
	if calls.Load() != 5 {
		t.Fatalf("checkpoint page was fetched again: %d calls", calls.Load())
	}
	dataset := artifactByName(t, artifacts, "dataset")
	if dataset.Content != `[{"x":1},{"x":2},{"x":3},{"x":1},{"x":2},{"x":3}]` {
		t.Fatalf("merged dataset: %s", dataset.Content)
	}
	saved[0].Content = `{"results":[]}`
	if _, err := executeCheckpoint(context.Background(), tools, call, nil, "", fixtureClient(t, server), saved, nil); err == nil {
		t.Fatal("accepted inconsistent saved page")
	}
}

func TestAcquisitionCursorRetryAndAuthentication(t *testing.T) {
	var calls atomic.Int32
	var firstRetry atomic.Int64
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Api-Key") != "real-test-secret-xyz" {
			t.Error("missing fixed authentication header")
		}
		switch calls.Add(1) {
		case 1:
			firstRetry.Store(time.Now().UnixNano())
			w.Header().Set("Retry-After", "1")
			w.WriteHeader(429)
		case 2:
			if time.Since(time.Unix(0, firstRetry.Load())) < 900*time.Millisecond {
				t.Error("Retry-After ignored")
			}
			fmt.Fprint(w, `{"data":[{"x":1}],"next":"opaque/+cursor"}`)
		case 3:
			if r.URL.Query().Get("cursor") != "opaque/+cursor" || r.URL.Path != "/data" {
				t.Error("invalid cursor request")
			}
			fmt.Fprint(w, `{"data":[{"x":2}],"next":null}`)
		default:
			t.Error("unexpected request")
			w.WriteHeader(400)
		}
	}))
	defer server.Close()
	config := model.AcquisitionConfig{MaxRetries: 1, Auth: "api_key", AuthHeader: "X-Api-Key",
		Pagination: &model.PaginationConfig{Mode: "cursor", Parameter: "cursor", CursorPath: "next", RowsPath: "data", MaxPages: 2}}
	tools := model.Tools{Sources: map[string]model.Source{"sample": {URL: "https://acq-cursor.example.com/data", Format: "json", CredentialEnv: "ACQ_TEST_KEY", Acquisition: &config}}}
	artifacts, err := execute(context.Background(), tools, model.ToolCall{Source: "sample"}, nil, "real-test-secret-xyz", fixtureClient(t, server))
	if err != nil {
		t.Fatal(err)
	}
	if dataset := artifactByName(t, artifacts, "dataset"); dataset.Content != `[{"x":1},{"x":2}]` {
		t.Fatalf("incorrect merged dataset: %s", dataset.Content)
	}
	record := artifactByName(t, artifacts, "acquisition-record-1-2")
	if strings.Contains(record.Content, "opaque") || strings.Contains(record.Content, "real-test-secret") {
		t.Fatal("cursor or credential leaked into request provenance")
	}
}

func TestAcquisitionQueryBoundaries(t *testing.T) {
	config := model.AcquisitionConfig{Parameters: map[string][]string{"symbol": {"A", "B"}}, MaxBatches: 2}
	source := model.Source{URL: "https://acq-validation.example.com/data?fixed=1", Format: "json", Acquisition: &config}
	for _, call := range []model.ToolCall{
		{Parameters: []model.QueryParameter{{Key: "fixed", Values: []string{"2"}}}},
		{Parameters: []model.QueryParameter{{Key: "token", Values: []string{"secret"}}}},
		{Parameters: []model.QueryParameter{{Key: "symbol", Values: []string{"C"}}}},
		{Parameters: []model.QueryParameter{{Key: "symbol", Values: []string{"A"}}, {Key: "symbol", Values: []string{"B"}}}},
		{Parameters: []model.QueryParameter{{Key: "symbol", Values: []string{"A"}}}, Batches: [][]model.QueryParameter{{{Key: "symbol", Values: []string{"B"}}}}},
		{Batches: [][]model.QueryParameter{nil, nil, nil}},
	} {
		if err := source.ValidateAcquisitionCall(call); err == nil {
			t.Fatalf("accepted invalid query fields: %+v", call)
		}
	}
}

func TestAcquisitionBoundsAndBasicReflection(t *testing.T) {
	for _, tc := range []struct {
		name   string
		body   string
		conf   model.AcquisitionConfig
		secret string
		cred   bool
	}{
		{"response limit", `{"data":"too large"}`, model.AcquisitionConfig{MaxResponseBytes: 8}, "", false},
		{"total limit", `[{"x":12}]`, model.AcquisitionConfig{Parameters: map[string][]string{"batch": {"a", "b"}}, MaxResponseBytes: 12, MaxTotalBytes: 15, MaxBatches: 2}, "", false},
		{"page limit", `[{"x":12}]`, model.AcquisitionConfig{Pagination: &model.PaginationConfig{Mode: "page", Parameter: "p", MaxPages: 1}}, "", false},
		{"password reflection", `{"data":"classified-secret"}`, model.AcquisitionConfig{Auth: "basic"}, "username:classified-secret", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if tc.cred {
					u, p, ok := r.BasicAuth()
					if !ok || u != "username" || p != "classified-secret" {
						t.Error("incorrect basic auth")
					}
				}
				fmt.Fprint(w, tc.body)
			}))
			defer server.Close()
			source := model.Source{URL: "https://acq-bounds.example.com/data", Format: "json", Acquisition: &tc.conf}
			if tc.cred {
				source.CredentialEnv = "ACQ_TEST_BASIC"
			}
			call := model.ToolCall{Source: "sample"}
			if tc.name == "total limit" {
				call.Batches = [][]model.QueryParameter{{{Key: "batch", Values: []string{"a"}}}, {{Key: "batch", Values: []string{"b"}}}}
			}
			artifacts, err := execute(context.Background(), model.Tools{Sources: map[string]model.Source{"sample": source}}, call, nil, tc.secret, fixtureClient(t, server))
			if err == nil || len(artifacts) != 0 || strings.Contains(err.Error(), "classified-secret") {
				t.Fatalf("unsafe result artifacts=%d error=%v", len(artifacts), err)
			}
		})
	}
}

func TestAcquisitionRateLimitSharedAcrossWorkers(t *testing.T) {
	var mu sync.Mutex
	var times []time.Time
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		times = append(times, time.Now())
		mu.Unlock()
		fmt.Fprint(w, `[{"x":1}]`)
	}))
	defer server.Close()
	config := model.AcquisitionConfig{MinIntervalMillis: 120}
	source := model.Source{URL: "https://acq-rate.example.com/a", Format: "json", Acquisition: &config}
	source2 := source
	source2.URL = "https://acq-rate.example.com/b"
	client := fixtureClient(t, server)
	tools := model.Tools{Sources: map[string]model.Source{"a": source, "b": source2}}
	var wg sync.WaitGroup
	for _, id := range []string{"a", "b"} {
		wg.Add(1)
		go func(id string) {
			defer wg.Done()
			if _, err := execute(context.Background(), tools, model.ToolCall{Source: id}, nil, "", client); err != nil {
				t.Error(err)
			}
		}(id)
	}
	wg.Wait()
	if len(times) != 2 || times[1].Sub(times[0]) < 90*time.Millisecond {
		t.Fatalf("origin interval not enforced across workers: %v", times)
	}
}

func TestAcquisitionCSVPageMerge(t *testing.T) {
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Query().Get("page") {
		case "1":
			fmt.Fprint(w, "x,y\n1,2\n3,4\n")
		case "2":
			fmt.Fprint(w, "x,y\n5,6\n")
		default:
			w.WriteHeader(400)
		}
	}))
	defer server.Close()
	config := model.AcquisitionConfig{Pagination: &model.PaginationConfig{Mode: "page", Parameter: "page", Start: 1, MaxPages: 2, PageSize: 2}}
	tools := model.Tools{Sources: map[string]model.Source{"sample": {URL: "https://acq-csv.example.com/data", Format: "csv", Acquisition: &config}}}
	artifacts, err := execute(context.Background(), tools, model.ToolCall{Source: "sample"}, nil, "", fixtureClient(t, server))
	if err != nil {
		t.Fatal(err)
	}
	if content := artifactByName(t, artifacts, "dataset").Content; content != "x,y\n1,2\n3,4\n5,6\n" {
		t.Fatalf("CSV merge did not preserve the header and rows: %q", content)
	}
}
