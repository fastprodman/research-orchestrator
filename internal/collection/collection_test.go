package collection

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"research-orchestrator/internal/model"
	"research-orchestrator/internal/store"
)

func scheduledProject(t *testing.T, root string, source model.Source) (*store.Store, *model.State) {
	t.Helper()
	s, err := store.Open(root)
	if err != nil {
		t.Fatal(err)
	}
	config := model.Config{
		Objective: "Scheduled research",
		Roles:     map[string]model.Role{"planner": {Model: "example"}},
		Planner:   "planner", Reviewer: "planner",
		Tools:  model.Tools{Sources: map[string]model.Source{"catalog": source}},
		Limits: model.Limits{MaxTasks: 5, MaxTurns: 5, MaxConcurrent: 1, MaxUsagePercent: 60, TaskTimeoutSeconds: 30},
	}
	if err := s.Create("research", config); err != nil {
		t.Fatal(err)
	}
	p, err := s.Read("research")
	if err != nil {
		t.Fatal(err)
	}
	return s, p
}

func sourceConfig() model.Source {
	return model.Source{URL: "https://example.com/data?type=sample", Format: "json",
		Acquisition: &model.AcquisitionConfig{ScheduleSeconds: 60}}
}

func outputs(content string) []model.Artifact {
	return []model.Artifact{{Name: "dataset", Format: "json", Content: content}, {Name: "manifest", Format: "json", Content: `{"version":2}`}}
}

func TestCollectionResumesCheckpointedPagesAndPublishesOnlyCompleteSnapshot(t *testing.T) {
	root := t.TempDir()
	config := sourceConfig()
	scheduledProject(t, root, config)
	repo, err := newRepository(root, "research", "catalog", config)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)
	bucket := currentBucket(now, 60)
	page := model.Artifact{Name: "acquisition-page-1-1", Format: "json", Content: "[1]"}
	record := model.Artifact{Name: "acquisition-record-1-1", Format: "json", Content: `{"page":1}`}
	r := runner{now: func() time.Time { return now }, execute: func(ctx context.Context, tools model.Tools, call model.ToolCall, input *model.Artifact, secret string, prior []model.Artifact, save func([]model.Artifact) error) ([]model.Artifact, error) {
		if len(prior) != 0 || call.Source != "catalog" || call.Program != "" || len(call.Parameters) != 0 || len(call.Batches) != 0 || input != nil {
			t.Fatal("collector used unexpected dynamic tool parameters")
		}
		if err := save([]model.Artifact{page, record}); err != nil {
			t.Fatal(err)
		}
		return nil, errors.New("simulated network error after page")
	}}
	if changed, err := r.collect(context.Background(), repo, config, nil); !changed || err == nil {
		t.Fatalf("first collection: changed=%t err=%v", changed, err)
	}
	if _, err := Latest(root, "research", "catalog"); err == nil {
		t.Fatal("partial collection published")
	}
	status, err := Status(root)
	if err != nil || len(status) != 1 || status[0].ActiveBucket == nil || status[0].Status != "retrying" || status[0].Attempts != 1 {
		t.Fatalf("status=%+v err=%v", status, err)
	}
	// A fresh runner loads durable page references, even after the clock
	// advances across intervals. It completes the original bucket once.
	now = now.Add(5 * time.Minute)
	second := runner{now: func() time.Time { return now }, execute: func(ctx context.Context, tools model.Tools, call model.ToolCall, input *model.Artifact, secret string, prior []model.Artifact, save func([]model.Artifact) error) ([]model.Artifact, error) {
		if !reflect.DeepEqual(prior, []model.Artifact{page, record}) {
			t.Fatalf("checkpoint lost: %+v", prior)
		}
		page2 := model.Artifact{Name: "acquisition-page-1-2", Format: "json", Content: "[2]"}
		record2 := model.Artifact{Name: "acquisition-record-1-2", Format: "json", Content: `{"page":2}`}
		if err := save([]model.Artifact{page2, record2}); err != nil {
			t.Fatal(err)
		}
		return append(append(prior, page2, record2), outputs("[1,2]")...), nil
	}}
	if changed, err := second.collect(context.Background(), repo, config, nil); !changed || err != nil {
		t.Fatalf("resume: changed=%t err=%v", changed, err)
	}
	artifact, err := Latest(root, "research", "catalog")
	if err != nil || artifact.Content != "[1,2]" {
		t.Fatalf("latest=%+v err=%v", artifact, err)
	}
	state, err := repo.loadTracker()
	if err != nil || state.LatestBucket == nil || *state.LatestBucket != bucket || state.ActiveBucket != nil || !state.NextAt.After(now) {
		t.Fatalf("wrong promoted tracker: %+v err=%v", state, err)
	}
	if changed, err := second.collect(context.Background(), repo, config, nil); changed || err != nil {
		t.Fatalf("unexpected catch-up request: changed=%t err=%v", changed, err)
	}
	manifest, _, err := repo.readManifest(bucket, state.LatestDigest)
	if err != nil || len(manifest.Artifacts) != 6 || !manifest.CompletedAt.Equal(now) {
		t.Fatalf("snapshot provenance lost: %+v err=%v", manifest, err)
	}
}

func TestCollectionIgnoresMissedBucketsAndPreservesPeriodicOutput(t *testing.T) {
	root := t.TempDir()
	config := sourceConfig()
	scheduledProject(t, root, config)
	repo, err := newRepository(root, "research", "catalog", config)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 12, 22, 12, 0, 10, 0, time.UTC)
	firstBucket := currentBucket(now, 60)
	calls := 0
	r := runner{now: func() time.Time { return now }, execute: func(context.Context, model.Tools, model.ToolCall, *model.Artifact, string, []model.Artifact, func([]model.Artifact) error) ([]model.Artifact, error) {
		calls++
		return outputs("[1]"), nil
	}}
	for i := 0; i < 2; i++ {
		if _, err := r.collect(context.Background(), repo, config, nil); err != nil {
			t.Fatal(err)
		}
	}
	if calls != 1 {
		t.Fatalf("repeated same bucket %d times", calls)
	}
	now = now.Add(10 * time.Minute)
	if _, err := r.collect(context.Background(), repo, config, nil); err != nil {
		t.Fatal(err)
	}
	if calls != 2 {
		t.Fatalf("caught up missed buckets: %d calls", calls)
	}
	runs, err := os.ReadDir(filepath.Join(repo.generation, "runs"))
	if err != nil || len(runs) != 2 {
		t.Fatalf("periodic outputs not preserved: %v err=%v", runs, err)
	}
	if _, _, err := repo.readManifest(firstBucket, ""); err != nil {
		t.Fatal(err)
	}
	blobs, err := os.ReadDir(filepath.Join(repo.base, "blobs"))
	if err != nil || len(blobs) != 2 {
		t.Fatalf("identical periodic artifacts duplicated: %v err=%v", blobs, err)
	}
}

func TestCollectionPromotesCommittedManifestAfterCrash(t *testing.T) {
	root := t.TempDir()
	config := sourceConfig()
	scheduledProject(t, root, config)
	repo, err := newRepository(root, "research", "catalog", config)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)
	bucket := currentBucket(now, 60)
	state, err := repo.loadTracker()
	if err != nil {
		t.Fatal(err)
	}
	state.ActiveBucket, state.Attempts, state.Status, state.NextAt = &bucket, 1, "collecting", now.Add(time.Minute)
	if err := repo.saveTracker(state); err != nil {
		t.Fatal(err)
	}
	refs, err := repo.storeArtifacts(outputs("[42]"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := repo.writeManifest(bucket, now, refs); err != nil {
		t.Fatal(err)
	}
	r := runner{now: func() time.Time { return now }, execute: func(context.Context, model.Tools, model.ToolCall, *model.Artifact, string, []model.Artifact, func([]model.Artifact) error) ([]model.Artifact, error) {
		t.Fatal("committed manifest caused another acquisition")
		return nil, nil
	}}
	if changed, err := r.collect(context.Background(), repo, config, nil); !changed || err != nil {
		t.Fatalf("recover: changed=%t err=%v", changed, err)
	}
	a, err := Latest(root, "research", "catalog")
	if err != nil || a.Content != "[42]" {
		t.Fatalf("recovered latest=%+v err=%v", a, err)
	}
}

func TestLatestRejectsCorruptDataAndStaleConfiguration(t *testing.T) {
	root := t.TempDir()
	config := sourceConfig()
	storage, project := scheduledProject(t, root, config)
	repo, err := newRepository(root, "research", "catalog", config)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)
	r := runner{now: func() time.Time { return now }, execute: func(context.Context, model.Tools, model.ToolCall, *model.Artifact, string, []model.Artifact, func([]model.Artifact) error) ([]model.Artifact, error) {
		return outputs("[1]"), nil
	}}
	if _, err := r.collect(context.Background(), repo, config, nil); err != nil {
		t.Fatal(err)
	}
	status, err := Status(root)
	if err != nil || len(status) != 1 || status[0].DatasetPath == "" {
		t.Fatalf("status=%+v err=%v", status, err)
	}
	if err := os.WriteFile(status[0].DatasetPath, []byte("[9]"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := Latest(root, "research", "catalog"); err == nil {
		t.Fatal("corrupt dataset accepted")
	}
	// Restore the blob and change the configured source. The old series is
	// retained but not eligible input under a different URL.
	if err := os.WriteFile(status[0].DatasetPath, []byte("[1]"), 0600); err != nil {
		t.Fatal(err)
	}
	config.URL = "https://example.com/other"
	project.Config.Tools.Sources["catalog"] = config
	if err := storage.Save(project); err != nil {
		t.Fatal(err)
	}
	if _, err := Latest(root, "research", "catalog"); err == nil {
		t.Fatal("stale configuration accepted")
	}
	if _, err := os.Stat(status[0].ManifestPath); err != nil {
		t.Fatalf("old immutable snapshot lost: %v", err)
	}
}

func TestScheduledPermissionPauseLockAndCredentialRetry(t *testing.T) {
	root := t.TempDir()
	config := sourceConfig()
	config.RequirePermission = true
	storage, project := scheduledProject(t, root, config)
	if err := Run(context.Background(), root, storage.List, nil, false, io.Discard); err == nil {
		t.Fatal("unapproved scheduled source allowed")
	}
	status, err := Status(root)
	if err != nil || len(status) != 1 || status[0].Status != "blocked" {
		t.Fatalf("permission status=%+v err=%v", status, err)
	}
	config.RequirePermission = false
	config.CredentialEnv = "EXAMPLE_TOKEN"
	project.Config.Tools.Sources["catalog"], project.Status = config, "paused"
	if err := storage.Save(project); err != nil {
		t.Fatal(err)
	}
	if err := Run(context.Background(), root, storage.List, func(string, string, model.Source) (string, error) {
		t.Fatal("paused project acquired credential")
		return "", nil
	}, false, io.Discard); err != nil {
		t.Fatal(err)
	}
	controller, err := store.Open(filepath.Join(root, "collections"))
	if err != nil {
		t.Fatal(err)
	}
	lock, err := controller.Lock()
	if err != nil {
		t.Fatal(err)
	}
	if err := Run(context.Background(), root, storage.List, nil, false, io.Discard); err == nil {
		t.Fatal("second collector acquired root lock")
	}
	lock.Close()
	repo, err := newRepository(root, project.ID, "catalog", config)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)
	r := runner{now: func() time.Time { return now }, execute: func(context.Context, model.Tools, model.ToolCall, *model.Artifact, string, []model.Artifact, func([]model.Artifact) error) ([]model.Artifact, error) {
		t.Fatal("credential resolver failed but executor was called")
		return nil, nil
	}}
	calls := 0
	resolve := func(string, string, model.Source) (string, error) {
		calls++
		return "", errors.New("private resolver message")
	}
	for i := 0; i < maxAttempts; i++ {
		if changed, err := r.collect(context.Background(), repo, config, resolve); !changed || err == nil || strings.Contains(err.Error(), "private") {
			t.Fatalf("credential failure not safely handled: %t %v", changed, err)
		}
		state, err := repo.loadTracker()
		if err != nil || state.Status != "credential" || strings.Contains(state.LastError, "private") {
			t.Fatalf("credential state=%+v err=%v", state, err)
		}
		if i+1 < maxAttempts {
			now = state.NextAt
		}
	}
	if changed, err := r.collect(context.Background(), repo, config, resolve); changed || err != nil || calls != maxAttempts {
		t.Fatalf("unbounded retry: %t %v calls=%d", changed, err, calls)
	}
}
