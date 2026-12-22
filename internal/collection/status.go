package collection

import (
	"errors"
	"fmt"
	"path/filepath"
	"time"

	"research-orchestrator/internal/model"
	"research-orchestrator/internal/store"
)

type StatusRecord struct {
	Project         string     `json:"project"`
	Source          string     `json:"source"`
	Status          string     `json:"status"`
	ActiveBucket    *time.Time `json:"active_bucket,omitempty"`
	LatestBucket    *time.Time `json:"latest_bucket,omitempty"`
	LatestCompleted *time.Time `json:"latest_completed,omitempty"`
	NextAt          *time.Time `json:"next_at,omitempty"`
	Attempts        int        `json:"attempts"`
	LastError       string     `json:"last_error,omitempty"`
	ManifestPath    string     `json:"manifest_path,omitempty"`
	DatasetPath     string     `json:"dataset_path,omitempty"`
	DatasetSHA256   string     `json:"dataset_sha256,omitempty"`
	DatasetFormat   string     `json:"dataset_format,omitempty"`
}

func bucketTime(bucket *int64) *time.Time {
	if bucket == nil {
		return nil
	}
	result := time.Unix(*bucket, 0).UTC()
	return &result
}

// Status reports current configured schedules, including skipped permission
// sources and previous errors. Source configuration changes start a distinct
// collection series; old immutable manifests remain available on disk.
func Status(dataRoot string) ([]StatusRecord, error) {
	storage, err := store.Open(dataRoot)
	if err != nil {
		return nil, err
	}
	projects, err := storage.ListConfigStates()
	if err != nil {
		return nil, err
	}
	root, err := filepath.Abs(dataRoot)
	if err != nil {
		return nil, err
	}
	result := make([]StatusRecord, 0)
	for _, t := range scheduledTargets(projects) {
		record := StatusRecord{Project: t.project, Source: t.source, Status: "ready"}
		repo, err := newRepository(root, t.project, t.source, t.config)
		if err == nil {
			err = describe(repo, &record)
		}
		if err != nil {
			record.Status, record.LastError = "blocked", err.Error()
		} else if t.paused {
			record.Status = "paused"
		}
		result = append(result, record)
	}
	return result, nil
}

func describe(repo repository, record *StatusRecord) error {
	state, err := repo.loadTracker()
	if err != nil {
		return err
	}
	record.Status, record.Attempts, record.LastError = state.Status, state.Attempts, state.LastError
	record.ActiveBucket, record.LatestBucket = bucketTime(state.ActiveBucket), bucketTime(state.LatestBucket)
	if !state.NextAt.IsZero() {
		record.NextAt = &state.NextAt
	}
	if state.LatestBucket == nil {
		return nil
	}
	m, _, err := repo.readManifest(*state.LatestBucket, state.LatestDigest)
	if err != nil {
		return err
	}
	record.LatestCompleted = &m.CompletedAt
	record.ManifestPath = filepath.Join(repo.runDir(m.Bucket), "manifest.json")
	if dataset, ok := m.dataset(); ok {
		record.DatasetPath, record.DatasetSHA256 = repo.blobPath(dataset), dataset.SHA256
		record.DatasetFormat = dataset.Format
	}
	return nil
}

// Latest returns the digest-verified completed dataset for the project's
// current source definition. An old generation or unfinished collection never
// supplies input to a research task.
func Latest(dataRoot, project, source string) (model.Artifact, error) {
	if !model.ValidID(project) || !model.ValidID(source) {
		return model.Artifact{}, errors.New("invalid collection selector")
	}
	storage, err := store.Open(dataRoot)
	if err != nil {
		return model.Artifact{}, err
	}
	state, err := storage.ReadConfigState(project)
	if err != nil {
		return model.Artifact{}, err
	}
	config, ok := state.Config.Tools.Sources[source]
	if !ok {
		return model.Artifact{}, errors.New("collection source is not configured in the project")
	}
	root, err := filepath.Abs(dataRoot)
	if err != nil {
		return model.Artifact{}, err
	}
	repo, err := newRepository(root, project, source, config)
	if err != nil {
		return model.Artifact{}, err
	}
	tracker, err := repo.loadTracker()
	if err != nil {
		return model.Artifact{}, err
	}
	if tracker.LatestBucket == nil {
		return model.Artifact{}, errors.New("no completed collection for the current source configuration")
	}
	manifest, _, err := repo.readManifest(*tracker.LatestBucket, tracker.LatestDigest)
	if err != nil {
		return model.Artifact{}, err
	}
	ref, ok := manifest.dataset()
	if !ok {
		return model.Artifact{}, errors.New("latest completed collection has no merged dataset")
	}
	if ref.Format != config.Format {
		return model.Artifact{}, fmt.Errorf("collection dataset format differs from configured source")
	}
	return repo.loadArtifact(ref)
}
