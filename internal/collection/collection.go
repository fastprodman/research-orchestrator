package collection

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"research-orchestrator/internal/experiment"
	"research-orchestrator/internal/model"
	"research-orchestrator/internal/store"
)

const (
	maxAttempts = 3
	watchPoll   = 5 * time.Second
)

type resolver func(project, source string, config model.Source) (string, error)
type executor func(context.Context, model.Tools, model.ToolCall, *model.Artifact, string, []model.Artifact, func([]model.Artifact) error) ([]model.Artifact, error)

type runner struct {
	now     func() time.Time
	execute executor
}

type target struct {
	project string
	source  string
	config  model.Source
	paused  bool
}

func scheduledTargets(projects []*model.State) []target {
	var targets []target
	for _, p := range projects {
		for name, source := range p.Config.Tools.Sources {
			if source.Acquisition != nil && source.Acquisition.ScheduleSeconds > 0 {
				targets = append(targets, target{p.ID, name, source, p.Status == "paused"})
			}
		}
	}
	sort.Slice(targets, func(i, j int) bool {
		if targets[i].project != targets[j].project {
			return targets[i].project < targets[j].project
		}
		return targets[i].source < targets[j].source
	})
	return targets
}

func currentBucket(now time.Time, interval int) int64 {
	seconds := now.Unix()
	return seconds - seconds%int64(interval)
}

func nextBucket(now time.Time, interval int) time.Time {
	return time.Unix(currentBucket(now, interval)+int64(interval), 0).UTC()
}

func retryAt(now time.Time, interval int) time.Time {
	delay := time.Duration(interval) * time.Second / 10
	return now.Add(min(5*time.Minute, max(30*time.Second, delay)))
}

// Run executes due source schedules. A separate OS-held lock prevents two
// collectors from running against the same root. Watch mode reloads project
// definitions periodically; only the latest missed interval is considered.
// Research agent quota and state are never modified.
func Run(ctx context.Context, dataRoot string, load func() ([]*model.State, error), resolve func(project, source string, config model.Source) (string, error), watch bool, out io.Writer) error {
	if load == nil {
		return errors.New("collection requires a project loader")
	}
	if out == nil {
		out = io.Discard
	}
	root, err := filepath.Abs(dataRoot)
	if err != nil {
		return err
	}
	storage, err := store.Open(filepath.Join(root, "collections"))
	if err != nil {
		return err
	}
	lock, err := storage.Lock()
	if err != nil {
		return fmt.Errorf("another collection process may be running: %w", err)
	}
	defer lock.Close()
	r := runner{now: time.Now, execute: experiment.ExecuteWithCheckpoint}
	reported := make(map[string]string)
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		projects, err := load()
		if err != nil {
			return err
		}
		var failures []error
		targets := scheduledTargets(projects)
		for _, t := range targets {
			if err := ctx.Err(); err != nil {
				return err
			}
			if t.paused {
				continue
			}
			repo, err := newRepository(root, t.project, t.source, t.config)
			var changed bool
			if err == nil {
				jobCtx, stop := monitorSource(ctx, root, t, repo.digest, load)
				changed, err = r.collect(jobCtx, repo, t.config, resolve)
				stop()
			}
			key := t.project + "/" + t.source
			if err != nil {
				if changed || reported[key] != err.Error() {
					fmt.Fprintf(out, "%s: %v\n", key, err)
					reported[key] = err.Error()
				}
				failures = append(failures, fmt.Errorf("%s: %w", key, err))
			} else if changed {
				fmt.Fprintf(out, "%s: collection checkpoint committed\n", key)
				delete(reported, key)
			}
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if !watch {
			return errors.Join(failures...)
		}
		delay := watchPoll
		for _, t := range targets {
			if !t.paused && !t.config.RequirePermission {
				delay = min(delay, time.Duration(t.config.Acquisition.ScheduleSeconds)*time.Second)
			}
		}
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}

// A paused project or changed source definition cancels ongoing acquisition
// on the next poll. The saved pages remain associated with their old config.
func monitorSource(parent context.Context, root string, t target, expected string, load func() ([]*model.State, error)) (context.Context, func()) {
	ctx, cancel := context.WithCancel(parent)
	finished := make(chan struct{})
	go func() {
		defer close(finished)
		ticker := time.NewTicker(watchPoll)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				projects, err := load()
				if err != nil || !configuredTarget(root, t, expected, projects) {
					cancel()
					return
				}
			}
		}
	}()
	return ctx, func() {
		cancel()
		<-finished
	}
}

func configuredTarget(root string, expected target, digest string, projects []*model.State) bool {
	for _, p := range projects {
		if p.ID != expected.project {
			continue
		}
		if p.Status == "paused" {
			return false
		}
		source, ok := p.Config.Tools.Sources[expected.source]
		if !ok {
			return false
		}
		r, err := newRepository(root, p.ID, expected.source, source)
		return err == nil && r.digest == digest
	}
	return false
}

func (r runner) collect(ctx context.Context, repo repository, config model.Source, resolve resolver) (bool, error) {
	state, err := repo.loadTracker()
	if err != nil {
		return false, err
	}
	interval := config.Acquisition.ScheduleSeconds
	now := r.now().UTC()
	if now.Unix() < 0 {
		return false, errors.New("invalid collection clock")
	}
	// A crash can happen after the immutable manifest is written but before
	// promotion. Recover that result without another HTTP request.
	if state.ActiveBucket != nil {
		completed, digest, err := repo.readManifest(*state.ActiveBucket, "")
		if err == nil {
			if _, err := repo.loadArtifacts(completed.Artifacts); err != nil {
				return false, err
			}
			return true, finish(repo, state, completed, digest, interval, now)
		}
		if !errors.Is(err, os.ErrNotExist) {
			return false, err
		}
	}
	if now.Before(state.NextAt) {
		return false, nil
	}
	if state.ActiveBucket == nil {
		bucket := currentBucket(now, interval)
		if state.LatestBucket != nil && bucket <= *state.LatestBucket {
			return false, nil
		}
		state.ActiveBucket = &bucket
		state.Attempts = 0
	}
	if state.Attempts >= maxAttempts {
		state.ActiveBucket = nil
		state.NextAt = nextBucket(now, interval)
		state.Status = "failed"
		state.LastError = "collection attempt limit reached"
		return true, repo.saveTracker(state)
	}
	bucket := *state.ActiveBucket
	if err := repo.writeConfiguration(config); err != nil {
		return false, err
	}
	pending, err := repo.loadCheckpoint(bucket)
	if err != nil {
		return false, err
	}
	prior, err := repo.loadArtifacts(pending.Artifacts)
	if err != nil {
		return false, err
	}
	state.Attempts++
	state.Status, state.LastError = "collecting", ""
	// Persist the attempt before resolving credentials or making requests.
	// The retry delay survives an abrupt controller exit.
	state.NextAt = retryAt(now, interval)
	if err := repo.saveTracker(state); err != nil {
		return false, err
	}
	var secret string
	if config.CredentialEnv != "" && resolve != nil {
		secret, err = resolve(repo.project, repo.source, config)
		if err != nil {
			return true, r.fail(repo, state, interval, "credential", errors.New("scheduled source credential unavailable"))
		}
	}
	checkpointPage := func(delta []model.Artifact) error {
		refs, err := repo.storeArtifacts(delta)
		if err != nil {
			return err
		}
		for _, ref := range refs {
			found := false
			for _, old := range pending.Artifacts {
				if old.Name == ref.Name {
					if old != ref {
						return errors.New("collection page changed after checkpoint")
					}
					found = true
					break
				}
			}
			if !found {
				pending.Artifacts = append(pending.Artifacts, ref)
			}
		}
		return repo.saveCheckpoint(pending)
	}
	tools := model.Tools{Sources: map[string]model.Source{repo.source: config}}
	call := model.ToolCall{Source: repo.source}
	artifacts, err := r.execute(ctx, tools, call, nil, secret, prior, checkpointPage)
	if err != nil {
		var missing *experiment.CredentialRequiredError
		switch {
		case errors.As(err, &missing):
			return true, r.fail(repo, state, interval, "credential", errors.New("scheduled source credential unavailable"))
		case ctx.Err() != nil:
			return true, r.fail(repo, state, interval, "interrupted", errors.New("scheduled acquisition interrupted"))
		default:
			// The acquisition broker supplies sanitized errors. Guard against
			// a resolver/executor accidentally exposing its credential.
			message := err.Error()
			if secret != "" && strings.Contains(message, secret) {
				message = "scheduled acquisition failed"
			}
			return true, r.fail(repo, state, interval, "retrying", errors.New(message))
		}
	}
	if err := ctx.Err(); err != nil {
		return true, r.fail(repo, state, interval, "interrupted", errors.New("scheduled acquisition interrupted"))
	}
	refs, err := repo.storeArtifacts(artifacts)
	if err != nil {
		return true, r.fail(repo, state, interval, "retrying", err)
	}
	available := map[string]artifactRef{}
	for _, ref := range refs {
		available[ref.Name] = ref
	}
	for _, ref := range pending.Artifacts {
		if available[ref.Name] != ref {
			return true, r.fail(repo, state, interval, "retrying", errors.New("completed collection differs from checkpointed pages"))
		}
	}
	if _, ok := available["manifest"]; !ok {
		return true, r.fail(repo, state, interval, "retrying", errors.New("collection missing acquisition provenance"))
	}
	finishedAt := r.now().UTC()
	digest, err := repo.writeManifest(bucket, finishedAt, refs)
	if err != nil {
		return true, err
	}
	manifest, _, err := repo.readManifest(bucket, digest)
	if err != nil {
		return true, err
	}
	return true, finish(repo, state, manifest, digest, interval, finishedAt)
}

func finish(repo repository, state tracker, manifest runManifest, digest string, interval int, now time.Time) error {
	bucket := manifest.Bucket
	state.LatestBucket, state.LatestDigest = &bucket, digest
	state.ActiveBucket = nil
	state.Attempts = 0
	// If the wall clock moved backwards during the acquisition, wait until
	// after the committed bucket rather than accidentally collecting it twice.
	state.NextAt = nextBucket(maxTime(now, time.Unix(bucket, 0)), interval)
	state.Status, state.LastError = "complete", ""
	if _, ok := manifest.dataset(); !ok {
		state.Status = "complete_without_dataset"
		state.LastError = "collection completed but pages cannot be merged into one dataset"
	}
	return repo.saveTracker(state)
}

func maxTime(a, b time.Time) time.Time {
	if a.After(b) {
		return a
	}
	return b
}

func (r runner) fail(repo repository, state tracker, interval int, status string, cause error) error {
	now := r.now().UTC()
	state.Status, state.LastError = status, cause.Error()
	if state.Attempts >= maxAttempts {
		state.ActiveBucket = nil
		state.NextAt = nextBucket(now, interval)
		if status != "credential" {
			state.Status = "failed"
		}
	} else if status == "interrupted" {
		state.NextAt = now
	} else {
		state.NextAt = retryAt(now, interval)
	}
	if err := repo.saveTracker(state); err != nil {
		return errors.Join(cause, err)
	}
	return cause
}
