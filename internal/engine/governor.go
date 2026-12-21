package engine

import (
	"context"
	"errors"
	"sort"
	"time"

	"research-orchestrator/internal/model"
	"research-orchestrator/internal/quota"
)

func orderedJobs(active map[jobKey]context.CancelFunc) []jobKey {
	keys := make([]jobKey, 0, len(active))
	for key := range active {
		keys = append(keys, key)
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].project == keys[j].project {
			return keys[i].task < keys[j].task
		}
		return keys[i].project < keys[j].project
	})
	return keys
}

type AccountStorage interface {
	LoadLedger() (quota.Ledger, error)
	SaveLedger(quota.Ledger) error
	Policy() (quota.Policy, error)
}

type governor struct {
	store  AccountStorage
	ledger quota.Ledger
	policy quota.Policy
	status quota.Status
	next   time.Time
	usage  model.Usage
}

func openGovernor(s Storage) (*governor, error) {
	store, ok := s.(AccountStorage)
	if !ok {
		return nil, errors.New("scheduler requires durable account accounting")
	}
	policy, err := store.Policy()
	if err != nil {
		return nil, err
	}
	if err = policy.Validate(); err != nil {
		return nil, err
	}
	ledger, err := store.LoadLedger()
	if err != nil {
		return nil, err
	}
	return &governor{store: store, policy: policy, ledger: ledger}, nil
}

func (g *governor) refresh(ctx context.Context, r Runtime, options Options) error {
	readCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	usage, err := r.Usage(readCtx)
	now := time.Now()
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if err != nil {
		g.ledger.Error = "subscription quota query failed"
	} else {
		// Observe stores the validation error and preserves the reliable baseline.
		_ = g.ledger.Observe(now, usage, g.policy)
	}
	g.usage = usage
	g.status = g.ledger.Evaluate(now, g.policy, options.MaxConcurrent)
	if saveErr := g.store.SaveLedger(g.ledger); saveErr != nil {
		return saveErr
	}
	var fatal interface{ Fatal() bool }
	if errors.As(err, &fatal) && fatal.Fatal() {
		return err
	}
	g.next = now.Add(min(options.PollInterval, 30*time.Second))
	if g.status.Capacity > 0 {
		for _, w := range usage.Windows {
			if w.ResetsAt.Before(g.next) {
				g.next = w.ResetsAt
			}
		}
		zone, _ := time.LoadLocation(g.policy.Timezone)
		y, m, d := now.In(zone).Date()
		midnight := time.Date(y, m, d+1, 0, 0, 0, 0, zone)
		if midnight.Before(g.next) {
			g.next = midnight
		}
	}
	return nil
}

func (g *governor) reason(p *model.State) string {
	if g.status.Reason != "" {
		return g.status.Reason
	}
	return quotaReason(g.usage, nil, p.Config.Limits.MaxUsagePercent)
}

func pendingHuman(projects []*model.State) bool {
	for _, p := range projects {
		if p.Status != "blocked" {
			continue
		}
		for _, task := range p.Tasks {
			if task.Status == "blocked" && task.RequestKind != "" {
				return true
			}
		}
	}
	return false
}
