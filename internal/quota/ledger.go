// Package quota provides provider-neutral account-level usage admission and a
// durable daily ledger denominated in weekly subscription percentage points.
package quota

import (
	"errors"
	"fmt"
	"math"
	"strings"
	"time"
	_ "time/tzdata" // IANA zones are also required on Windows.

	"research-orchestrator/internal/model"
)

const (
	shortMinutes  = 5 * 60
	weeklyMinutes = 7 * 24 * 60
	// Admission requires a recently observed account snapshot. The scheduler
	// must poll at a shorter interval, even when every worker is active.
	MaxObservationAge = 2 * time.Minute
)

type Policy struct {
	ShortPercent   float64 `json:"short_percent"`
	WeeklyPercent  float64 `json:"weekly_percent"`
	DailyPercent   float64 `json:"daily_percent"`
	Timezone       string  `json:"timezone"`
	ReservePercent float64 `json:"reserve_percent"`
}

func DefaultPolicy() Policy {
	return Policy{ShortPercent: 90, WeeklyPercent: 90, DailyPercent: 5, Timezone: "Europe/Riga", ReservePercent: 1}
}

func (p Policy) Validate() error {
	for _, value := range []float64{p.ShortPercent, p.WeeklyPercent, p.DailyPercent, p.ReservePercent} {
		if !finite(value) || value <= 0 || value > 100 {
			return errors.New("quota percentages must be finite values in (0,100]")
		}
	}
	if p.ReservePercent > min(p.ShortPercent, p.WeeklyPercent, p.DailyPercent) {
		return errors.New("quota reserve exceeds a configured budget")
	}
	if p.Timezone == "" || p.Timezone == "Local" {
		return errors.New("quota timezone must name a stable IANA timezone")
	}
	if _, err := time.LoadLocation(p.Timezone); err != nil {
		return fmt.Errorf("invalid quota timezone: %w", err)
	}
	return nil
}

type Ledger struct {
	AccountID     string       `json:"account_id,omitempty"`
	Timezone      string       `json:"timezone,omitempty"`
	Day           string       `json:"day,omitempty"`
	Spent         float64      `json:"spent"`
	CompletedDays []DaySpend   `json:"completed_days,omitempty"`
	ObservedAt    time.Time    `json:"observed_at"`
	Usage         model.Usage  `json:"usage"`
	Weekly        model.Window `json:"weekly"`
	Error         string       `json:"error,omitempty"`
}

type DaySpend struct {
	Day      string  `json:"day"`
	Timezone string  `json:"timezone"`
	Spent    float64 `json:"spent"`
}

type Status struct {
	Reason    string    `json:"reason,omitempty"`
	ResumeAt  time.Time `json:"resume_at,omitempty"`
	Capacity  int       `json:"capacity"`
	Spent     float64   `json:"spent"`
	Remaining float64   `json:"remaining"`
}

// Observe accepts account telemetry even when ordinary generation is denied,
// since the daily budget must also account for consumption by other clients.
// Invalid samples close admission while retaining the last reliable baseline.
func (l *Ledger) Observe(now time.Time, usage model.Usage, policy Policy) error {
	fail := func(err error) error {
		l.Error = err.Error()
		return err
	}
	if err := policy.Validate(); err != nil {
		return fail(err)
	}
	weekly, err := validateUsage(now, usage)
	if err != nil {
		return fail(err)
	}
	if l.AccountID != "" && usage.AccountID != l.AccountID {
		return fail(errors.New("subscription account identity changed; use its own data directory"))
	}
	if now.IsZero() || (!l.ObservedAt.IsZero() && now.Before(l.ObservedAt)) {
		return fail(errors.New("quota observation time moved backwards"))
	}
	location, _ := time.LoadLocation(policy.Timezone)
	day := localDay(now, location)
	spent := l.Spent
	completed := l.CompletedDays
	if !finite(spent) || spent < 0 {
		return fail(errors.New("invalid persisted daily quota spend"))
	}
	if l.ObservedAt.IsZero() {
		if l.AccountID != "" || l.Day != "" || l.Spent != 0 {
			return fail(errors.New("persisted quota ledger lacks its baseline observation"))
		}
	} else {
		previousLocation, zoneErr := time.LoadLocation(l.Timezone)
		previousWeekly, sampleErr := validateUsage(l.ObservedAt, l.Usage)
		if l.AccountID == "" || l.AccountID != l.Usage.AccountID || zoneErr != nil || sampleErr != nil || l.Day != localDay(l.ObservedAt, previousLocation) || !sameWindow(previousWeekly, l.Weekly) {
			return fail(errors.New("persisted quota ledger baseline is inconsistent"))
		}
	}
	if l.Day != day && l.Timezone == policy.Timezone {
		if l.Day != "" {
			completed = append(append([]DaySpend(nil), completed...), DaySpend{Day: l.Day, Timezone: l.Timezone, Spent: spent})
		}
		spent = 0
	}
	if l.ObservedAt.IsZero() {
		// No trustworthy earlier reading is available. Attribute existing
		// weekly usage to today rather than accidentally granting a refund.
		spent += weekly.UsedPercent
	} else {
		if l.Weekly.Name != weekly.Name || l.Weekly.DurationMinutes != weekly.DurationMinutes || !finite(l.Weekly.UsedPercent) || l.Weekly.UsedPercent < 0 || l.Weekly.UsedPercent > 100 || l.Weekly.ResetsAt.IsZero() {
			return fail(errors.New("weekly quota identity or baseline changed"))
		}
		switch {
		case weekly.ResetsAt.Equal(l.Weekly.ResetsAt):
			if weekly.UsedPercent < l.Weekly.UsedPercent {
				return fail(errors.New("weekly usage decreased before its reset"))
			}
			spent += weekly.UsedPercent - l.Weekly.UsedPercent
		case weekly.ResetsAt.After(l.Weekly.ResetsAt) && !now.Before(l.Weekly.ResetsAt):
			// Consumption between the last sample and the weekly reset is
			// unknown. Charge its maximum possible tail plus new usage.
			spent += 100 - l.Weekly.UsedPercent + weekly.UsedPercent
			// A missed complete weekly allocation can only add to spend.
			if now.Sub(l.Weekly.ResetsAt) >= 7*24*time.Hour {
				spent += 100
			}
		default:
			return fail(errors.New("weekly quota reset changed unexpectedly"))
		}
	}
	// No mutation of the baseline occurs until the complete sample is valid.
	usage.Windows = append([]model.Window(nil), usage.Windows...)
	*l = Ledger{AccountID: usage.AccountID, Timezone: policy.Timezone, Day: day, Spent: spent,
		ObservedAt: now, Usage: usage, Weekly: weekly, CompletedDays: completed}
	return nil
}

func (l Ledger) Evaluate(now time.Time, policy Policy, maxConcurrent int) Status {
	status := Status{Spent: l.Spent}
	if err := policy.Validate(); err != nil {
		status.Reason = err.Error()
		return status
	}
	if !finite(l.Spent) || l.Spent < 0 {
		status.Reason = "invalid persisted daily quota spend"
		return status
	}
	status.Remaining = max(0, policy.DailyPercent-l.Spent)
	if l.Error != "" {
		status.Reason = l.Error
		return status
	}
	if l.ObservedAt.IsZero() || now.Before(l.ObservedAt) || now.Sub(l.ObservedAt) > MaxObservationAge {
		status.Reason = "subscription telemetry is unavailable or stale"
		return status
	}
	location, _ := time.LoadLocation(policy.Timezone)
	if l.Timezone != policy.Timezone || l.Day != localDay(now, location) {
		status.Reason = "daily ledger requires a fresh observation for the current local day"
		return status
	}
	if l.AccountID == "" || l.Usage.AccountID != l.AccountID {
		status.Reason = "subscription account identity unavailable or inconsistent"
		return status
	}
	if _, err := validateUsage(now, l.Usage); err != nil {
		status.Reason = err.Error()
		return status
	}
	if !l.Usage.Allowed {
		status.Reason = "ordinary subscription usage is not allowed"
		return status
	}
	if maxConcurrent <= 0 {
		status.Reason = "global concurrency must be positive"
		return status
	}
	capacity := maxConcurrent
	var reasons []string
	checkBudget := func(label string, remaining float64, reset time.Time) {
		available := maxConcurrent
		if ratio := math.Floor(max(0, remaining) / policy.ReservePercent); ratio < float64(maxConcurrent) {
			available = int(ratio)
		}
		capacity = min(capacity, available)
		if available == 0 {
			reasons = append(reasons, label+" quota headroom exhausted")
			if reset.After(status.ResumeAt) {
				status.ResumeAt = reset
			}
		}
	}
	checkBudget("daily", status.Remaining, nextMidnight(now, location))
	for _, window := range l.Usage.Windows {
		threshold := policy.ShortPercent
		if window.DurationMinutes == weeklyMinutes {
			threshold = policy.WeeklyPercent
		} else if window.DurationMinutes != shortMinutes {
			threshold = min(policy.ShortPercent, policy.WeeklyPercent)
		}
		checkBudget(window.Name, threshold-window.UsedPercent, window.ResetsAt)
	}
	status.Capacity = capacity
	status.Reason = strings.Join(reasons, "; ")
	return status
}

func sameWindow(a, b model.Window) bool {
	return a.Name == b.Name && a.UsedPercent == b.UsedPercent && a.DurationMinutes == b.DurationMinutes && a.ResetsAt.Equal(b.ResetsAt)
}

func finite(value float64) bool {
	return !math.IsNaN(value) && !math.IsInf(value, 0)
}

func localDay(now time.Time, location *time.Location) string {
	return now.In(location).Format("2006-01-02")
}

func nextMidnight(now time.Time, location *time.Location) time.Time {
	year, month, day := now.In(location).Date()
	return time.Date(year, month, day+1, 0, 0, 0, 0, location)
}

// A provider may expose other model-specific buckets. Enforce all valid
// limits, but daily consumption must come from the single account-wide weekly
// allocation (the installed Codex protocol exposes it as codex).
func validateUsage(now time.Time, usage model.Usage) (model.Window, error) {
	if strings.TrimSpace(usage.AccountID) == "" {
		return model.Window{}, errors.New("subscription account identity unavailable")
	}
	var weekly, accountWeekly []model.Window
	short := false
	accountShort := false
	seen := make(map[string]bool, len(usage.Windows))
	for _, window := range usage.Windows {
		if strings.TrimSpace(window.Name) == "" || seen[window.Name] || !finite(window.UsedPercent) || window.UsedPercent < 0 || window.UsedPercent > 100 ||
			window.DurationMinutes <= 0 || window.DurationMinutes > weeklyMinutes || !window.ResetsAt.After(now) || window.ResetsAt.Sub(now) > time.Duration(window.DurationMinutes)*time.Minute+time.Minute {
			return model.Window{}, errors.New("subscription quota window unavailable, inconsistent, or expired")
		}
		seen[window.Name] = true
		if window.DurationMinutes == shortMinutes {
			short = true
			if window.Name == "codex" || strings.HasPrefix(window.Name, "codex/") {
				accountShort = true
			}
		}
		if window.DurationMinutes == weeklyMinutes {
			weekly = append(weekly, window)
			if window.Name == "codex" || strings.HasPrefix(window.Name, "codex/") {
				accountWeekly = append(accountWeekly, window)
			}
		}
	}
	if !short || len(weekly) == 0 {
		return model.Window{}, errors.New("subscription short or weekly quota window unavailable")
	}
	if len(accountWeekly) == 1 {
		if !accountShort {
			return model.Window{}, errors.New("account-wide short quota window unavailable")
		}
		return accountWeekly[0], nil
	}
	if len(accountWeekly) == 0 && len(weekly) == 1 {
		return weekly[0], nil
	}
	return model.Window{}, errors.New("account-wide weekly quota window is ambiguous")
}
