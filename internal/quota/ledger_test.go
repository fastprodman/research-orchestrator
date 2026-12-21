package quota

import (
	"encoding/json"
	"math"
	"strings"
	"testing"
	"time"

	"research-orchestrator/internal/model"
)

func sample(now, weeklyReset time.Time, short, weekly float64) model.Usage {
	return model.Usage{AccountID: "test-account", Allowed: true, Windows: []model.Window{
		{Name: "codex/0", DurationMinutes: shortMinutes, UsedPercent: short, ResetsAt: now.Add(4 * time.Hour)},
		{Name: "codex/1", DurationMinutes: weeklyMinutes, UsedPercent: weekly, ResetsAt: weeklyReset},
	}}
}

func observed(t *testing.T, ledger *Ledger, now time.Time, usage model.Usage, policy Policy) Status {
	t.Helper()
	if err := ledger.Observe(now, usage, policy); err != nil {
		t.Fatal(err)
	}
	return ledger.Evaluate(now, policy, 8)
}

func TestDailyLedgerAndRestart(t *testing.T) {
	policy := DefaultPolicy()
	now := time.Date(2026, 12, 21, 12, 0, 0, 0, time.UTC)
	reset := now.Add(5 * 24 * time.Hour)
	var ledger Ledger
	status := observed(t, &ledger, now, sample(now, reset, 20, 2), policy)
	if status.Spent != 2 || status.Remaining != 3 || status.Capacity != 3 {
		t.Fatalf("initial ledger: %+v", status)
	}
	now = now.Add(time.Minute)
	status = observed(t, &ledger, now, sample(now, reset, 21, 3), policy)
	if status.Spent != 3 || status.Capacity != 2 {
		t.Fatalf("daily increase: %+v", status)
	}
	data, err := json.Marshal(ledger)
	if err != nil {
		t.Fatal(err)
	}
	var restored Ledger
	if err := json.Unmarshal(data, &restored); err != nil {
		t.Fatal(err)
	}
	now = now.Add(time.Minute)
	status = observed(t, &restored, now, sample(now, reset, 22, 5), policy)
	if status.Spent != 5 || status.Remaining != 0 || status.Capacity != 0 || !strings.Contains(status.Reason, "daily") {
		t.Fatalf("restored daily limit: %+v", status)
	}
	if expected := time.Date(2026, 12, 21, 22, 0, 0, 0, time.UTC); !status.ResumeAt.Equal(expected) {
		t.Fatalf("resume time=%s, want %s", status.ResumeAt, expected)
	}
	now = now.Add(15 * time.Hour)
	status = observed(t, &restored, now, sample(now, reset, 23, 6), policy)
	if status.Spent != 1 || status.Capacity != 4 {
		t.Fatalf("next local day attributes unobserved positive delta: %+v", status)
	}
	if len(restored.CompletedDays) != 1 || restored.CompletedDays[0].Spent != 5 {
		t.Fatalf("previous daily total was not retained: %+v", restored.CompletedDays)
	}
}

func TestWeeklyResetChargesUnknownTail(t *testing.T) {
	policy := DefaultPolicy()
	now := time.Date(2026, 12, 21, 12, 0, 0, 0, time.UTC)
	reset := now.Add(time.Minute)
	var ledger Ledger
	observed(t, &ledger, now, sample(now, reset, 10, 98), policy)
	now = now.Add(2 * time.Minute)
	status := observed(t, &ledger, now, sample(now, reset.Add(7*24*time.Hour), 11, 1), policy)
	if status.Spent != 101 || status.Capacity != 0 {
		t.Fatalf("weekly reset refunded spend or omitted unknown tail: %+v", status)
	}
}

func TestDailyMidnightInDST(t *testing.T) {
	policy := DefaultPolicy()
	location, err := time.LoadLocation(policy.Timezone)
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		month time.Month
		day   int
		hours time.Duration
	}{
		{time.March, 29, 23 * time.Hour},
		{time.October, 25, 25 * time.Hour},
	} {
		now := time.Date(2026, test.month, test.day, 0, 0, 0, 0, location)
		var ledger Ledger
		status := observed(t, &ledger, now, sample(now, now.Add(24*time.Hour), 10, 5), policy)
		if got := status.ResumeAt.Sub(now); status.Capacity != 0 || got != test.hours {
			t.Errorf("local midnight incorrect: %+v, duration %s want %s", status, got, test.hours)
		}
	}
}

func TestQuotaThresholdAndReservation(t *testing.T) {
	policy := DefaultPolicy()
	now := time.Date(2026, 12, 21, 12, 0, 0, 0, time.UTC)
	first := sample(now, now.Add(5*24*time.Hour), 88.5, 0)
	var ledger Ledger
	status := observed(t, &ledger, now, first, policy)
	if status.Capacity != 1 {
		t.Fatalf("short headroom did not throttle: %+v", status)
	}
	next := sample(now, now.Add(5*24*time.Hour), 89.5, 0)
	status = observed(t, &ledger, now, next, policy)
	if status.Capacity != 0 || !status.ResumeAt.Equal(next.Windows[0].ResetsAt) {
		t.Fatalf("insufficient headroom did not pause: %+v", status)
	}
	// This separate bucket does not increase account-wide daily usage, but
	// is still enforced for admission.
	next.Windows[0].UsedPercent = 10
	next.Windows = append(next.Windows, model.Window{Name: "other/1", DurationMinutes: weeklyMinutes, UsedPercent: 90, ResetsAt: now.Add(24 * time.Hour)})
	status = observed(t, &ledger, now, next, policy)
	if status.Spent != 0 || status.Capacity != 0 || !strings.Contains(status.Reason, "other/1") {
		t.Fatalf("additional bucket not enforced or double-counted: %+v", status)
	}
}

func TestInvalidTelemetryFailsClosedAndReconciles(t *testing.T) {
	policy := DefaultPolicy()
	now := time.Date(2026, 12, 21, 12, 0, 0, 0, time.UTC)
	reset := now.Add(5 * 24 * time.Hour)
	for _, test := range []struct {
		name   string
		change func(*model.Usage)
	}{
		{"missing account", func(u *model.Usage) { u.AccountID = "" }},
		{"other account", func(u *model.Usage) { u.AccountID = "different-account" }},
		{"missing weekly", func(u *model.Usage) { u.Windows = u.Windows[:1] }},
		{"missing short", func(u *model.Usage) { u.Windows = u.Windows[1:] }},
		{"expired", func(u *model.Usage) { u.Windows[0].ResetsAt = now }},
		{"invalid percent", func(u *model.Usage) { u.Windows[0].UsedPercent = math.NaN() }},
		{"premature reset", func(u *model.Usage) { u.Windows[1].ResetsAt = reset.Add(time.Hour) }},
		{"weekly refund", func(u *model.Usage) { u.Windows[1].UsedPercent = 1 }},
		{"duplicate", func(u *model.Usage) { u.Windows = append(u.Windows, u.Windows[1]) }},
	} {
		t.Run(test.name, func(t *testing.T) {
			var ledger Ledger
			observed(t, &ledger, now, sample(now, reset, 10, 2), policy)
			invalid := sample(now.Add(time.Minute), reset, 12, 3)
			test.change(&invalid)
			if err := ledger.Observe(now.Add(time.Minute), invalid, policy); err == nil {
				t.Fatal("accepted invalid quota telemetry")
			}
			if status := ledger.Evaluate(now.Add(time.Minute), policy, 8); status.Capacity != 0 || status.Reason == "" {
				t.Fatalf("invalid telemetry permitted usage: %+v", status)
			}
			status := observed(t, &ledger, now.Add(2*time.Minute), sample(now.Add(2*time.Minute), reset, 13, 4), policy)
			if status.Spent != 4 || status.Capacity != 1 {
				t.Fatalf("recovery lost delta: %+v", status)
			}
		})
	}
}

func TestStaleAndDeniedUsage(t *testing.T) {
	policy := DefaultPolicy()
	now := time.Date(2026, 12, 21, 12, 0, 0, 0, time.UTC)
	var ledger Ledger
	usage := sample(now, now.Add(24*time.Hour), 10, 0)
	observed(t, &ledger, now, usage, policy)
	if status := ledger.Evaluate(now.Add(MaxObservationAge+time.Second), policy, 8); status.Capacity != 0 || !strings.Contains(status.Reason, "stale") {
		t.Fatalf("stale telemetry permitted usage: %+v", status)
	}
	usage.Allowed = false
	usage.Windows[1].UsedPercent = 2
	status := observed(t, &ledger, now.Add(time.Minute), usage, policy)
	if status.Spent != 2 || status.Capacity != 0 || !strings.Contains(status.Reason, "not allowed") {
		t.Fatalf("denied usage lost consumption or permitted admission: %+v", status)
	}
}

func TestPolicyValidation(t *testing.T) {
	if err := DefaultPolicy().Validate(); err != nil {
		t.Fatal(err)
	}
	for _, policy := range []Policy{
		{}, {ShortPercent: 101, WeeklyPercent: 90, DailyPercent: 5, Timezone: "UTC", ReservePercent: 1},
		{ShortPercent: 90, WeeklyPercent: 90, DailyPercent: 5, Timezone: "invalid/zone", ReservePercent: 1},
		{ShortPercent: 90, WeeklyPercent: math.NaN(), DailyPercent: 5, Timezone: "UTC", ReservePercent: 1},
		{ShortPercent: 90, WeeklyPercent: 90, DailyPercent: 5, Timezone: "UTC", ReservePercent: 6},
	} {
		if err := policy.Validate(); err == nil {
			t.Errorf("invalid policy accepted: %+v", policy)
		}
	}
}
