package domain

import (
	"encoding/json"
	"errors"
	"testing"
	"time"
)

func TestValidateSlug(t *testing.T) {
	valid := []string{
		"abc",
		"a1b",
		"acme-corp",
		"tenant-01-prod",
		"a01234567890123456789012345z", // 28 chars
	}
	for _, s := range valid {
		if err := ValidateSlug(s); err != nil {
			t.Errorf("expected slug %q to be valid, got %v", s, err)
		}
	}

	invalid := []string{
		"",
		"ab",                            // too short (2 chars)
		"a012345678901234567890123456z", // too long (29 chars)
		"1abc",                          // starts with digit
		"-abc",                          // starts with hyphen
		"abc-",                          // ends with hyphen
		"Abc-1",                         // uppercase
		"abc_def",                       // underscore
		"abc def",                       // space
	}
	for _, s := range invalid {
		if err := ValidateSlug(s); err == nil {
			t.Errorf("expected slug %q to be invalid, got nil", s)
		}
	}
}

func TestValidateName(t *testing.T) {
	name, err := ValidateName("  Acme Corp  ")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if name != "Acme Corp" {
		t.Fatalf("expected trimmed name 'Acme Corp', got %q", name)
	}

	for _, bad := range []string{"", "   ", "\t\n"} {
		if _, err := ValidateName(bad); err == nil {
			t.Errorf("expected empty name %q to fail validation", bad)
		}
	}
}

func TestTimestampJSONFormat(t *testing.T) {
	raw := time.Date(2026, 12, 2, 16, 5, 1, 42000000, time.FixedZone("UTC+5", 5*3600))
	ts := Timestamp(raw)
	b, err := json.Marshal(ts)
	if err != nil {
		t.Fatalf("marshal error: %v", err)
	}
	want := `"2026-12-02T11:05:01.042Z"`
	if string(b) != want {
		t.Fatalf("expected %s, got %s", want, string(b))
	}

	var decoded Timestamp
	if err := json.Unmarshal(b, &decoded); err != nil {
		t.Fatalf("unmarshal error: %v", err)
	}
	if !decoded.Time().Equal(raw.UTC()) {
		t.Fatalf("expected %v, got %v", raw.UTC(), decoded.Time())
	}
}

func TestTenantStateGuards(t *testing.T) {
	if !TenantStatusActive.CanUpdate() {
		t.Error("active tenant should allow update")
	}
	for _, s := range []TenantStatus{
		TenantStatusProvisioning, TenantStatusUpdating, TenantStatusDestroying, TenantStatusDestroyed, TenantStatusFailed,
	} {
		if s.CanUpdate() {
			t.Errorf("status %s should not allow update", s)
		}
	}

	for _, s := range []TenantStatus{TenantStatusActive, TenantStatusFailed} {
		if !s.CanDelete() {
			t.Errorf("status %s should allow delete", s)
		}
	}
	for _, s := range []TenantStatus{
		TenantStatusProvisioning, TenantStatusUpdating, TenantStatusDestroying, TenantStatusDestroyed,
	} {
		if s.CanDelete() {
			t.Errorf("status %s should not allow delete", s)
		}
	}
}

func TestNextTenantStatus(t *testing.T) {
	cases := []struct {
		name    string
		current TenantStatus
		tType   TaskType
		outcome TaskStatus
		want    TenantStatus
		ok      bool
	}{
		{"deploy done", TenantStatusProvisioning, TaskTypeDeploy, TaskStatusDone, TenantStatusActive, true},
		{"deploy failed", TenantStatusProvisioning, TaskTypeDeploy, TaskStatusFailed, TenantStatusFailed, true},
		{"update done", TenantStatusUpdating, TaskTypeUpdate, TaskStatusDone, TenantStatusActive, true},
		{"update failed", TenantStatusUpdating, TaskTypeUpdate, TaskStatusFailed, TenantStatusFailed, true},
		{"destroy done", TenantStatusDestroying, TaskTypeDestroy, TaskStatusDone, TenantStatusDestroyed, true},
		{"destroy failed", TenantStatusDestroying, TaskTypeDestroy, TaskStatusFailed, TenantStatusFailed, true},
		{"non-terminal ignored", TenantStatusProvisioning, TaskTypeDeploy, TaskStatusInProgress, TenantStatusProvisioning, false},
		{"mismatched tenant state", TenantStatusActive, TaskTypeDeploy, TaskStatusDone, TenantStatusActive, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := NextTenantStatus(tc.current, tc.tType, tc.outcome)
			if ok != tc.ok || got != tc.want {
				t.Fatalf("NextTenantStatus(%s, %s, %s) = (%s, %v), want (%s, %v)",
					tc.current, tc.tType, tc.outcome, got, ok, tc.want, tc.ok)
			}
		})
	}
}

func TestTransitionTask(t *testing.T) {
	cases := []struct {
		name     string
		current  TaskStatus
		incoming TaskStatus
		want     TaskStatus
		changed  bool
	}{
		{"accepted -> in_progress", TaskStatusAccepted, TaskStatusInProgress, TaskStatusInProgress, true},
		{"in_progress -> done", TaskStatusInProgress, TaskStatusDone, TaskStatusDone, true},
		{"in_progress -> failed", TaskStatusInProgress, TaskStatusFailed, TaskStatusFailed, true},
		{"accepted -> done (out of order)", TaskStatusAccepted, TaskStatusDone, TaskStatusDone, true},
		{"accepted -> failed (out of order)", TaskStatusAccepted, TaskStatusFailed, TaskStatusFailed, true},
		{"duplicate in_progress", TaskStatusInProgress, TaskStatusInProgress, TaskStatusInProgress, false},
		{"stale in_progress after done", TaskStatusDone, TaskStatusInProgress, TaskStatusDone, false},
		{"stale in_progress after failed", TaskStatusFailed, TaskStatusInProgress, TaskStatusFailed, false},
		{"failed after done ignored", TaskStatusDone, TaskStatusFailed, TaskStatusDone, false},
		{"done after failed ignored", TaskStatusFailed, TaskStatusDone, TaskStatusFailed, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, changed := TransitionTask(tc.current, tc.incoming)
			if changed != tc.changed || got != tc.want {
				t.Fatalf("TransitionTask(%s, %s) = (%s, %v), want (%s, %v)",
					tc.current, tc.incoming, got, changed, tc.want, tc.changed)
			}
		})
	}
}

func TestProgressEventValidate(t *testing.T) {
	valid := ProgressEvent{
		EventID: "evt-1",
		TaskID:  "task-1",
		Status:  TaskStatusInProgress,
	}
	if err := valid.Validate(); err != nil {
		t.Fatalf("expected valid event, got %v", err)
	}

	invalid := []ProgressEvent{
		{TaskID: "t1", Status: TaskStatusDone},
		{EventID: "e1", Status: TaskStatusDone},
		{EventID: "e1", TaskID: "t1", Status: TaskStatusAccepted},
		{EventID: "e1", TaskID: "t1", Status: TaskStatus("bogus")},
	}
	for _, ev := range invalid {
		err := ev.Validate()
		if !errors.Is(err, ErrPoisonMessage) {
			t.Errorf("expected ErrPoisonMessage for %+v, got %v", ev, err)
		}
	}
}
