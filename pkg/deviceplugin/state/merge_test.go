package state

import (
	"testing"
	"time"

	"github.com/sangfor/maas/pkg/api"
)

func TestShouldAcceptSwitchStatus(t *testing.T) {
	now := time.Now().UTC()
	t1 := api.SwitchStatus{TaskID: "t1", NodeName: "n1", Phase: api.PhaseVerifying, UpdatedAt: now}
	if !ShouldAcceptSwitchStatus(api.SwitchStatus{}, false, t1) {
		t.Fatal("expected first status to be accepted")
	}
	// Reject different task while current task is active
	t2 := api.SwitchStatus{TaskID: "t2", NodeName: "n1", Phase: api.PhasePending, UpdatedAt: now.Add(time.Second)}
	if ShouldAcceptSwitchStatus(t1, true, t2) {
		t.Fatal("expected different task to be rejected while current task is active")
	}
	// Accept terminal update for same task
	t1Done := api.SwitchStatus{TaskID: "t1", NodeName: "n1", Phase: api.PhaseSucceeded, UpdatedAt: now.Add(2 * time.Second)}
	if !ShouldAcceptSwitchStatus(t1, true, t1Done) {
		t.Fatal("expected terminal update for same task to be accepted")
	}
	// Reject non-terminal regression for same task
	if ShouldAcceptSwitchStatus(t1Done, true, t1) {
		t.Fatal("expected non-terminal regression to be rejected")
	}
	// Accept newer task after previous task is terminal
	t3 := api.SwitchStatus{TaskID: "t3", NodeName: "n1", Phase: api.PhasePending, UpdatedAt: now.Add(3 * time.Second)}
	if !ShouldAcceptSwitchStatus(t1Done, true, t3) {
		t.Fatal("expected newer task after terminal task to be accepted")
	}
	// Reject older task after terminal task
	tOld := api.SwitchStatus{TaskID: "t0", NodeName: "n1", Phase: api.PhaseFailed, UpdatedAt: now.Add(-time.Second)}
	if ShouldAcceptSwitchStatus(t1Done, true, tOld) {
		t.Fatal("expected older task to be rejected")
	}
}

func TestShouldAcceptBootstrapStatus(t *testing.T) {
	now := time.Now().UTC()
	s1 := api.PassthroughBootstrapStatus{
		InstanceID: "inst-a",
		Sequence:   2,
		Phase:      api.PassthroughPhaseReady,
		UpdatedAt:  now,
	}
	// Same instance lower/equal sequence rejected
	if ShouldAcceptBootstrapStatus(s1, true, api.PassthroughBootstrapStatus{
		InstanceID: "inst-a", Sequence: 2, Phase: api.PassthroughPhaseInstalling, UpdatedAt: now.Add(time.Second),
	}) {
		t.Fatal("expected same instance equal sequence to be rejected")
	}
	// Same instance higher sequence accepted
	if !ShouldAcceptBootstrapStatus(s1, true, api.PassthroughBootstrapStatus{
		InstanceID: "inst-a", Sequence: 3, Phase: api.PassthroughPhaseReady, UpdatedAt: now,
	}) {
		t.Fatal("expected same instance higher sequence to be accepted")
	}
	// Different instance settled -> non-settled with same timestamp rejected
	if ShouldAcceptBootstrapStatus(s1, true, api.PassthroughBootstrapStatus{
		InstanceID: "inst-b", Sequence: 1, Phase: api.PassthroughPhaseInstalling, UpdatedAt: now,
	}) {
		t.Fatal("expected settled regression from another instance at same timestamp to be rejected")
	}
	// Different instance newer timestamp accepted
	if !ShouldAcceptBootstrapStatus(s1, true, api.PassthroughBootstrapStatus{
		InstanceID: "inst-b", Sequence: 1, Phase: api.PassthroughPhaseReady, UpdatedAt: now.Add(time.Second),
	}) {
		t.Fatal("expected newer timestamp from new instance to be accepted")
	}
}
