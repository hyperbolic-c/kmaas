package state

import (
	"github.com/sangfor/maas/pkg/api"
)

// ShouldAcceptSwitchStatus determines whether an incoming node GPU switch status update
// should replace prev, guarding against stale, out-of-order, or regressing callbacks:
//   - Reject callbacks from an older task whose timestamp predates prev, or from a different task
//     while prev is still active (non-terminal).
//   - For the same TaskID, never regress a terminal phase back to a non-terminal phase,
//     and ignore strictly older UpdatedAt timestamps.
func ShouldAcceptSwitchStatus(prev api.SwitchStatus, hasPrev bool, next api.SwitchStatus) bool {
	if !hasPrev {
		return true
	}
	if prev.TaskID != "" && next.TaskID != "" && prev.TaskID != next.TaskID {
		if !prev.Phase.IsTerminal() || (!next.UpdatedAt.IsZero() && !prev.UpdatedAt.IsZero() && next.UpdatedAt.Before(prev.UpdatedAt)) {
			return false
		}
	}
	if prev.TaskID == next.TaskID {
		if prev.Phase.IsTerminal() && !next.Phase.IsTerminal() {
			return false
		}
		if !next.UpdatedAt.IsZero() && !prev.UpdatedAt.IsZero() && next.UpdatedAt.Before(prev.UpdatedAt) {
			return false
		}
	}
	return true
}

// ShouldAcceptDispatchedSwitchStatus guards initial Pending dispatch/submission writes so they
// never overwrite an already-progressed status for the same TaskID.
func ShouldAcceptDispatchedSwitchStatus(prev api.SwitchStatus, hasPrev bool, next api.SwitchStatus) bool {
	if !hasPrev {
		return true
	}
	if prev.TaskID == next.TaskID && prev.Phase != api.PhasePending && next.Phase == api.PhasePending {
		return false
	}
	return true
}

// ShouldAcceptBootstrapStatus guards cluster passthrough bootstrap status against stale,
// out-of-order, missing-timestamp, or equal-timestamp regression updates.
func ShouldAcceptBootstrapStatus(prev api.PassthroughBootstrapStatus, hasPrev bool, next api.PassthroughBootstrapStatus) bool {
	if !hasPrev {
		return true
	}
	// 1. Same manager instance: strict monotonic sequence ordering independent of wall clock.
	if prev.InstanceID != "" && next.InstanceID != "" && prev.InstanceID == next.InstanceID {
		return next.Sequence > prev.Sequence
	}
	// 2. Different or legacy instance: never let a missing-timestamp update overwrite a timestamped record.
	if next.UpdatedAt.IsZero() && !prev.UpdatedAt.IsZero() {
		return false
	}
	// 3. Reject strictly older timestamps.
	if !next.UpdatedAt.IsZero() && !prev.UpdatedAt.IsZero() && next.UpdatedAt.Before(prev.UpdatedAt) {
		return false
	}
	// 4. On equal timestamps, never regress a settled phase back to non-settled, and require strictly newer sequence.
	if !next.UpdatedAt.IsZero() && !prev.UpdatedAt.IsZero() && next.UpdatedAt.Equal(prev.UpdatedAt) {
		if prev.Phase.IsSettled() && !next.Phase.IsSettled() {
			return false
		}
		if next.Sequence <= prev.Sequence {
			return false
		}
	}
	// 5. Reject stale non-settled update from a different instance if an already-settled record is >= incoming timestamp.
	if prev.Phase.IsSettled() && !next.Phase.IsSettled() &&
		prev.InstanceID != "" && next.InstanceID != "" && prev.InstanceID != next.InstanceID &&
		!prev.UpdatedAt.IsZero() && (next.UpdatedAt.IsZero() || !next.UpdatedAt.After(prev.UpdatedAt)) {
		return false
	}
	return true
}

// ShouldAcceptUpgradeStatus guards cluster plugin upgrade status against out-of-order timestamps.
func ShouldAcceptUpgradeStatus(prev api.PluginUpgradeStatus, hasPrev bool, next api.PluginUpgradeStatus) bool {
	if !hasPrev {
		return true
	}
	if !next.UpdatedAt.IsZero() && !prev.UpdatedAt.IsZero() && next.UpdatedAt.Before(prev.UpdatedAt) {
		return false
	}
	return true
}

// ShouldAcceptNodeDeviceStackStatus guards node device-stack status against stale timestamps or regressions.
func ShouldAcceptNodeDeviceStackStatus(prev api.NodeDeviceStackStatus, hasPrev bool, next api.NodeDeviceStackStatus) bool {
	if !hasPrev {
		return true
	}
	if !next.UpdatedAt.IsZero() && !prev.UpdatedAt.IsZero() && next.UpdatedAt.Before(prev.UpdatedAt) {
		return false
	}
	return true
}
