package controller

import (
	"fmt"

	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/tools/events"

	"github.com/Dusyachkin/cnpg-mint/internal/naming"
)

const (
	maxEventNoteBytes = 1024

	// RecoveryPolicy event reasons.
	eventReasonInvalidSchedule = "InvalidSchedule"
	eventReasonPolicySuspended = "PolicySuspended"
	eventReasonPolicyResumed   = "PolicyResumed"
	eventReasonScheduleSkipped = "ScheduleSkipped"
	eventReasonRunScheduled    = "RunScheduled"

	// RecoveryPolicy event actions.
	eventActionValidateSchedule = "ValidateSchedule"
	eventActionSuspend          = "Suspend"
	eventActionResume           = "Resume"
	eventActionSkipSchedule     = "SkipSchedule"
	eventActionSchedule         = "Schedule"

	// RecoveryRun event reasons.
	eventReasonQueued              = "Queued"
	eventReasonRecoveryStarted     = "RecoveryStarted"
	eventReasonRecoveryCompleted   = "RecoveryCompleted"
	eventReasonVerificationStarted = "VerificationStarted"
	eventReasonRunTimedOut         = "RunTimedOut"
	eventReasonDrillSucceeded      = "DrillSucceeded"
	eventReasonDrillFailed         = "DrillFailed"
	eventReasonRetentionExpired    = "RetentionExpired"

	// RecoveryRun event actions.
	eventActionQueue    = "Queue"
	eventActionRestore  = "Restore"
	eventActionVerify   = "Verify"
	eventActionTimeout  = "Timeout"
	eventActionComplete = "Complete"
	eventActionCleanup  = "Cleanup"
)

// recordEvent emits a sanitized, bounded Kubernetes Event when rec is non-nil.
// Callers must pass strictly sanitized format strings and arguments (never raw PII or Postgres DETAIL).
func recordEvent(
	rec events.EventRecorder,
	regarding, related runtime.Object,
	eventType, reason, action, noteFmt string,
	args ...any,
) {
	if rec == nil || regarding == nil {
		return
	}
	note := fmt.Sprintf(noteFmt, args...)
	note = naming.TruncateUTF8(note, maxEventNoteBytes)
	rec.Eventf(regarding, related, eventType, reason, action, "%s", note)
}
