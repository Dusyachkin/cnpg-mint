package controller

import (
	"context"
	"time"

	cnpgv1 "github.com/cloudnative-pg/api/pkg/api/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	v1alpha1 "github.com/Dusyachkin/cnpg-mint/api/v1alpha1"
	"github.com/Dusyachkin/cnpg-mint/internal/naming"
)

const defaultReaperInterval = time.Minute

// Reaper is a background manager.Runnable that enforces RecoveryRun timeouts and
// garbage-collects orphaned quarantine Clusters and verify Jobs.
type Reaper struct {
	Client    client.Client
	APIReader client.Reader
	Recorder  events.EventRecorder
	Namespace string
	Interval  time.Duration
	Clock     func() time.Time
}

// Start runs the Reaper periodically until ctx is cancelled.
func (r *Reaper) Start(ctx context.Context) error {
	log := logf.FromContext(ctx).WithName("reaper")
	interval := r.Interval
	if interval <= 0 {
		interval = defaultReaperInterval
	}

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	log.Info("Starting Reaper", "interval", interval, "namespace", r.Namespace)

	for {
		select {
		case <-ctx.Done():
			log.Info("Stopping Reaper")
			return nil
		case <-ticker.C:
			if err := r.ReapOnce(ctx); err != nil {
				log.Error(err, "Reaper cycle failed")
			}
		}
	}
}

// ReapOnce performs a single timeout enforcement and orphan cleanup pass.
func (r *Reaper) ReapOnce(ctx context.Context) error {
	now := r.now().UTC()

	var baseOpts []client.ListOption
	if r.Namespace != "" {
		baseOpts = append(baseOpts, client.InNamespace(r.Namespace))
	}

	var runList v1alpha1.RecoveryRunList
	if err := r.Client.List(ctx, &runList, baseOpts...); err != nil {
		return err
	}

	var policyList v1alpha1.RecoveryPolicyList
	if err := r.Client.List(ctx, &policyList, baseOpts...); err != nil {
		return err
	}

	policies := make(map[types.NamespacedName]*v1alpha1.RecoveryPolicy, len(policyList.Items))
	for i := range policyList.Items {
		p := &policyList.Items[i]
		policies[types.NamespacedName{Namespace: p.Namespace, Name: p.Name}] = p
	}

	runs := make(map[types.NamespacedName]*v1alpha1.RecoveryRun, len(runList.Items))
	for i := range runList.Items {
		run := &runList.Items[i]
		runs[types.NamespacedName{Namespace: run.Namespace, Name: run.Name}] = run
	}

	// 1. Enforce timeouts on active (Queued/Restoring/Verifying) RecoveryRuns by transitioning to CleaningUp.
	if err := r.enforceTimeouts(ctx, runList.Items, policies, now); err != nil {
		return err
	}

	// 2. Delete orphaned CNPG Clusters labeled with cnpg-mint.io/run.
	if err := r.deleteOrphanedClusters(ctx, runs, baseOpts, now); err != nil {
		return err
	}

	// 3. Delete orphaned verify Jobs labeled with cnpg-mint.io/run.
	return r.deleteOrphanedJobs(ctx, runs, baseOpts, now)
}

func (r *Reaper) enforceTimeouts(
	ctx context.Context,
	runs []v1alpha1.RecoveryRun,
	policies map[types.NamespacedName]*v1alpha1.RecoveryPolicy,
	now time.Time,
) error {
	log := logf.FromContext(ctx).WithName("reaper")
	for i := range runs {
		run := &runs[i]
		if !run.DeletionTimestamp.IsZero() {
			continue
		}
		if run.Status.Phase != v1alpha1.RecoveryRunPhaseQueued &&
			run.Status.Phase != v1alpha1.RecoveryRunPhaseRestoring &&
			run.Status.Phase != v1alpha1.RecoveryRunPhaseVerifying {
			continue
		}

		var timeouts v1alpha1.TimeoutsSpec
		if p, ok := policies[types.NamespacedName{Namespace: run.Namespace, Name: run.Spec.PolicyRef.Name}]; ok {
			timeouts = p.Spec.Timeouts
		}

		reason := checkRunTimeout(run, timeouts, now)
		if reason == "" {
			continue
		}

		msg := r.enrichTimeoutDiagnostics(ctx, run, reason)

		run.Status.ObservedGeneration = run.Generation
		run.Status.Phase = v1alpha1.RecoveryRunPhaseCleaningUp
		run.Status.TerminalPhase = v1alpha1.RecoveryRunPhaseFailed
		run.Status.PhaseStartedAt = &metav1.Time{Time: now}
		run.Status.Message = naming.TruncateUTF8(msg, maxStatusMsgBytes)
		if err := r.Client.Status().Update(ctx, run); err != nil {
			if !apierrors.IsConflict(err) && !apierrors.IsNotFound(err) {
				return err
			}
			continue
		}
		log.Info("Transitioned timed-out RecoveryRun to CleaningUp", "run", run.Name, "reason", reason)
		recordEvent(r.Recorder, run, nil, corev1.EventTypeWarning, eventReasonRunTimedOut, eventActionTimeout,
			"%s", run.Status.Message)
	}
	return nil
}

func (r *Reaper) enrichTimeoutDiagnostics(ctx context.Context, run *v1alpha1.RecoveryRun, reason string) string {
	switch run.Status.Phase {
	case v1alpha1.RecoveryRunPhaseRestoring:
		clusterPhase, pods := collectFailureDiagnostics(ctx, r.reader(), run.Namespace, run.Status.ClusterName, "")
		return formatFailureDiagnostics(reason, clusterPhase, pods)
	case v1alpha1.RecoveryRunPhaseVerifying:
		var jobName string
		if run.Status.ClusterName != "" {
			jobName = naming.VerifyJobName(run.Status.ClusterName)
		}
		clusterPhase, pods := collectFailureDiagnostics(ctx, r.reader(), run.Namespace, run.Status.ClusterName, jobName)
		return formatFailureDiagnostics(reason, clusterPhase, pods)
	case "", v1alpha1.RecoveryRunPhasePending, v1alpha1.RecoveryRunPhaseQueued,
		v1alpha1.RecoveryRunPhaseCleaningUp, v1alpha1.RecoveryRunPhaseSucceeded,
		v1alpha1.RecoveryRunPhaseDrillOnlySucceeded, v1alpha1.RecoveryRunPhaseFailed:
		return reason
	}
	return reason
}

func (r *Reaper) deleteOrphanedClusters(
	ctx context.Context,
	runs map[types.NamespacedName]*v1alpha1.RecoveryRun,
	baseOpts []client.ListOption,
	now time.Time,
) error {
	log := logf.FromContext(ctx).WithName("reaper")
	clusterOpts := append([]client.ListOption{client.HasLabels{naming.LabelRun}}, baseOpts...)
	var clusters cnpgv1.ClusterList
	if err := r.Client.List(ctx, &clusters, clusterOpts...); err != nil {
		return err
	}
	for i := range clusters.Items {
		cluster := &clusters.Items[i]
		if !cluster.DeletionTimestamp.IsZero() {
			continue
		}
		runName := cluster.Labels[naming.LabelRun]
		orphan, err := r.isOrphan(ctx, runs, cluster.Namespace, runName, now)
		if err != nil {
			return err
		}
		if !orphan {
			continue
		}
		if err := r.Client.Delete(ctx, cluster); err != nil {
			if apierrors.IsNotFound(err) {
				continue
			}
			return err
		}
		log.Info("Deleted orphaned Cluster", "cluster", cluster.Name, "run", runName)
		key := types.NamespacedName{Namespace: cluster.Namespace, Name: runName}
		if run, exists := runs[key]; exists && run.Status.RetainUntil != nil && run.DeletionTimestamp.IsZero() {
			recordEvent(r.Recorder, run, nil, corev1.EventTypeNormal, eventReasonRetentionExpired, eventActionCleanup,
				"Deleted retained quarantine Cluster %s after retention expired at %s",
				cluster.Name, run.Status.RetainUntil.UTC().Format(time.RFC3339))
		}
	}
	return nil
}

func (r *Reaper) deleteOrphanedJobs(
	ctx context.Context,
	runs map[types.NamespacedName]*v1alpha1.RecoveryRun,
	baseOpts []client.ListOption,
	now time.Time,
) error {
	log := logf.FromContext(ctx).WithName("reaper")
	jobOpts := append([]client.ListOption{client.HasLabels{naming.LabelRun}}, baseOpts...)
	var jobs batchv1.JobList
	if err := r.Client.List(ctx, &jobs, jobOpts...); err != nil {
		return err
	}
	for i := range jobs.Items {
		job := &jobs.Items[i]
		if !job.DeletionTimestamp.IsZero() {
			continue
		}
		runName := job.Labels[naming.LabelRun]
		orphan, err := r.isOrphan(ctx, runs, job.Namespace, runName, now)
		if err != nil {
			return err
		}
		if !orphan {
			continue
		}
		if err := r.Client.Delete(ctx, job, client.PropagationPolicy(metav1.DeletePropagationBackground)); err != nil {
			if apierrors.IsNotFound(err) {
				continue
			}
			return err
		}
		log.Info("Deleted orphaned Job", "job", job.Name, "run", runName)
	}
	return nil
}

// isOrphan verifies whether a labeled child resource's RecoveryRun is missing (checked via uncached APIReader)
// or eligible for cleanup (terminal and past any retainUntil window, or deleting), preventing TOCTOU deletion
// of freshly created active RecoveryRuns and preserving retained failed or forensic drill resources.
func (r *Reaper) isOrphan(
	ctx context.Context,
	runs map[types.NamespacedName]*v1alpha1.RecoveryRun,
	namespace, runName string,
	now time.Time,
) (bool, error) {
	if runName == "" {
		return true, nil
	}
	key := types.NamespacedName{Namespace: namespace, Name: runName}
	if run, exists := runs[key]; exists {
		return isRunCleanupEligible(run, now), nil
	}
	var liveRun v1alpha1.RecoveryRun
	if err := r.reader().Get(ctx, key, &liveRun); err != nil {
		if apierrors.IsNotFound(err) {
			return true, nil
		}
		return false, err
	}
	return isRunCleanupEligible(&liveRun, now), nil
}

func (r *Reaper) reader() client.Reader {
	if r.APIReader != nil {
		return r.APIReader
	}
	return r.Client
}

func isRunCleanupEligible(run *v1alpha1.RecoveryRun, now time.Time) bool {
	if !run.Status.Phase.IsTerminal() {
		return false
	}
	if run.DeletionTimestamp.IsZero() && run.Status.RetainUntil != nil && now.Before(run.Status.RetainUntil.Time) {
		return false
	}
	return true
}

func (r *Reaper) now() time.Time {
	if r.Clock != nil {
		return r.Clock()
	}
	return time.Now()
}

func checkRunTimeout(run *v1alpha1.RecoveryRun, timeouts v1alpha1.TimeoutsSpec, now time.Time) string {
	switch run.Status.Phase {
	case v1alpha1.RecoveryRunPhaseQueued:
		if now.Sub(queuedTime(run)) > timeouts.GetQueueTimeout() {
			return queueTimeoutMsg
		}
	case v1alpha1.RecoveryRunPhaseRestoring:
		recoveryStart := recoveryStartTime(run)
		if now.Sub(recoveryStart) > timeouts.GetRecoveryTimeout() {
			return recoveryTimeoutMsg
		}
		if now.Sub(recoveryStart) > timeouts.GetTotalTimeout() {
			return totalTimeoutMsg
		}
	case v1alpha1.RecoveryRunPhaseVerifying:
		if now.Sub(phaseStartTime(run)) > timeouts.GetVerifyTimeout() {
			return verifyTimeoutMsg
		}
		if now.Sub(recoveryStartTime(run)) > timeouts.GetTotalTimeout() {
			return totalTimeoutMsg
		}
	case "", v1alpha1.RecoveryRunPhasePending, v1alpha1.RecoveryRunPhaseCleaningUp,
		v1alpha1.RecoveryRunPhaseSucceeded, v1alpha1.RecoveryRunPhaseDrillOnlySucceeded,
		v1alpha1.RecoveryRunPhaseFailed:
		return ""
	}
	return ""
}
