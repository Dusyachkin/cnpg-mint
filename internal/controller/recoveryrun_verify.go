package controller

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1alpha1 "github.com/Dusyachkin/cnpg-mint/api/v1alpha1"
	"github.com/Dusyachkin/cnpg-mint/internal/naming"
	"github.com/Dusyachkin/cnpg-mint/internal/worker"
)

func (r *RecoveryRunReconciler) readVerifyWorkerResult(
	ctx context.Context,
	namespace, jobName, runName string,
	jobComplete bool,
) (worker.Result, error) {
	var pods corev1.PodList
	if err := r.reader().List(ctx, &pods, client.InNamespace(namespace), client.MatchingLabels{jobNameLabel: jobName}); err != nil {
		return worker.Result{}, err
	}
	if len(pods.Items) == 0 {
		if err := r.reader().List(ctx, &pods, client.InNamespace(namespace), client.MatchingLabels{
			naming.LabelRun:  runName,
			naming.LabelRole: "verify",
		}); err != nil {
			return worker.Result{}, err
		}
	}

	var termMsg string
	for i := range pods.Items {
		pod := &pods.Items[i]
		for _, cs := range pod.Status.ContainerStatuses {
			if cs.State.Terminated == nil || cs.State.Terminated.Message == "" {
				continue
			}
			if cs.Name == verifyContainerName {
				termMsg = cs.State.Terminated.Message
				break
			}
			if termMsg == "" {
				termMsg = cs.State.Terminated.Message
			}
		}
		if termMsg != "" {
			break
		}
	}

	if termMsg != "" {
		var res worker.Result
		if err := json.Unmarshal([]byte(termMsg), &res); err == nil {
			return res, nil
		}
		if jobComplete {
			return worker.Result{
				Passed:           false,
				AmcheckPassed:    false,
				AssertionsPassed: false,
				Message:          "Verification worker wrote invalid JSON termination result",
			}, nil
		}
	}

	if jobComplete {
		return worker.Result{
			Passed:           false,
			AmcheckPassed:    false,
			AssertionsPassed: false,
			Message:          "Verification worker exited without valid JSON termination result",
		}, nil
	}
	return worker.Result{
		Passed:  false,
		Message: genericVerifyFailureMsg,
	}, nil
}

func applyBaseBackupRPOFallback(run *v1alpha1.RecoveryRun, baseBackupTime *time.Time, rpoAnchor time.Time) {
	if run.Status.Drill == nil {
		run.Status.Drill = &v1alpha1.DrillStatus{}
	}
	if run.Status.Drill.RPOSeconds == nil && baseBackupTime != nil && !baseBackupTime.IsZero() {
		bbUTC := baseBackupTime.UTC()
		run.Status.RecoveryPointTime = &metav1.Time{Time: bbUTC}
		rpoSec := max(int64(0), int64(rpoAnchor.Sub(bbUTC).Seconds()))
		run.Status.Drill.RPOSeconds = &rpoSec
		run.Status.Drill.RPOSource = v1alpha1.RPOSourceBaseBackup
	}
}

func applyVolumeSnapshotRPOFallback(run *v1alpha1.RecoveryRun, rpoAnchor time.Time) {
	if run.Status.Drill == nil {
		run.Status.Drill = &v1alpha1.DrillStatus{}
	}
	if run.Status.Drill.RPOSeconds == nil &&
		run.Status.VolumeSnapshots != nil &&
		run.Status.VolumeSnapshots.CreationTime != nil &&
		!run.Status.VolumeSnapshots.CreationTime.IsZero() {
		snapUTC := run.Status.VolumeSnapshots.CreationTime.UTC()
		run.Status.RecoveryPointTime = &metav1.Time{Time: snapUTC}
		rpoSec := max(int64(0), int64(rpoAnchor.Sub(snapUTC).Seconds()))
		run.Status.Drill.RPOSeconds = &rpoSec
		run.Status.Drill.RPOSource = v1alpha1.RPOSourceVolumeSnapshot
	}
}

func formatVerifyMessage(overallPassed bool, workerRes worker.Result, threshPassed bool, threshMsg string) string {
	if overallPassed {
		if workerRes.Message != "" {
			return workerRes.Message
		}
		return "Verification passed"
	}

	var parts []string
	if !workerRes.Passed && workerRes.Message != "" {
		parts = append(parts, workerRes.Message)
	}
	if !threshPassed && threshMsg != "" {
		parts = append(parts, threshMsg)
	}
	if len(parts) == 0 {
		return "Verification failed"
	}
	return strings.Join(parts, "; ")
}

func checkThresholds(
	verify v1alpha1.VerifySpec,
	rtoSeconds int64,
	rpoSeconds *int64,
	rpoLogReadFailed, skipRPOThreshold bool,
) (bool, string) {
	var violations []string
	if verify.RTOThreshold != nil && verify.RTOThreshold.Duration > 0 {
		if time.Duration(rtoSeconds)*time.Second > verify.RTOThreshold.Duration {
			violations = append(violations, fmt.Sprintf("RTO %ds exceeded threshold %s", rtoSeconds, verify.RTOThreshold.Duration))
		}
	}
	if !skipRPOThreshold {
		hasRPOThreshold := verify.RPOThreshold != nil && verify.RPOThreshold.Duration > 0
		if rpoSeconds != nil {
			if hasRPOThreshold && time.Duration(*rpoSeconds)*time.Second > verify.RPOThreshold.Duration {
				violations = append(violations, fmt.Sprintf("RPO %ds exceeded threshold %s", *rpoSeconds, verify.RPOThreshold.Duration))
			}
		} else {
			switch {
			case rpoLogReadFailed && (hasRPOThreshold || verify.RequireRPO):
				violations = append(violations, "RPO could not be verified: failed to read PostgreSQL recovery logs")
			case verify.RequireRPO:
				violations = append(violations, "RPO timestamp required (requireRPO=true), none found in recovery logs")
			}
		}
	}
	if len(violations) > 0 {
		return false, strings.Join(violations, "; ")
	}
	return true, ""
}

func jobCompletionState(job *batchv1.Job) (complete bool, failed bool) {
	for _, cond := range job.Status.Conditions {
		if cond.Type == batchv1.JobComplete && cond.Status == corev1.ConditionTrue {
			complete = true
		}
		if cond.Type == batchv1.JobFailed && cond.Status == corev1.ConditionTrue {
			failed = true
		}
	}
	if job.Status.Succeeded > 0 {
		complete = true
	}
	if job.Status.Failed > 0 {
		failed = true
	}
	return complete, failed
}
