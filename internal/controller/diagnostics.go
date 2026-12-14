package controller

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"strings"

	cnpgv1 "github.com/cloudnative-pg/api/pkg/api/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/Dusyachkin/cnpg-mint/internal/naming"
)

// collectFailureDiagnostics gathers best-effort Cluster phase and related Pods for sanitized
// failure diagnostics. Errors are ignored so diagnostics never block failure transitions.
func collectFailureDiagnostics(
	ctx context.Context,
	reader client.Reader,
	namespace, clusterName, jobName string,
) (clusterPhase string, pods []corev1.Pod) {
	if reader == nil {
		return "", nil
	}

	seen := make(map[string]struct{})
	appendUniquePods := func(list []corev1.Pod) {
		for i := range list {
			pod := list[i]
			if _, exists := seen[pod.Name]; exists {
				continue
			}
			seen[pod.Name] = struct{}{}
			pods = append(pods, pod)
		}
	}

	if clusterName != "" {
		var cluster cnpgv1.Cluster
		if err := reader.Get(ctx, types.NamespacedName{Namespace: namespace, Name: clusterName}, &cluster); err == nil {
			clusterPhase = cluster.Status.Phase
		}

		var clusterPods corev1.PodList
		if err := reader.List(ctx, &clusterPods, client.InNamespace(namespace), client.MatchingLabels{
			cnpgClusterLabel: clusterName,
		}); err == nil {
			appendUniquePods(clusterPods.Items)
		}
	}

	if jobName != "" {
		var jobPods corev1.PodList
		if err := reader.List(ctx, &jobPods, client.InNamespace(namespace), client.MatchingLabels{
			jobNameLabel: jobName,
		}); err == nil {
			appendUniquePods(jobPods.Items)
		}
	}

	return clusterPhase, pods
}

// formatFailureDiagnostics appends strictly sanitized Kubernetes state tokens (Cluster phase,
// PodScheduled=False reason, container Waiting.Reason, and non-zero Terminated.Reason+ExitCode)
// to baseMsg. It never reads or includes Waiting.Message, Terminated.Message, Condition.Message,
// or container logs, and safely truncates output to maxStatusMsgBytes.
func formatFailureDiagnostics(baseMsg, clusterPhase string, pods []corev1.Pod) string {
	var details []string
	if clusterPhase != "" {
		details = append(details, "clusterPhase="+clusterPhase)
	}

	if len(pods) > 0 {
		sortedPods := slices.Clone(pods)
		slices.SortFunc(sortedPods, func(a, b corev1.Pod) int {
			return cmp.Compare(a.Name, b.Name)
		})

		podSummaries := make([]string, 0, len(sortedPods))
		for i := range sortedPods {
			if summary := summarizeAbnormalPod(&sortedPods[i]); summary != "" {
				podSummaries = append(podSummaries, summary)
			}
		}
		if len(podSummaries) > 0 {
			details = append(details, "pods="+strings.Join(podSummaries, "; "))
		}
	}

	if len(details) == 0 {
		return naming.TruncateUTF8(baseMsg, maxStatusMsgBytes)
	}
	if baseMsg == "" {
		return naming.TruncateUTF8(strings.Join(details, "; "), maxStatusMsgBytes)
	}
	return naming.TruncateUTF8(fmt.Sprintf("%s (%s)", baseMsg, strings.Join(details, "; ")), maxStatusMsgBytes)
}

func summarizeAbnormalPod(pod *corev1.Pod) string {
	var tokens []string
	for _, cond := range pod.Status.Conditions {
		if cond.Type == corev1.PodScheduled && cond.Status == corev1.ConditionFalse && cond.Reason != "" {
			tokens = append(tokens, cond.Reason)
		}
	}

	tokens = appendContainerDiagnostics(tokens, pod.Status.InitContainerStatuses, "init:")
	tokens = appendContainerDiagnostics(tokens, pod.Status.ContainerStatuses, "")
	if len(tokens) == 0 {
		return ""
	}

	name := pod.Name
	if name == "" {
		name = "pod"
	}
	return fmt.Sprintf("%s[%s]", name, strings.Join(tokens, ","))
}

func appendContainerDiagnostics(tokens []string, statuses []corev1.ContainerStatus, prefix string) []string {
	if len(statuses) == 0 {
		return tokens
	}

	sorted := slices.Clone(statuses)
	slices.SortFunc(sorted, func(a, b corev1.ContainerStatus) int {
		return cmp.Compare(a.Name, b.Name)
	})

	for _, cs := range sorted {
		label := prefix + cs.Name
		if cs.State.Waiting != nil && cs.State.Waiting.Reason != "" {
			if label != "" {
				tokens = append(tokens, fmt.Sprintf("%s=%s", label, cs.State.Waiting.Reason))
			} else {
				tokens = append(tokens, cs.State.Waiting.Reason)
			}
			continue
		}
		if cs.State.Terminated != nil && cs.State.Terminated.ExitCode != 0 {
			reason := cs.State.Terminated.Reason
			if reason == "" {
				reason = "Terminated"
			}
			termToken := fmt.Sprintf("%s(exit=%d)", reason, cs.State.Terminated.ExitCode)
			if label != "" {
				tokens = append(tokens, fmt.Sprintf("%s=%s", label, termToken))
			} else {
				tokens = append(tokens, termToken)
			}
		}
	}
	return tokens
}
