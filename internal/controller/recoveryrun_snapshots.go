package controller

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	cnpgv1 "github.com/cloudnative-pg/api/pkg/api/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	v1alpha1 "github.com/Dusyachkin/cnpg-mint/api/v1alpha1"
	"github.com/Dusyachkin/cnpg-mint/internal/cnpg"
)

const (
	volumeSnapshotAPIVersion = "v1"
	volumeSnapshotListKind   = "VolumeSnapshotList"
	cnpgBackupNameLabel      = "cnpg.io/backupName"
)

var (
	volumeSnapshotGVK = schema.GroupVersionKind{
		Group:   cnpg.VolumeSnapshotAPIGroup,
		Version: volumeSnapshotAPIVersion,
		Kind:    cnpg.VolumeSnapshotKind,
	}
	volumeSnapshotListGVK = schema.GroupVersionKind{
		Group:   cnpg.VolumeSnapshotAPIGroup,
		Version: volumeSnapshotAPIVersion,
		Kind:    volumeSnapshotListKind,
	}

	recoveryTargetTimestampLayouts = []string{
		time.RFC3339Nano,
		time.RFC3339,
		"2006-01-02 15:04:05.999999999Z07:00",
		"2006-01-02 15:04:05Z07:00",
		"2006-01-02 15:04:05.999999999 Z07:00",
		"2006-01-02 15:04:05 Z07:00",
		"2006-01-02 15:04:05.999999999-07:00",
		"2006-01-02 15:04:05-07:00",
		"2006-01-02 15:04:05.999999999 -07:00",
		"2006-01-02 15:04:05 -07:00",
		"2006-01-02 15:04:05.999999999-0700",
		"2006-01-02 15:04:05-0700",
		"2006-01-02 15:04:05.999999999 -0700",
		"2006-01-02 15:04:05 -0700",
		"2006-01-02 15:04:05.999999999-07",
		"2006-01-02 15:04:05-07",
		"2006-01-02 15:04:05.999999999 -07",
		"2006-01-02 15:04:05 -07",
		"2006-01-02 15:04:05.999999999 MST",
		"2006-01-02 15:04:05 MST",
		"2006-01-02 15:04:05.999999999",
		"2006-01-02 15:04:05",
	}
)

type snapshotCandidate struct {
	name             string
	labels           map[string]string
	creationTime     *time.Time
	sortTime         time.Time
	metaCreationTime time.Time
}

type resolvedVolumeInput struct {
	staticName string
	candidates []snapshotCandidate
	isDynamic  bool
}

// resolveVolumeSnapshots resolves static names or dynamic label selectors for CSI VolumeSnapshots
// in run.Namespace via the uncached APIReader without registering any informer Watch.
// When maxCreationTime is non-nil (hybrid CSI snapshot + PITR targetTime / targetTimeOffset),
// storage snapshots (and ungrouped dynamic secondary snapshots) are restricted to snapshots with
// status.creationTime <= *maxCreationTime so CNPG never clones a snapshot newer than the recovery target.
// It returns (resolved, permanentErr, err), distinguishing user/configuration/not-found errors
// (permanentErr == true) from transient Kubernetes API failures (permanentErr == false).
func (r *RecoveryRunReconciler) resolveVolumeSnapshots(
	ctx context.Context,
	run *v1alpha1.RecoveryRun,
	vsSource *v1alpha1.VolumeSnapshotsSource,
	maxCreationTime *time.Time,
) (*v1alpha1.ResolvedVolumeSnapshots, bool, error) {
	if vsSource == nil {
		return nil, false, nil
	}
	if run.Status.VolumeSnapshots != nil && strings.TrimSpace(run.Status.VolumeSnapshots.Storage) != "" {
		return run.Status.VolumeSnapshots, false, nil
	}
	if vsSource.GroupByLabel != "" && strings.TrimSpace(vsSource.GroupByLabel) == "" {
		return nil, true, errors.New("volumeSnapshots groupByLabel must not be blank")
	}

	storageCandidates, permanent, err := r.resolveStorageCandidates(ctx, run.Namespace, vsSource.Storage, maxCreationTime)
	if err != nil {
		return nil, permanent, err
	}

	var walInput *resolvedVolumeInput
	hasDynamicSecondary := false
	if vsSource.WalStorage != nil {
		inp, perm, walErr := r.resolveSecondaryVolumeInput(ctx, run.Namespace, *vsSource.WalStorage, "walStorage")
		if walErr != nil {
			return nil, perm, walErr
		}
		hasDynamicSecondary = hasDynamicSecondary || inp.isDynamic
		walInput = &inp
	}

	tbsNames := slices.Sorted(maps.Keys(vsSource.TablespaceStorage))
	var tbsInputs map[string]resolvedVolumeInput
	if len(tbsNames) > 0 {
		tbsInputs = make(map[string]resolvedVolumeInput, len(tbsNames))
		for _, tbsName := range tbsNames {
			if strings.TrimSpace(tbsName) == "" {
				return nil, true, errors.New("volumeSnapshots tablespaceStorage key must not be empty")
			}
			field := fmt.Sprintf("tablespaceStorage[%q]", tbsName)
			inp, perm, tbsErr := r.resolveSecondaryVolumeInput(ctx, run.Namespace, vsSource.TablespaceStorage[tbsName], field)
			if tbsErr != nil {
				return nil, perm, tbsErr
			}
			hasDynamicSecondary = hasDynamicSecondary || inp.isDynamic
			tbsInputs[tbsName] = inp
		}
	}

	resolved, selectErr := selectConsistentSnapshotSet(
		storageCandidates,
		walInput,
		tbsNames,
		tbsInputs,
		vsSource.GroupByLabel,
		hasDynamicSecondary,
		maxCreationTime,
	)
	if selectErr != nil {
		return nil, true, selectErr
	}

	log := logf.FromContext(ctx)
	log.Info("Resolved CSI VolumeSnapshots", "run", run.Name, "storage", resolved.Storage)
	return resolved, false, nil
}

func (r *RecoveryRunReconciler) resolveStorageCandidates(
	ctx context.Context,
	namespace string,
	ref v1alpha1.VolumeSnapshotRef,
	maxCreationTime *time.Time,
) ([]snapshotCandidate, bool, error) {
	name := strings.TrimSpace(ref.Name)
	hasName := name != ""
	hasSel := ref.Selector != nil
	if hasName == hasSel {
		return nil, true, errors.New("volumeSnapshots storage must specify exactly one of name or selector")
	}

	if hasSel {
		candidates, permanent, err := r.listReadySnapshotCandidates(ctx, namespace, ref.Selector, "storage")
		if err != nil {
			return nil, permanent, err
		}
		if maxCreationTime != nil {
			candidates = filterCandidatesByMaxCreationTime(candidates, *maxCreationTime)
			if len(candidates) == 0 {
				return nil, true, fmt.Errorf(
					"no readyToUse VolumeSnapshot with status.creationTime <= %s matched storage selector",
					maxCreationTime.UTC().Format(time.RFC3339),
				)
			}
			return candidates, false, nil
		}
		if len(candidates) == 0 {
			return nil, true, errors.New("no readyToUse VolumeSnapshot matched storage selector")
		}
		return candidates, false, nil
	}

	u, permanent, err := r.getStaticVolumeSnapshot(ctx, namespace, name)
	if err != nil {
		return nil, permanent, err
	}
	if u == nil {
		return []snapshotCandidate{{name: name}}, false, nil
	}
	cand := toSnapshotCandidate(u)
	if maxCreationTime != nil && cand.creationTime != nil && cand.creationTime.After(*maxCreationTime) {
		return nil, true, fmt.Errorf(
			"VolumeSnapshot %q status.creationTime (%s) is after recovery target time (%s)",
			ref.Name,
			cand.creationTime.UTC().Format(time.RFC3339),
			maxCreationTime.UTC().Format(time.RFC3339),
		)
	}
	return []snapshotCandidate{cand}, false, nil
}

func filterCandidatesByMaxCreationTime(candidates []snapshotCandidate, maxCreationTime time.Time) []snapshotCandidate {
	filtered := make([]snapshotCandidate, 0, len(candidates))
	for _, cand := range candidates {
		if cand.creationTime != nil && !cand.creationTime.After(maxCreationTime) {
			filtered = append(filtered, cand)
		}
	}
	return filtered
}

func parseRecoveryTargetTimestamp(raw string) (time.Time, bool) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return time.Time{}, false
	}
	for _, layout := range recoveryTargetTimestampLayouts {
		if ts, err := time.Parse(layout, s); err == nil {
			return ts.UTC(), true
		}
	}
	return time.Time{}, false
}

func (r *RecoveryRunReconciler) resolveSecondaryVolumeInput(
	ctx context.Context,
	namespace string,
	ref v1alpha1.VolumeSnapshotRef,
	field string,
) (resolvedVolumeInput, bool, error) {
	name := strings.TrimSpace(ref.Name)
	hasName := name != ""
	hasSel := ref.Selector != nil
	if hasName == hasSel {
		return resolvedVolumeInput{}, true, fmt.Errorf("volumeSnapshots %s must specify exactly one of name or selector", field)
	}

	if hasSel {
		candidates, permanent, err := r.listReadySnapshotCandidates(ctx, namespace, ref.Selector, field)
		if err != nil {
			return resolvedVolumeInput{}, permanent, err
		}
		if len(candidates) == 0 {
			return resolvedVolumeInput{}, true, fmt.Errorf("no readyToUse VolumeSnapshot matched %s selector", field)
		}
		return resolvedVolumeInput{candidates: candidates, isDynamic: true}, false, nil
	}

	if _, permanent, err := r.getStaticVolumeSnapshot(ctx, namespace, name); err != nil {
		return resolvedVolumeInput{}, permanent, err
	}
	return resolvedVolumeInput{staticName: name, isDynamic: false}, false, nil
}

func selectConsistentSnapshotSet(
	storageCandidates []snapshotCandidate,
	walInput *resolvedVolumeInput,
	tbsNames []string,
	tbsInputs map[string]resolvedVolumeInput,
	groupByLabel string,
	hasDynamicSecondary bool,
	maxCreationTime *time.Time,
) (*v1alpha1.ResolvedVolumeSnapshots, error) {
	if !hasDynamicSecondary {
		return buildResolvedSnapshots(storageCandidates[0], walInput, tbsNames, tbsInputs, "", "", maxCreationTime)
	}

	for _, storageCand := range storageCandidates {
		groupKey, groupVal, ok := resolveActiveGroupFilter(storageCand, groupByLabel)
		if !ok {
			continue
		}
		resolved, err := buildResolvedSnapshots(storageCand, walInput, tbsNames, tbsInputs, groupKey, groupVal, maxCreationTime)
		if err == nil {
			return resolved, nil
		}
	}
	return nil, errors.New("no consistent readyToUse VolumeSnapshot set matched selectors")
}

func buildResolvedSnapshots(
	storageCand snapshotCandidate,
	walInput *resolvedVolumeInput,
	tbsNames []string,
	tbsInputs map[string]resolvedVolumeInput,
	groupKey, groupVal string,
	maxCreationTime *time.Time,
) (*v1alpha1.ResolvedVolumeSnapshots, error) {
	resolved := &v1alpha1.ResolvedVolumeSnapshots{
		Storage: storageCand.name,
	}
	if storageCand.creationTime != nil && !storageCand.creationTime.IsZero() {
		resolved.CreationTime = &metav1.Time{Time: storageCand.creationTime.UTC()}
	}

	if walInput != nil {
		walName, matched := pickMatchingCandidate(*walInput, groupKey, groupVal, maxCreationTime)
		if !matched {
			return nil, errors.New("no matching walStorage VolumeSnapshot")
		}
		resolved.WalStorage = walName
	}

	if len(tbsNames) > 0 {
		resolved.TablespaceStorage = make(map[string]string, len(tbsNames))
		for _, tbsName := range tbsNames {
			snapName, matched := pickMatchingCandidate(tbsInputs[tbsName], groupKey, groupVal, maxCreationTime)
			if !matched {
				return nil, fmt.Errorf("no matching tablespaceStorage[%q] VolumeSnapshot", tbsName)
			}
			resolved.TablespaceStorage[tbsName] = snapName
		}
	}
	return resolved, nil
}

func resolveActiveGroupFilter(storageCand snapshotCandidate, groupByLabel string) (string, string, bool) {
	if groupByLabel != "" {
		val := storageCand.labels[groupByLabel]
		if val == "" {
			return "", "", false
		}
		return groupByLabel, val, true
	}
	if val := storageCand.labels[cnpgBackupNameLabel]; val != "" {
		return cnpgBackupNameLabel, val, true
	}
	return "", "", true
}

func pickMatchingCandidate(
	inp resolvedVolumeInput,
	groupKey, groupVal string,
	maxCreationTime *time.Time,
) (string, bool) {
	if !inp.isDynamic {
		return inp.staticName, true
	}
	for _, cand := range inp.candidates {
		if groupKey != "" {
			if cand.labels[groupKey] == groupVal {
				return cand.name, true
			}
			continue
		}
		if maxCreationTime != nil && (cand.creationTime == nil || cand.creationTime.After(*maxCreationTime)) {
			continue
		}
		return cand.name, true
	}
	return "", false
}

func (r *RecoveryRunReconciler) getStaticVolumeSnapshot(
	ctx context.Context,
	namespace, name string,
) (*unstructured.Unstructured, bool, error) {
	u := &unstructured.Unstructured{}
	u.SetGroupVersionKind(volumeSnapshotGVK)
	err := r.reader().Get(ctx, types.NamespacedName{Namespace: namespace, Name: name}, u)
	if err == nil {
		return u, false, nil
	}
	if meta.IsNoMatchError(err) {
		return nil, false, nil
	}
	if apierrors.IsNotFound(err) {
		return nil, true, fmt.Errorf("VolumeSnapshot %q not found", name)
	}
	return nil, false, err
}

func (r *RecoveryRunReconciler) listReadySnapshotCandidates(
	ctx context.Context,
	namespace string,
	labelSelector *metav1.LabelSelector,
	field string,
) ([]snapshotCandidate, bool, error) {
	if labelSelector == nil || (len(labelSelector.MatchLabels) == 0 && len(labelSelector.MatchExpressions) == 0) {
		return nil, true, fmt.Errorf("volumeSnapshots %s selector must specify matchLabels or matchExpressions", field)
	}
	sel, err := metav1.LabelSelectorAsSelector(labelSelector)
	if err != nil {
		return nil, true, fmt.Errorf("invalid volumeSnapshots %s selector: %w", field, err)
	}

	uList := &unstructured.UnstructuredList{}
	uList.SetGroupVersionKind(volumeSnapshotListGVK)
	if err := r.reader().List(ctx, uList, client.InNamespace(namespace), client.MatchingLabelsSelector{Selector: sel}); err != nil {
		if meta.IsNoMatchError(err) {
			return nil, true, errors.New("CSI VolumeSnapshot CRD (snapshot.storage.k8s.io/v1) is not installed")
		}
		return nil, false, err
	}

	candidates := make([]snapshotCandidate, 0, len(uList.Items))
	for i := range uList.Items {
		item := &uList.Items[i]
		if !isVolumeSnapshotReadyToUse(item) {
			continue
		}
		candidates = append(candidates, toSnapshotCandidate(item))
	}
	sortSnapshotCandidates(candidates)
	return candidates, false, nil
}

func isVolumeSnapshotReadyToUse(u *unstructured.Unstructured) bool {
	ready, found, err := unstructured.NestedBool(u.Object, "status", "readyToUse")
	return err == nil && found && ready
}

func parseVolumeSnapshotCreationTime(u *unstructured.Unstructured) *time.Time {
	raw, found, err := unstructured.NestedString(u.Object, "status", "creationTime")
	if err != nil || !found || raw == "" {
		return nil
	}
	parsed, parseErr := time.Parse(time.RFC3339Nano, raw)
	if parseErr != nil {
		parsed, parseErr = time.Parse(time.RFC3339, raw)
		if parseErr != nil {
			return nil
		}
	}
	utc := parsed.UTC()
	return &utc
}

func toSnapshotCandidate(u *unstructured.Unstructured) snapshotCandidate {
	ct := parseVolumeSnapshotCreationTime(u)
	metaTS := u.GetCreationTimestamp().UTC()
	sortTS := metaTS
	if ct != nil {
		sortTS = *ct
	}
	return snapshotCandidate{
		name:             u.GetName(),
		labels:           u.GetLabels(),
		creationTime:     ct,
		sortTime:         sortTS,
		metaCreationTime: metaTS,
	}
}

func sortSnapshotCandidates(candidates []snapshotCandidate) {
	slices.SortFunc(candidates, func(a, b snapshotCandidate) int {
		if c := b.sortTime.Compare(a.sortTime); c != 0 {
			return c
		}
		if c := b.metaCreationTime.Compare(a.metaCreationTime); c != 0 {
			return c
		}
		return cmp.Compare(b.name, a.name)
	})
}

// syncVolumeSnapshotsFromExistingCluster synchronizes run.Status.VolumeSnapshots with the concrete
// snapshot names baked into an already-created quarantine Cluster on 409 AlreadyExists so snapshot
// selection never drifts across status-update retries.
func (r *RecoveryRunReconciler) syncVolumeSnapshotsFromExistingCluster(
	ctx context.Context,
	run *v1alpha1.RecoveryRun,
	existing *cnpgv1.Cluster,
) {
	if existing == nil || existing.Spec.Bootstrap == nil || existing.Spec.Bootstrap.Recovery == nil {
		return
	}
	ds := existing.Spec.Bootstrap.Recovery.VolumeSnapshots
	if ds == nil || ds.Storage.Name == "" {
		return
	}

	synced := &v1alpha1.ResolvedVolumeSnapshots{
		Storage: ds.Storage.Name,
	}
	if ds.WalStorage != nil && ds.WalStorage.Name != "" {
		synced.WalStorage = ds.WalStorage.Name
	}
	if len(ds.TablespaceStorage) > 0 {
		synced.TablespaceStorage = make(map[string]string, len(ds.TablespaceStorage))
		for tbsName, ref := range ds.TablespaceStorage {
			if ref.Name != "" {
				synced.TablespaceStorage[tbsName] = ref.Name
			}
		}
	}

	if run.Status.VolumeSnapshots != nil &&
		run.Status.VolumeSnapshots.Storage == synced.Storage &&
		run.Status.VolumeSnapshots.CreationTime != nil &&
		!run.Status.VolumeSnapshots.CreationTime.IsZero() {
		synced.CreationTime = run.Status.VolumeSnapshots.CreationTime.DeepCopy()
	} else if u, _, err := r.getStaticVolumeSnapshot(ctx, run.Namespace, synced.Storage); err == nil && u != nil {
		if ct := parseVolumeSnapshotCreationTime(u); ct != nil {
			synced.CreationTime = &metav1.Time{Time: *ct}
		}
	}

	run.Status.VolumeSnapshots = synced
}
