package naming

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"
)

const (
	// LabelPolicy identifies the RecoveryPolicy that owns a resource.
	LabelPolicy = "cnpg-mint.io/policy"
	// LabelRun identifies the RecoveryRun that owns a resource.
	LabelRun = "cnpg-mint.io/run"
	// LabelRole identifies the role of a quarantine workload (e.g. verify).
	LabelRole = "cnpg-mint.io/role"
	// FinalizerName is the finalizer used by cnpg-mint controllers.
	FinalizerName = "cnpg-mint.io/finalizer"

	cronTimestampLayout       = "200601021504"
	maxCronPolicyPrefix       = 49
	maxHashedCronPolicyPrefix = 40
	maxClusterPrefix          = 16
	hashLength                = 8
)

// CronRunName returns a deterministic DNS-1123 label (<= 63 chars) for a
// scheduled RecoveryRun: <policyName>-<YYYYMMDDHHMM> in UTC when policyName
// is already a valid <= 49-char prefix, or <trunc(policy, 40)>-<hash8(policy)>-<YYYYMMDDHHMM>
// (falling back to <hash8(policy)>-<YYYYMMDDHHMM> if the sanitized prefix is empty,
// or <YYYYMMDDHHMM> when policyName is empty).
func CronRunName(policyName string, scheduledAt time.Time) string {
	ts := scheduledAt.UTC().Format(cronTimestampLayout)
	if policyName == "" {
		return ts
	}
	if len(policyName) > maxCronPolicyPrefix || sanitizeAndTruncate(policyName, maxCronPolicyPrefix) != policyName {
		hash := shortHash(policyName)
		prefix := sanitizeAndTruncate(policyName, maxHashedCronPolicyPrefix)
		if prefix == "" {
			return fmt.Sprintf("%s-%s", hash, ts)
		}
		return fmt.Sprintf("%s-%s-%s", prefix, hash, ts)
	}
	return fmt.Sprintf("%s-%s", policyName, ts)
}

// ClusterName returns a deterministic DNS-1123 label (<= 35 chars) for an
// ephemeral CNPG Cluster: mint-<trunc(policy, 16)>-<hash8(runName)>.
// Keeping the name short ensures CNPG's derived pod/job names (such as
// <cluster>-1-full-recovery-<5char>) stay within the 63-char DNS-1123 limit.
func ClusterName(policyName, runName string) string {
	hash := shortHash(runName)

	prefix := sanitizeAndTruncate(policyName, maxClusterPrefix)
	if prefix == "" {
		return fmt.Sprintf("mint-%s", hash)
	}
	return fmt.Sprintf("mint-%s-%s", prefix, hash)
}

// TruncateUTF8 truncates s to at most maxBytes bytes on a valid UTF-8 rune boundary,
// appending "..." when truncation occurs and maxBytes > 3.
func TruncateUTF8(s string, maxBytes int) string {
	if maxBytes <= 0 {
		return ""
	}
	if len(s) <= maxBytes {
		return s
	}
	if maxBytes <= 3 {
		limit := maxBytes
		for limit > 0 && !utf8.RuneStart(s[limit]) {
			limit--
		}
		return s[:limit]
	}
	limit := maxBytes - 3
	for limit > 0 && !utf8.RuneStart(s[limit]) {
		limit--
	}
	return s[:limit] + "..."
}

func shortHash(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])[:hashLength]
}

// VerifyJobName returns the verification Job name for the given cluster (<= 42 chars).
func VerifyJobName(clusterName string) string {
	return fmt.Sprintf("%s-verify", clusterName)
}

// PrimaryPodName returns the primary CNPG instance Pod name for the given cluster.
func PrimaryPodName(clusterName string) string {
	return fmt.Sprintf("%s-1", clusterName)
}

func sanitizeAndTruncate(s string, maxLen int) string {
	s = strings.ToLower(s)
	var b strings.Builder
	b.Grow(len(s))
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '-' {
			b.WriteByte(c)
		} else {
			b.WriteByte('-')
		}
	}
	cleaned := strings.TrimLeft(b.String(), "-")
	if len(cleaned) > maxLen {
		cleaned = cleaned[:maxLen]
	}
	return strings.TrimRight(cleaned, "-")
}
