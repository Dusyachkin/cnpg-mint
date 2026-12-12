package naming

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strings"
	"time"
)

const (
	// LabelPolicy identifies the BackupVerificationPolicy that owns a resource.
	LabelPolicy = "cnpg-mint.io/policy"
	// LabelRun identifies the BackupVerificationRun that owns a resource.
	LabelRun = "cnpg-mint.io/run"
	// FinalizerName is the finalizer used by cnpg-mint controllers.
	FinalizerName = "cnpg-mint.io/finalizer"

	cronTimestampLayout = "200601021504"
	maxCronPolicyPrefix = 49
	maxClusterPrefix    = 16
	hashLength          = 8
)

// CronRunName returns a deterministic DNS-1123 label (<= 63 chars) for a
// scheduled BackupVerificationRun: <trunc(policy, 49)>-<YYYYMMDDHHMM> in UTC.
func CronRunName(policyName string, scheduledAt time.Time) string {
	ts := scheduledAt.UTC().Format(cronTimestampLayout)
	prefix := sanitizeAndTruncate(policyName, maxCronPolicyPrefix)
	if prefix == "" {
		return ts
	}
	return fmt.Sprintf("%s-%s", prefix, ts)
}

// ClusterName returns a deterministic DNS-1123 label (<= 35 chars) for an
// ephemeral CNPG Cluster: mint-<trunc(policy, 16)>-<hash8(runName)>.
// Keeping the name short ensures CNPG's derived pod/job names (such as
// <cluster>-1-full-recovery-<5char>) stay within the 63-char DNS-1123 limit.
func ClusterName(policyName, runName string) string {
	sum := sha256.Sum256([]byte(runName))
	hash := hex.EncodeToString(sum[:])[:hashLength]

	prefix := sanitizeAndTruncate(policyName, maxClusterPrefix)
	if prefix == "" {
		return fmt.Sprintf("mint-%s", hash)
	}
	return fmt.Sprintf("mint-%s-%s", prefix, hash)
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
