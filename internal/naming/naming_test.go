package naming

import (
	"regexp"
	"strings"
	"testing"
	"time"
)

var dns1123LabelRe = regexp.MustCompile(`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`)

func assertDNS1123(t *testing.T, name string, maxLen int) {
	t.Helper()
	if len(name) == 0 {
		t.Fatalf("expected non-empty name")
	}
	if len(name) > maxLen {
		t.Errorf("name %q has length %d, want <= %d", name, len(name), maxLen)
	}
	if !dns1123LabelRe.MatchString(name) {
		t.Errorf("name %q is not a valid DNS-1123 label", name)
	}
}

func TestConstants(t *testing.T) {
	if LabelPolicy != "cnpg-mint.io/policy" {
		t.Errorf("LabelPolicy = %q, want %q", LabelPolicy, "cnpg-mint.io/policy")
	}
	if LabelRun != "cnpg-mint.io/run" {
		t.Errorf("LabelRun = %q, want %q", LabelRun, "cnpg-mint.io/run")
	}
	if FinalizerName != "cnpg-mint.io/finalizer" {
		t.Errorf("FinalizerName = %q, want %q", FinalizerName, "cnpg-mint.io/finalizer")
	}
}

func TestCronRunName(t *testing.T) {
	utcTime := time.Date(2026, 12, 10, 23, 55, 42, 0, time.UTC)
	tzPlus3 := time.FixedZone("MSK", 3*3600)
	sameInstantInMSK := utcTime.In(tzPlus3)

	tests := []struct {
		name        string
		policy      string
		scheduledAt time.Time
		want        string
	}{
		{
			name:        "short policy name",
			policy:      "prod-pg",
			scheduledAt: utcTime,
			want:        "prod-pg-202612102355",
		},
		{
			name:        "non-UTC time converted to UTC",
			policy:      "prod-pg",
			scheduledAt: sameInstantInMSK,
			want:        "prod-pg-202612102355",
		},
		{
			name:        "63-char policy name truncated to 49",
			policy:      strings.Repeat("a", 63),
			scheduledAt: utcTime,
			want:        strings.Repeat("a", 49) + "-202612102355",
		},
		{
			name:        "hyphens at truncation boundary trimmed",
			policy:      strings.Repeat("a", 47) + "---" + strings.Repeat("b", 10),
			scheduledAt: utcTime,
			want:        strings.Repeat("a", 47) + "-202612102355",
		},
		{
			name:        "single hyphen at exact boundary trimmed",
			policy:      strings.Repeat("x", 48) + "-suffix",
			scheduledAt: utcTime,
			want:        strings.Repeat("x", 48) + "-202612102355",
		},
		{
			name:        "empty policy falls back to timestamp",
			policy:      "",
			scheduledAt: utcTime,
			want:        "202612102355",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := CronRunName(tt.policy, tt.scheduledAt)
			if got != tt.want {
				t.Errorf("CronRunName(%q, %v) = %q, want %q", tt.policy, tt.scheduledAt, got, tt.want)
			}
			assertDNS1123(t, got, 63)

			// Verify determinism.
			if again := CronRunName(tt.policy, tt.scheduledAt); again != got {
				t.Errorf("non-deterministic result: %q != %q", again, got)
			}
		})
	}
}

func TestClusterName(t *testing.T) {
	tests := []struct {
		name   string
		policy string
		run    string
	}{
		{
			name:   "short policy",
			policy: "prod-db",
			run:    "prod-db-202612102355",
		},
		{
			name:   "63-char policy",
			policy: strings.Repeat("p", 63),
			run:    strings.Repeat("r", 63),
		},
		{
			name:   "hyphen right at 16-char boundary",
			policy: "abcdefghijklmno-pqrstuv",
			run:    "run-1",
		},
		{
			name:   "multiple hyphens at 16-char boundary",
			policy: "abcdefghijklm---pqrstuv",
			run:    "run-2",
		},
		{
			name:   "empty policy",
			policy: "",
			run:    "manual-run",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := ClusterName(tt.policy, tt.run)
			assertDNS1123(t, got, 35)

			if !strings.HasPrefix(got, "mint-") {
				t.Errorf("ClusterName = %q, want prefix 'mint-'", got)
			}
			if strings.Contains(got, "--") {
				t.Errorf("ClusterName = %q, should not contain double hyphen at join boundary", got)
			}

			// Determinism check.
			if again := ClusterName(tt.policy, tt.run); again != got {
				t.Errorf("non-deterministic result: %q != %q", again, got)
			}

			// Verify derived names also stay within limits and remain valid DNS-1123 labels.
			verifyJob := VerifyJobName(got)
			assertDNS1123(t, verifyJob, 42)
			if verifyJob != got+"-verify" {
				t.Errorf("VerifyJobName(%q) = %q, want %q", got, verifyJob, got+"-verify")
			}

			primaryPod := PrimaryPodName(got)
			assertDNS1123(t, primaryPod, 63)
			if primaryPod != got+"-1" {
				t.Errorf("PrimaryPodName(%q) = %q, want %q", got, primaryPod, got+"-1")
			}
		})
	}
}

func TestClusterNameDistinguishesRuns(t *testing.T) {
	c1 := ClusterName("prod-db", "prod-db-202612102355")
	c2 := ClusterName("prod-db", "prod-db-202612102356")
	if c1 == c2 {
		t.Errorf("expected distinct cluster names for different runs, both got %q", c1)
	}
}
