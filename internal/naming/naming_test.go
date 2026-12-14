package naming

import (
	"regexp"
	"strings"
	"testing"
	"time"
	"unicode/utf8"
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
	if LabelRole != "cnpg-mint.io/role" {
		t.Errorf("LabelRole = %q, want %q", LabelRole, "cnpg-mint.io/role")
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
		wantExact   string
		wantPrefix  string
		wantSuffix  string
		wantHashed  bool
	}{
		{
			name:        "short policy name",
			policy:      "prod-pg",
			scheduledAt: utcTime,
			wantExact:   "prod-pg-202612102355",
		},
		{
			name:        "non-UTC time converted to UTC",
			policy:      "prod-pg",
			scheduledAt: sameInstantInMSK,
			wantExact:   "prod-pg-202612102355",
		},
		{
			name:        "63-char policy name uses hashed prefix",
			policy:      strings.Repeat("a", 63),
			scheduledAt: utcTime,
			wantPrefix:  strings.Repeat("a", 40) + "-",
			wantSuffix:  "-202612102355",
			wantHashed:  true,
		},
		{
			name:        "hyphens at hashed truncation boundary trimmed",
			policy:      strings.Repeat("a", 38) + "---" + strings.Repeat("b", 15),
			scheduledAt: utcTime,
			wantPrefix:  strings.Repeat("a", 38) + "-",
			wantSuffix:  "-202612102355",
			wantHashed:  true,
		},
		{
			name:        "single hyphen at exact 40-char boundary trimmed",
			policy:      strings.Repeat("x", 39) + "-suffix-long-enough",
			scheduledAt: utcTime,
			wantPrefix:  strings.Repeat("x", 39) + "-",
			wantSuffix:  "-202612102355",
			wantHashed:  true,
		},
		{
			name:        "sanitization-altered short policy uses hashed prefix",
			policy:      "Prod_DB",
			scheduledAt: utcTime,
			wantPrefix:  "prod-db-",
			wantSuffix:  "-202612102355",
			wantHashed:  true,
		},
		{
			name:        "only hyphens non-empty policy falls back to hash and timestamp",
			policy:      "---",
			scheduledAt: utcTime,
			wantSuffix:  "-202612102355",
			wantHashed:  true,
		},
		{
			name:        "empty policy falls back to timestamp",
			policy:      "",
			scheduledAt: utcTime,
			wantExact:   "202612102355",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := CronRunName(tt.policy, tt.scheduledAt)
			if tt.wantExact != "" && got != tt.wantExact {
				t.Errorf("CronRunName(%q, %v) = %q, want %q", tt.policy, tt.scheduledAt, got, tt.wantExact)
			}
			if tt.wantPrefix != "" && !strings.HasPrefix(got, tt.wantPrefix) {
				t.Errorf("CronRunName(%q, %v) = %q, want prefix %q", tt.policy, tt.scheduledAt, got, tt.wantPrefix)
			}
			if tt.wantSuffix != "" && !strings.HasSuffix(got, tt.wantSuffix) {
				t.Errorf("CronRunName(%q, %v) = %q, want suffix %q", tt.policy, tt.scheduledAt, got, tt.wantSuffix)
			}
			if tt.wantHashed {
				middle := strings.TrimSuffix(strings.TrimPrefix(got, tt.wantPrefix), tt.wantSuffix)
				if len(middle) != hashLength {
					t.Errorf("CronRunName(%q, %v) = %q, hash segment %q len = %d, want %d", tt.policy, tt.scheduledAt, got, middle, len(middle), hashLength)
				}
			}
			if strings.Contains(got, "--") {
				t.Errorf("CronRunName(%q, %v) = %q, must not contain '--'", tt.policy, tt.scheduledAt, got)
			}
			assertDNS1123(t, got, 63)

			// Verify determinism.
			if again := CronRunName(tt.policy, tt.scheduledAt); again != got {
				t.Errorf("non-deterministic result: %q != %q", again, got)
			}
		})
	}
}

func TestCronRunNameDistinguishesLongSharedPrefix(t *testing.T) {
	ts := time.Date(2026, 12, 10, 23, 55, 0, 0, time.UTC)

	p1 := strings.Repeat("a", 55) + "-orders"
	p2 := strings.Repeat("a", 55) + "-ledger"
	n1 := CronRunName(p1, ts)
	n2 := CronRunName(p2, ts)
	if n1 == n2 {
		t.Errorf("expected distinct run names for long shared prefixes, both got %q", n1)
	}
	assertDNS1123(t, n1, 63)
	assertDNS1123(t, n2, 63)
	if strings.Contains(n1, "--") || strings.Contains(n2, "--") {
		t.Errorf("unexpected '--' in run names: %q, %q", n1, n2)
	}

	h1 := strings.Repeat("b", 39) + "-" + strings.Repeat("c", 20)
	h2 := strings.Repeat("b", 39) + "-" + strings.Repeat("d", 20)
	hn1 := CronRunName(h1, ts)
	hn2 := CronRunName(h2, ts)
	if hn1 == hn2 {
		t.Errorf("expected distinct run names for hyphen-boundary shared prefixes, both got %q", hn1)
	}
	assertDNS1123(t, hn1, 63)
	assertDNS1123(t, hn2, 63)
	if strings.Contains(hn1, "--") || strings.Contains(hn2, "--") {
		t.Errorf("unexpected '--' in hyphen-boundary run names: %q, %q", hn1, hn2)
	}
}

func TestTruncateUTF8(t *testing.T) {
	if got := TruncateUTF8("short", 10); got != "short" {
		t.Errorf("TruncateUTF8(short, 10) = %q, want %q", got, "short")
	}

	got := TruncateUTF8("hello-мир-world", 11)
	if len(got) > 11 || !utf8.ValidString(got) || !strings.HasSuffix(got, "...") {
		t.Errorf("TruncateUTF8 multibyte = %q (len=%d, valid=%v)", got, len(got), utf8.ValidString(got))
	}

	if got := TruncateUTF8("abcdef", 3); got != "abc" {
		t.Errorf("TruncateUTF8(abcdef, 3) = %q, want %q", got, "abc")
	}
	if got := TruncateUTF8("abcdef", 0); got != "" {
		t.Errorf("TruncateUTF8(abcdef, 0) = %q, want %q", got, "")
	}
	if got := TruncateUTF8("мир", 3); len(got) > 3 || !utf8.ValidString(got) {
		t.Errorf("TruncateUTF8(мир, 3) = %q (len=%d, valid=%v)", got, len(got), utf8.ValidString(got))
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
