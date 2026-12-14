package main

import (
	"context"
	"net/http"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

const (
	testQuarantineNS   = "cnpg-mint-quarantine"
	errContainSingleNS = "single namespace"
)

type fakeCacheSyncWaiter struct {
	synced bool
}

func (f fakeCacheSyncWaiter) WaitForCacheSync(context.Context) bool {
	return f.synced
}

func TestParseWatchNamespace(t *testing.T) {
	tests := []struct {
		name           string
		raw            string
		want           string
		wantErr        bool
		wantErrContain string
	}{
		{
			name: "single valid namespace",
			raw:  testQuarantineNS,
			want: testQuarantineNS,
		},
		{
			name: "single valid namespace with surrounding spaces",
			raw:  "  quarantine-a  ",
			want: "quarantine-a",
		},
		{
			name:    "empty string rejected",
			raw:     "",
			wantErr: true,
		},
		{
			name:    "whitespace only rejected",
			raw:     "   ",
			wantErr: true,
		},
		{
			name:           "comma-separated namespaces rejected",
			raw:            "ns-a,ns-b",
			wantErr:        true,
			wantErrContain: errContainSingleNS,
		},
		{
			name:           "trailing comma rejected",
			raw:            "ns-a,",
			wantErr:        true,
			wantErrContain: errContainSingleNS,
		},
		{
			name:           "leading comma rejected",
			raw:            ",ns-a",
			wantErr:        true,
			wantErrContain: errContainSingleNS,
		},
		{
			name:    "uppercase rejected by DNS-1123 check",
			raw:     "UPPER_CASE",
			wantErr: true,
		},
		{
			name:    "slash rejected by DNS-1123 check",
			raw:     "bad/ns",
			wantErr: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := parseWatchNamespace(tc.raw)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("parseWatchNamespace(%q) = %q, want error", tc.raw, got)
				}
				if tc.wantErrContain != "" && !strings.Contains(err.Error(), tc.wantErrContain) {
					t.Fatalf("parseWatchNamespace(%q) error = %q, want containing %q", tc.raw, err.Error(), tc.wantErrContain)
				}
				return
			}
			if err != nil {
				t.Fatalf("parseWatchNamespace(%q) unexpected error: %v", tc.raw, err)
			}
			if got != tc.want {
				t.Fatalf("parseWatchNamespace(%q) = %q, want %q", tc.raw, got, tc.want)
			}
		})
	}
}

func TestGetWatchNamespace(t *testing.T) {
	t.Run("empty fails", func(t *testing.T) {
		t.Setenv("WATCH_NAMESPACE", "")
		if _, err := getWatchNamespace(); err == nil {
			t.Fatal("expected error for empty WATCH_NAMESPACE")
		}
	})

	t.Run("comma-separated fails", func(t *testing.T) {
		t.Setenv("WATCH_NAMESPACE", "quarantine-a,quarantine-b")
		if _, err := getWatchNamespace(); err == nil {
			t.Fatal("expected error for multi-namespace WATCH_NAMESPACE")
		}
	})

	t.Run("valid single namespace succeeds", func(t *testing.T) {
		t.Setenv("WATCH_NAMESPACE", "  quarantine-a  ")
		got, err := getWatchNamespace()
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if got != "quarantine-a" {
			t.Fatalf("got %q, want %q", got, "quarantine-a")
		}
	})
}

func TestSetupCacheNamespace_StripsManagedFields(t *testing.T) {
	opts := setupCacheNamespace(testQuarantineNS)
	if len(opts.DefaultNamespaces) != 1 {
		t.Fatalf("expected 1 namespace, got %d", len(opts.DefaultNamespaces))
	}
	if _, ok := opts.DefaultNamespaces[testQuarantineNS]; !ok {
		t.Fatalf("expected DefaultNamespaces to contain %q, got %v", testQuarantineNS, opts.DefaultNamespaces)
	}
	if _, ok := opts.DefaultNamespaces[""]; ok {
		t.Fatal("DefaultNamespaces must never contain empty cluster-wide key")
	}
	if opts.DefaultTransform == nil {
		t.Fatal("expected DefaultTransform to be set")
	}

	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-pod",
			Namespace: testQuarantineNS,
			ManagedFields: []metav1.ManagedFieldsEntry{
				{Manager: "test-manager"},
			},
		},
	}
	transformed, err := opts.DefaultTransform(pod)
	if err != nil {
		t.Fatalf("DefaultTransform failed: %v", err)
	}
	outPod, ok := transformed.(*corev1.Pod)
	if !ok {
		t.Fatalf("unexpected transformed type %T", transformed)
	}
	if len(outPod.ManagedFields) != 0 {
		t.Fatalf("expected ManagedFields to be stripped, got %v", outPod.ManagedFields)
	}
}

func TestCacheSyncReadyzCheck(t *testing.T) {
	req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, "/readyz", nil)
	if err != nil {
		t.Fatalf("failed to build request: %v", err)
	}

	t.Run("not synced returns error", func(t *testing.T) {
		check := cacheSyncReadyzCheck(fakeCacheSyncWaiter{synced: false})
		if err := check(req); err == nil {
			t.Fatal("expected error when cache is not synced")
		}
	})

	t.Run("synced returns nil", func(t *testing.T) {
		check := cacheSyncReadyzCheck(fakeCacheSyncWaiter{synced: true})
		if err := check(req); err != nil {
			t.Fatalf("unexpected error when cache is synced: %v", err)
		}
	})
}
