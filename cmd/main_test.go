package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

const (
	testQuarantineNS   = "cnpg-mint-quarantine"
	errContainSingleNS = "single namespace"
)

type fakeCacheSyncWaiter struct {
	synced bool
	block  bool
}

func (f fakeCacheSyncWaiter) WaitForCacheSync(ctx context.Context) bool {
	if f.block {
		<-ctx.Done()
		return false
	}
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
	t.Run("unset fails", func(t *testing.T) {
		t.Setenv("WATCH_NAMESPACE", "placeholder")
		if err := os.Unsetenv("WATCH_NAMESPACE"); err != nil {
			t.Fatal(err)
		}
		_, err := getWatchNamespace()
		if err == nil {
			t.Fatal("expected error for unset WATCH_NAMESPACE")
		}
		if !strings.Contains(err.Error(), "WATCH_NAMESPACE must be set") {
			t.Fatalf("expected error containing %q, got %q", "WATCH_NAMESPACE must be set", err.Error())
		}
	})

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
	req := httptest.NewRequest(http.MethodGet, "/readyz", nil)

	t.Run("not synced returns error", func(t *testing.T) {
		check := cacheSyncReadyzCheck(fakeCacheSyncWaiter{synced: false})
		if err := check(req); err == nil {
			t.Fatal("expected error when cache is not synced")
		}
	})

	t.Run("blocking unsynced waiter times out promptly", func(t *testing.T) {
		check := cacheSyncReadyzCheck(fakeCacheSyncWaiter{block: true})
		start := time.Now()
		err := check(req)
		elapsed := time.Since(start)
		if err == nil {
			t.Fatal("expected error when cache sync blocks until timeout")
		}
		if elapsed > 500*time.Millisecond {
			t.Fatalf("cacheSyncReadyzCheck took %v, expected bounded ~50ms timeout", elapsed)
		}
	})

	t.Run("synced returns nil", func(t *testing.T) {
		check := cacheSyncReadyzCheck(fakeCacheSyncWaiter{synced: true})
		if err := check(req); err != nil {
			t.Fatalf("unexpected error when cache is synced: %v", err)
		}
	})
}
