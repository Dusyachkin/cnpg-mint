package main

import (
	"slices"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

const (
	testQuarantineNS = "cnpg-mint-quarantine"
	testNSAlpha      = "ns-a"
	testNSBeta       = "ns-b"
)

func TestParseWatchNamespaces(t *testing.T) {
	tests := []struct {
		name    string
		raw     string
		want    []string
		wantErr bool
	}{
		{
			name: "single namespace",
			raw:  testQuarantineNS,
			want: []string{testQuarantineNS},
		},
		{
			name: "single namespace with surrounding spaces",
			raw:  "  " + testQuarantineNS + "  ",
			want: []string{testQuarantineNS},
		},
		{
			name: "multiple namespaces",
			raw:  testNSAlpha + ", " + testNSBeta + " ,ns-c",
			want: []string{testNSAlpha, testNSBeta, "ns-c"},
		},
		{
			name: "duplicate namespaces deduplicated preserving order",
			raw:  testNSAlpha + ", " + testNSBeta + ", " + testNSAlpha,
			want: []string{testNSAlpha, testNSBeta},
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
			name:    "trailing comma rejected",
			raw:     "ns-a,",
			wantErr: true,
		},
		{
			name:    "leading comma rejected",
			raw:     ",ns-a",
			wantErr: true,
		},
		{
			name:    "empty middle entry rejected",
			raw:     "ns-a, ,ns-b",
			wantErr: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := parseWatchNamespaces(tc.raw)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("parseWatchNamespaces(%q) = %v, want error", tc.raw, got)
				}
				return
			}
			if err != nil {
				t.Fatalf("parseWatchNamespaces(%q) unexpected error: %v", tc.raw, err)
			}
			if !slices.Equal(got, tc.want) {
				t.Fatalf("parseWatchNamespaces(%q) = %v, want %v", tc.raw, got, tc.want)
			}
		})
	}
}

func TestGetWatchNamespaces(t *testing.T) {
	t.Run("unset fails", func(t *testing.T) {
		t.Setenv("WATCH_NAMESPACE", "")
		if _, err := getWatchNamespaces(); err == nil {
			t.Fatal("expected error for empty WATCH_NAMESPACE")
		}
	})

	t.Run("valid multi-namespace succeeds", func(t *testing.T) {
		t.Setenv("WATCH_NAMESPACE", "quarantine-a, quarantine-b")
		got, err := getWatchNamespaces()
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		want := []string{"quarantine-a", "quarantine-b"}
		if !slices.Equal(got, want) {
			t.Fatalf("got %v, want %v", got, want)
		}
	})
}

func TestSetupCacheNamespaces_StripsManagedFields(t *testing.T) {
	opts := setupCacheNamespaces([]string{testNSAlpha, testNSBeta})
	if len(opts.DefaultNamespaces) != 2 {
		t.Fatalf("expected 2 namespaces, got %d", len(opts.DefaultNamespaces))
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
			Namespace: testNSAlpha,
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
