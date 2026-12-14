package rpo

import (
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"
	"testing/iotest"
	"time"
)

func TestParseRecoveryTimestamp(t *testing.T) {
	tests := []struct {
		name      string
		logs      string
		wantTS    time.Time
		wantFound bool
	}{
		{
			name: "CNPG JSON log with last completed transaction",
			logs: strings.Join([]string{
				`{"level":"info","ts":"2026-12-10T23:59:00Z","logger":"postgres","msg":"record","record":{"log_time":"2026-12-10 23:59:00.000 UTC","message":"starting archive recovery"}}`,
				`{"level":"info","ts":"2026-12-10T23:59:11Z","logger":"postgres","msg":"record","record":{"log_time":"2026-12-10 23:59:11.000 UTC","message":"last completed transaction was at log time 2026-12-10 23:59:10.123456+00"}}`,
				`{"level":"info","ts":"2026-12-10T23:59:12Z","logger":"postgres","msg":"record","record":{"log_time":"2026-12-10 23:59:12.000 UTC","message":"database system is ready to accept connections"}}`,
			}, "\n"),
			wantTS:    time.Date(2026, 12, 10, 23, 59, 10, 123456000, time.UTC),
			wantFound: true,
		},
		{
			name: "multiple matching lines returns the last one",
			logs: strings.Join([]string{
				`{"level":"info","ts":"2026-12-10T23:50:00Z","logger":"postgres","msg":"record","record":{"message":"last completed transaction was at log time 2026-12-10 23:49:00.000000+00"}}`,
				`{"level":"info","ts":"2026-12-10T23:59:11Z","logger":"postgres","msg":"record","record":{"message":"last completed transaction was at log time 2026-12-10 23:59:10.654321+00"}}`,
			}, "\n"),
			wantTS:    time.Date(2026, 12, 10, 23, 59, 10, 654321000, time.UTC),
			wantFound: true,
		},
		{
			name: "PITR fallback recovery stopping before commit",
			logs: strings.Join([]string{
				`{"level":"info","ts":"2026-12-10T23:55:13Z","logger":"postgres","msg":"record","record":{"message":"recovery stopping before commit of transaction 1234, time 2026-12-10 23:55:12.123456+00"}}`,
			}, "\n"),
			wantTS:    time.Date(2026, 12, 10, 23, 55, 12, 123456000, time.UTC),
			wantFound: true,
		},
		{
			name: "PITR fallback recovery stopping at restore point",
			logs: strings.Join([]string{
				`{"level":"info","ts":"2026-12-10T23:56:00Z","logger":"postgres","msg":"record","record":{"message":"recovery stopping at restore point \"before_deploy\", time 2026-12-10 23:55:59.5-07:00"}}`,
			}, "\n"),
			wantTS:    time.Date(2026, 12, 11, 6, 55, 59, 500000000, time.UTC),
			wantFound: true,
		},
		{
			name: "primary pattern preferred over PITR fallback",
			logs: strings.Join([]string{
				`{"level":"info","ts":"2026-12-10T23:55:13Z","logger":"postgres","msg":"record","record":{"message":"recovery stopping before commit of transaction 1234, time 2026-12-10 23:55:12.123456+00"}}`,
				`{"level":"info","ts":"2026-12-10T23:55:14Z","logger":"postgres","msg":"record","record":{"message":"last completed transaction was at log time 2026-12-10 23:55:11.000000+00"}}`,
			}, "\n"),
			wantTS:    time.Date(2026, 12, 10, 23, 55, 11, 0, time.UTC),
			wantFound: true,
		},
		{
			name: "quiet database without recovery timestamp returns not found",
			logs: strings.Join([]string{
				`{"level":"info","ts":"2026-12-10T23:59:00Z","logger":"postgres","msg":"record","record":{"message":"starting archive recovery"}}`,
				`{"level":"info","ts":"2026-12-10T23:59:01Z","logger":"postgres","msg":"record","record":{"message":"archive recovery complete"}}`,
				`{"level":"info","ts":"2026-12-10T23:59:02Z","logger":"postgres","msg":"record","record":{"message":"database system is ready to accept connections"}}`,
			}, "\n"),
			wantFound: false,
		},
		{
			name:      "empty logs returns not found without error",
			logs:      "",
			wantFound: false,
		},
		{
			name: "malformed JSON lines skipped and raw text fallback works",
			logs: strings.Join([]string{
				`{not valid json at all`,
				`2026-12-10 23:59:11.000 UTC [42] LOG:  last completed transaction was at log time 2026-12-10 23:58:00.123456 UTC`,
				`{"truncated": `,
			}, "\n"),
			wantTS:    time.Date(2026, 12, 10, 23, 58, 0, 123456000, time.UTC),
			wantFound: true,
		},
		{
			name:      "timestamp without fractional seconds and negative offset",
			logs:      `{"level":"info","msg":"record","record":{"message":"last completed transaction was at log time 2026-12-10 16:30:05-07"}}`,
			wantTS:    time.Date(2026, 12, 10, 23, 30, 5, 0, time.UTC),
			wantFound: true,
		},
		{
			name:      "timestamp in RFC3339Nano format",
			logs:      `{"level":"info","msg":"record","record":{"message":"last completed transaction was at log time 2026-12-10T23:59:10.123456789Z"}}`,
			wantTS:    time.Date(2026, 12, 10, 23, 59, 10, 123456789, time.UTC),
			wantFound: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			gotTS, found, err := ParseRecoveryTimestamp(strings.NewReader(tt.logs))
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if found != tt.wantFound {
				t.Fatalf("found = %v, want %v (ts=%v)", found, tt.wantFound, gotTS)
			}
			if tt.wantFound && !gotTS.Equal(tt.wantTS) {
				t.Errorf("ts = %v, want %v", gotTS, tt.wantTS)
			}
		})
	}
}

func TestParseRecoveryTimestampLargeJSONLine(t *testing.T) {
	// Ensure lines larger than the default 64 KiB bufio.Scanner limit (up to 1 MiB) are handled.
	padding := strings.Repeat("x", 256*1024)
	largeLine := fmt.Sprintf(
		`{"level":"info","padding":"%s","record":{"message":"last completed transaction was at log time 2026-12-10 23:59:10.123456+00"}}`,
		padding,
	)

	ts, found, err := ParseRecoveryTimestamp(strings.NewReader(largeLine))
	if err != nil {
		t.Fatalf("unexpected error on large line: %v", err)
	}
	if !found {
		t.Fatalf("expected timestamp to be found on large line")
	}
	want := time.Date(2026, 12, 10, 23, 59, 10, 123456000, time.UTC)
	if !ts.Equal(want) {
		t.Errorf("ts = %v, want %v", ts, want)
	}
}

func TestParseRecoveryTimestampOversizedLineDoesNotAbort(t *testing.T) {
	// Ensure a single >1 MiB line without markers is drained without aborting subsequent lines.
	oversizedPadding := strings.Repeat("x", (3*1024*1024)/2) // 1.5 MiB > maxScannerBufSize
	logs := fmt.Sprintf(
		`{"level":"info","padding":"%s","record":{"message":"huge payload without marker"}}`+"\n"+
			`{"level":"info","ts":"2026-12-10T23:59:11Z","logger":"postgres","msg":"record","record":{"message":"last completed transaction was at log time 2026-12-10 23:59:10.123456+00"}}`+"\n",
		oversizedPadding,
	)

	ts, found, err := ParseRecoveryTimestamp(strings.NewReader(logs))
	if err != nil {
		t.Fatalf("unexpected error on oversized line: %v", err)
	}
	if !found {
		t.Fatalf("expected timestamp to be found after oversized line")
	}
	want := time.Date(2026, 12, 10, 23, 59, 10, 123456000, time.UTC)
	if !ts.Equal(want) {
		t.Errorf("ts = %v, want %v", ts, want)
	}
}

func TestParseRecoveryTimestampNilReader(t *testing.T) {
	ts, found, err := ParseRecoveryTimestamp(nil)
	if err != nil || found || !ts.IsZero() {
		t.Fatalf("ParseRecoveryTimestamp(nil) = (%v, %v, %v), want (zero, false, nil)", ts, found, err)
	}
}

func TestParseRecoveryTimestampReaderError(t *testing.T) {
	readBoom := errors.New("stream read failed")
	r := io.MultiReader(
		strings.NewReader(strings.Repeat("a", maxScannerBufSize+1024)),
		iotest.ErrReader(readBoom),
	)
	_, found, err := ParseRecoveryTimestamp(r)
	if !errors.Is(err, readBoom) {
		t.Fatalf("err = %v, want %v (found=%v)", err, readBoom, found)
	}
}

func TestParseRecoveryTimestampNoisyRecoveryLog(t *testing.T) {
	var b strings.Builder
	for i := range 2000 {
		fmt.Fprintf(&b, `{"level":"info","ts":"2026-12-10T23:50:00Z","logger":"wal-restore","msg":"restored WAL file","file":"00000001000000010000%04d"}`+"\n", i)
	}
	b.WriteString(`{"level":"info","ts":"2026-12-10T23:59:11Z","logger":"postgres","msg":"record","record":{"message":"last completed transaction was at log time 2026-12-10 23:59:10.123456+00"}}` + "\n")
	b.WriteString(`{"level":"info","ts":"2026-12-10T23:59:12Z","logger":"postgres","msg":"record","record":{"message":"database system is ready to accept connections"}}` + "\n")

	ts, found, err := ParseRecoveryTimestamp(strings.NewReader(b.String()))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !found {
		t.Fatal("expected timestamp to be found in noisy recovery log")
	}
	want := time.Date(2026, 12, 10, 23, 59, 10, 123456000, time.UTC)
	if !ts.Equal(want) {
		t.Errorf("ts = %v, want %v", ts, want)
	}
}

func BenchmarkParseRecoveryTimestampNoisyLog(b *testing.B) {
	var sb strings.Builder
	for i := range 5000 {
		fmt.Fprintf(&sb, `{"level":"info","ts":"2026-12-10T23:50:00Z","logger":"wal-restore","msg":"restored WAL file","file":"00000001000000010000%04d"}`+"\n", i)
	}
	sb.WriteString(`{"level":"info","ts":"2026-12-10T23:59:11Z","logger":"postgres","msg":"record","record":{"message":"last completed transaction was at log time 2026-12-10 23:59:10.123456+00"}}` + "\n")
	payload := sb.String()

	b.ResetTimer()
	b.ReportAllocs()
	for b.Loop() {
		_, found, err := ParseRecoveryTimestamp(strings.NewReader(payload))
		if err != nil || !found {
			b.Fatalf("unexpected result: found=%v err=%v", found, err)
		}
	}
}
