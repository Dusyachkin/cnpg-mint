package rpo

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"regexp"
	"strings"
	"time"
)

const (
	initialScannerBufSize = 64 * 1024
	maxScannerBufSize     = 1024 * 1024 // 1 MiB
)

var (
	lastTxMarker           = []byte("last completed transaction was at log time")
	recoveryStoppingMarker = []byte("recovery stopping")

	// Primary pattern emitted by PostgreSQL xlogrecovery.c at the end of archive recovery.
	lastTxRe = regexp.MustCompile(`last completed transaction was at log time\s+([^\r\n]+)`)

	// Fallback pattern emitted by PostgreSQL xlogrecovery.c during PITR.
	recoveryStoppingRe = regexp.MustCompile(`recovery stopping\b.*\btime\s+([^\r\n]+)`)

	pgTimestampLayouts = []string{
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
		time.RFC3339Nano,
		time.RFC3339,
	}
)

type cnpgLogEntry struct {
	Msg    string `json:"msg"`
	Record *struct {
		Message string `json:"message"`
	} `json:"record"`
}

// ParseRecoveryTimestamp parses CNPG postgres container logs (JSON lines with
// record.message, falling back to raw text lines) to extract the last recovered
// transaction timestamp.
//
// It prefers PostgreSQL's "last completed transaction was at log time <TS>"
// message and falls back to PITR "recovery stopping ... time <TS>" messages.
// When multiple matching lines exist, the latest (last in stream) timestamp is
// returned. If no matching lines are found (e.g. a quiet database with no
// transactions after the base backup), it returns (time.Time{}, false, nil).
func ParseRecoveryTimestamp(logs io.Reader) (time.Time, bool, error) {
	if logs == nil {
		return time.Time{}, false, nil
	}

	reader := bufio.NewReaderSize(logs, initialScannerBufSize)
	var overflowBuf []byte

	var (
		primaryTS     time.Time
		primaryFound  bool
		fallbackTS    time.Time
		fallbackFound bool
	)

	for {
		line, nextOverflow, eof, err := readBoundedLine(reader, overflowBuf)
		overflowBuf = nextOverflow
		if err != nil {
			return time.Time{}, false, err
		}
		if len(line) > 0 {
			if ts, isPrimary, ok := matchRecoveryLine(line); ok {
				if isPrimary {
					primaryTS = ts
					primaryFound = true
				} else {
					fallbackTS = ts
					fallbackFound = true
				}
			}
		}
		if eof {
			break
		}
	}

	if primaryFound {
		return primaryTS, true, nil
	}
	if fallbackFound {
		return fallbackTS, true, nil
	}
	return time.Time{}, false, nil
}

func matchRecoveryLine(line []byte) (ts time.Time, isPrimary, ok bool) {
	hasLastTx := bytes.Contains(line, lastTxMarker)
	hasStopping := bytes.Contains(line, recoveryStoppingMarker)
	if !hasLastTx && !hasStopping {
		return time.Time{}, false, false
	}

	msg := extractMessage(line)
	if msg == "" {
		return time.Time{}, false, false
	}

	if hasLastTx {
		if m := lastTxRe.FindStringSubmatch(msg); len(m) == 2 {
			if ts, ok := parsePGTimestamp(m[1]); ok {
				return ts, true, true
			}
		}
	}

	if hasStopping {
		if m := recoveryStoppingRe.FindStringSubmatch(msg); len(m) == 2 {
			if ts, ok := parsePGTimestamp(m[1]); ok {
				return ts, false, true
			}
		}
	}

	return time.Time{}, false, false
}

func readBoundedLine(reader *bufio.Reader, overflowBuf []byte) ([]byte, []byte, bool, error) {
	frag, err := reader.ReadSlice('\n')
	var line []byte
	if errors.Is(err, bufio.ErrBufferFull) {
		overflowBuf = append(overflowBuf[:0], frag...)
		for errors.Is(err, bufio.ErrBufferFull) {
			frag, err = reader.ReadSlice('\n')
			if len(overflowBuf) < maxScannerBufSize {
				remaining := maxScannerBufSize - len(overflowBuf)
				overflowBuf = append(overflowBuf, frag[:min(len(frag), remaining)]...)
			}
		}
		line = overflowBuf
	} else {
		line = frag
	}

	if err != nil && !errors.Is(err, io.EOF) {
		return nil, overflowBuf, false, err
	}

	line = bytes.TrimSuffix(line, []byte("\n"))
	line = bytes.TrimSuffix(line, []byte("\r"))
	return line, overflowBuf, errors.Is(err, io.EOF), nil
}

func extractMessage(line []byte) string {
	var entry cnpgLogEntry
	if err := json.Unmarshal(line, &entry); err == nil {
		if entry.Record != nil && entry.Record.Message != "" {
			return entry.Record.Message
		}
		if entry.Msg != "" {
			return entry.Msg
		}
		return ""
	}
	return string(line)
}

func parsePGTimestamp(raw string) (time.Time, bool) {
	s := strings.TrimSpace(raw)
	for _, layout := range pgTimestampLayouts {
		if ts, err := time.Parse(layout, s); err == nil {
			return ts.UTC(), true
		}
	}
	return time.Time{}, false
}

// ParseBackupLabelTimestamp parses PostgreSQL backup_label / backup_label.old
// control metadata lines to extract the base backup timestamp normalized to UTC.
//
// It prefers "STOP TIME: <timestamp>" when present and valid, falling back to
// "START TIME: <timestamp>". Empty input or missing/unparseable timestamps
// return (time.Time{}, false).
func ParseBackupLabelTimestamp(content string) (time.Time, bool) {
	if content == "" {
		return time.Time{}, false
	}

	var (
		stopTS     time.Time
		stopFound  bool
		startTS    time.Time
		startFound bool
	)

	for rawLine := range strings.SplitSeq(content, "\n") {
		line := strings.TrimSpace(rawLine)
		if line == "" {
			continue
		}
		if rawTS, ok := strings.CutPrefix(line, "STOP TIME:"); ok {
			if ts, ok := parsePGTimestamp(rawTS); ok && !ts.IsZero() {
				stopTS = ts
				stopFound = true
			}
			continue
		}
		if rawTS, ok := strings.CutPrefix(line, "START TIME:"); ok {
			if ts, ok := parsePGTimestamp(rawTS); ok && !ts.IsZero() {
				startTS = ts
				startFound = true
			}
		}
	}

	if stopFound {
		return stopTS, true
	}
	if startFound {
		return startTS, true
	}
	return time.Time{}, false
}
