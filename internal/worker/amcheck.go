package worker

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os/exec"
	"regexp"
	"strings"
	"time"
	"unicode"

	v1alpha1 "github.com/Dusyachkin/cnpg-mint/api/v1alpha1"
	"github.com/Dusyachkin/cnpg-mint/internal/naming"
)

const (
	maxAmcheckCaptureBytes   = 64 * 1024
	maxReportedRelations     = 5
	maxRelationNameBytes     = 128
	amcheckRelationPatternRe = `^(btree index|gin index|heap table) "([^"\r\n]+)"`
)

var amcheckRelationRegexp = regexp.MustCompile(amcheckRelationPatternRe)

// limitedBuffer captures at most limit bytes to prevent unbounded memory growth.
type limitedBuffer struct {
	buf   bytes.Buffer
	limit int
}

func (b *limitedBuffer) Write(p []byte) (int, error) {
	origLen := len(p)
	if b.buf.Len() < b.limit {
		remaining := b.limit - b.buf.Len()
		if len(p) > remaining {
			p = p[:remaining]
		}
		_, _ = b.buf.Write(p)
	}
	return origLen, nil
}

func (b *limitedBuffer) Bytes() []byte {
	return b.buf.Bytes()
}

// DefaultAmcheckExec executes pg_amcheck while capturing bounded stdout and stderr
// (up to 64 KiB combined) so relation corruption headers emitted on stdout can be
// parsed into sanitized diagnostics without unbounded memory usage.
func DefaultAmcheckExec(ctx context.Context, name string, args ...string) ([]byte, int, error) {
	cmd := exec.CommandContext(ctx, name, args...)
	out := &limitedBuffer{limit: maxAmcheckCaptureBytes}
	cmd.Stdout = out
	cmd.Stderr = out

	err := cmd.Run()
	if err == nil {
		return out.Bytes(), 0, nil
	}
	if exitErr, ok := errors.AsType[*exec.ExitError](err); ok {
		return out.Bytes(), exitErr.ExitCode(), err
	}
	return out.Bytes(), -1, err
}

func (r *Runner) runAmcheck(ctx context.Context) (*int64, string) {
	mode := r.Config.Amcheck.Mode
	if mode == "" {
		mode = v1alpha1.AmcheckModeBtree
	}
	if mode == v1alpha1.AmcheckModeNone {
		r.logger().Info("Skipping pg_amcheck verification", "mode", string(mode))
		return nil, ""
	}
	if mode != v1alpha1.AmcheckModeBtree && mode != v1alpha1.AmcheckModeHeapAllIndexed {
		msg := fmt.Sprintf("invalid amcheck mode %q", sanitizeShortText(string(mode), 32))
		r.logger().Error("Rejected invalid pg_amcheck mode", "mode", sanitizeShortText(string(mode), 32))
		return nil, msg
	}

	args, argErr := buildAmcheckArgs(r.Config.Amcheck, mode)
	if argErr != nil {
		msg := fmt.Sprintf("invalid amcheck filter: %s", sanitizeShortText(argErr.Error(), maxGeneralErrBytes))
		r.logger().Error("Rejected invalid pg_amcheck filter", "error", msg)
		return nil, msg
	}

	execFn := r.amcheckExec()
	r.logger().Info("Starting pg_amcheck verification",
		"mode", string(mode),
		"jobs", effectiveAmcheckJobs(r.Config.Amcheck.Jobs),
		"includeSchemas", len(r.Config.Amcheck.IncludeSchemas),
		"excludeSchemas", len(r.Config.Amcheck.ExcludeSchemas),
		"includeTables", len(r.Config.Amcheck.IncludeTables),
		"excludeTables", len(r.Config.Amcheck.ExcludeTables),
	)

	start := time.Now()
	output, exitCode, err := execFn(ctx, "pg_amcheck", args...)
	dur := max(int64(0), time.Since(start).Milliseconds())
	if err != nil {
		sanitized, relations := sanitizeAmcheckErrorWithRelations(exitCode, output, err)
		r.logger().Error("Completed pg_amcheck with errors",
			"mode", string(mode),
			"exitCode", exitCode,
			"durationMs", dur,
			"corruptedRelations", relations,
			"reason", sanitized,
		)
		return &dur, sanitized
	}

	r.logger().Info("Completed pg_amcheck verification",
		"mode", string(mode),
		"durationMs", dur,
		"passed", true,
	)
	return &dur, ""
}

func (r *Runner) amcheckExec() ExecFunc {
	if r.AmcheckExec != nil {
		return r.AmcheckExec
	}
	if r.Exec != nil {
		return r.Exec
	}
	return DefaultAmcheckExec
}

func effectiveAmcheckJobs(jobs int32) int32 {
	if jobs <= 0 {
		return defaultAmcheckJobs
	}
	return jobs
}

func buildAmcheckArgs(cfg AmcheckConfig, mode v1alpha1.AmcheckMode) ([]string, error) {
	jobs := effectiveAmcheckJobs(cfg.Jobs)
	args := []string{
		"--install-missing",
		"--all",
		fmt.Sprintf("--jobs=%d", jobs),
	}
	if mode == v1alpha1.AmcheckModeHeapAllIndexed {
		args = append(args, "--heapallindexed")
	}

	flagSets := []struct {
		flag   string
		values []string
	}{
		{"--exclude-database", cfg.ExcludeDatabases},
		{"--schema", cfg.IncludeSchemas},
		{"--exclude-schema", cfg.ExcludeSchemas},
		{"--table", cfg.IncludeTables},
		{"--exclude-table", cfg.ExcludeTables},
	}

	for _, fs := range flagSets {
		for _, val := range fs.values {
			if strings.TrimSpace(val) == "" {
				return nil, fmt.Errorf("%s contains blank value", fs.flag)
			}
			if hasControlChar(val) {
				return nil, fmt.Errorf("%s contains control characters", fs.flag)
			}
			args = append(args, fmt.Sprintf("%s=%s", fs.flag, val))
		}
	}
	return args, nil
}

func hasControlChar(s string) bool {
	for _, r := range s {
		if unicode.IsControl(r) {
			return true
		}
	}
	return false
}

// extractAmcheckRelations parses pg_amcheck stdout/stderr for sanitized relation headers
// such as `btree index "db.schema.idx"` or `heap table "db.schema.tbl"`.
// It never captures DETAIL, HINT, or raw tuple values.
func extractAmcheckRelations(raw string) ([]string, int) {
	lines := strings.Split(raw, "\n")
	seen := make(map[string]struct{})
	relations := make([]string, 0, maxReportedRelations)
	total := 0

	for _, line := range lines {
		trimmed := strings.TrimSpace(line)
		if trimmed == "" {
			continue
		}
		matches := amcheckRelationRegexp.FindStringSubmatch(trimmed)
		if len(matches) != 3 {
			continue
		}
		kind := matches[1]
		name := sanitizeShortText(matches[2], maxRelationNameBytes)
		if name == "" {
			continue
		}
		entry := fmt.Sprintf("%s %q", kind, name)
		if _, exists := seen[entry]; exists {
			continue
		}
		seen[entry] = struct{}{}
		total++
		if len(relations) < maxReportedRelations {
			relations = append(relations, entry)
		}
	}
	return relations, total
}

// sanitizeAmcheckErrorWithRelations formats pg_amcheck failures with exit code,
// prioritizing sanitized failing relation identifiers over generic stderr text.
func sanitizeAmcheckErrorWithRelations(exitCode int, output []byte, err error) (string, []string) {
	raw := string(output)
	relations, totalRelations := extractAmcheckRelations(raw)
	if len(relations) > 0 {
		summary := strings.Join(relations, ", ")
		if totalRelations > len(relations) {
			summary = fmt.Sprintf("%s (+%d more)", summary, totalRelations-len(relations))
		}
		summary = naming.TruncateUTF8(summary, maxAmcheckStderrBytes)
		if exitCode >= 0 {
			return fmt.Sprintf("pg_amcheck failed (exit code %d): corrupted relations: %s", exitCode, summary), relations
		}
		return fmt.Sprintf("pg_amcheck failed: corrupted relations: %s", summary), relations
	}

	return sanitizeAmcheckError(exitCode, output, err), nil
}
