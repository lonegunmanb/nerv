package cli

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"

	gatedomain "github.com/lonegunmanb/nerv/internal/actor/gate/domain"
	reflexdomain "github.com/lonegunmanb/nerv/internal/actor/reflex/domain"
	timeoutdomain "github.com/lonegunmanb/nerv/internal/actor/timeout/domain"
	"github.com/lonegunmanb/nerv/internal/lang"
	"github.com/lonegunmanb/nerv/internal/replay"
	"github.com/lonegunmanb/nerv/internal/spi"
	"github.com/spf13/cobra"
)

var ErrReadOnlyBlobStore = errors.New("nerv: directory blob store is read only")

type dirBlobStore struct {
	dir string
}

var _ spi.BlobStore = (*dirBlobStore)(nil)

func NewDirBlobStore(dir string) spi.BlobStore {
	return &dirBlobStore{dir: dir}
}

func (s *dirBlobStore) blobPath(ctx context.Context, digest string) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if err := spi.ValidateDigest(digest); err != nil {
		return "", fmt.Errorf("nerv: invalid blob digest %q: %w", digest, err)
	}
	return filepath.Join(s.dir, strings.TrimPrefix(digest, "sha256:")), nil
}

func (s *dirBlobStore) Get(ctx context.Context, digest string) ([]byte, error) {
	path, err := s.blobPath(ctx, digest)
	if err != nil {
		return nil, err
	}
	raw, err := os.ReadFile(path) //nolint:gosec // G304: digest validated via spi.ValidateDigest.
	if err != nil {
		return nil, fmt.Errorf("nerv: read blob %q: %w", digest, err)
	}
	return raw, nil
}

func (s *dirBlobStore) Stat(ctx context.Context, digest string) (spi.BlobRef, error) {
	path, err := s.blobPath(ctx, digest)
	if err != nil {
		return spi.BlobRef{}, err
	}
	info, err := os.Stat(path)
	if err != nil {
		return spi.BlobRef{}, fmt.Errorf("nerv: stat blob %q: %w", digest, err)
	}
	return spi.BlobRef{
		Digest:      digest,
		SizeBytes:   info.Size(),
		ContentType: "application/octet-stream",
	}, nil
}

func (*dirBlobStore) Put(context.Context, []byte, string) (spi.BlobRef, error) {
	return spi.BlobRef{}, ErrReadOnlyBlobStore
}

func (*dirBlobStore) Delete(context.Context, string) error {
	return ErrReadOnlyBlobStore
}

func newReplayCmd(opts Options) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "replay",
		Short: "Replay a JSONL event stream against a compiled plan archive",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			return runReplay(cmd, opts)
		},
	}
	cmd.Flags().String("plan", "", "Path to a plan archive")
	cmd.Flags().String("events", "", "Path to a JSONL event stream")
	cmd.Flags().String("blobs-dir", "", "Directory containing replay blobs")
	cmd.Flags().Uint64("authz-epoch", 1, "Initial authorization epoch")
	cmd.Flags().Bool("json", false, "Write JSON output")
	_ = cmd.MarkFlagRequired("plan")
	_ = cmd.MarkFlagRequired("events")
	return cmd
}

type replayFlags struct {
	planPath   string
	eventsPath string
	blobsDir   string
	authzEpoch uint64
	asJSON     bool
}

func parseReplayFlags(cmd *cobra.Command) (replayFlags, error) {
	var flags replayFlags
	var err error
	if flags.planPath, err = cmd.Flags().GetString("plan"); err != nil {
		return replayFlags{}, err
	}
	if flags.eventsPath, err = cmd.Flags().GetString("events"); err != nil {
		return replayFlags{}, err
	}
	if flags.blobsDir, err = cmd.Flags().GetString("blobs-dir"); err != nil {
		return replayFlags{}, err
	}
	if flags.authzEpoch, err = cmd.Flags().GetUint64("authz-epoch"); err != nil {
		return replayFlags{}, err
	}
	if flags.asJSON, err = cmd.Flags().GetBool("json"); err != nil {
		return replayFlags{}, err
	}
	return flags, nil
}

func runReplay(cmd *cobra.Command, opts Options) error {
	flags, err := parseReplayFlags(cmd)
	if err != nil {
		return &ExitError{Code: ExitRuntimeError, Err: err}
	}
	if flags.authzEpoch == 0 {
		return &ExitError{Code: ExitUsageOrValidationError, Err: errors.New("nerv: --authz-epoch must be greater than zero")}
	}
	plan, err := lang.LoadPlan(flags.planPath)
	if err != nil {
		return &ExitError{Code: ExitRuntimeError, Err: err}
	}
	records, err := loadReplayRecords(flags.eventsPath)
	if err != nil {
		return err
	}
	runner := opts.Runner
	if runner == nil {
		runner = replay.NewFakeActionRunner()
	}
	blobs := opts.Blobs
	if blobs == nil && flags.blobsDir != "" {
		blobs = NewDirBlobStore(flags.blobsDir)
	}
	harness, err := replay.NewReplayHarness(replay.ReplayConfig{
		Plan:       plan,
		Runner:     runner,
		Blobs:      blobs,
		AuthzEpoch: flags.authzEpoch,
	})
	if err != nil {
		return &ExitError{Code: ExitRuntimeError, Err: err}
	}
	report, err := harness.Run(cmd.Context(), records)
	if err != nil {
		return &ExitError{Code: ExitRuntimeError, Err: err}
	}
	if flags.asJSON {
		if err := writeJSON(cmd.OutOrStdout(), report); err != nil {
			return &ExitError{Code: ExitRuntimeError, Err: err}
		}
		return nil
	}
	if err := writeReplaySummary(cmd.OutOrStdout(), report); err != nil {
		return &ExitError{Code: ExitRuntimeError, Err: err}
	}
	return nil
}

func loadReplayRecords(path string) ([]replay.StreamRecord, error) {
	file, err := os.Open(path) //nolint:gosec // G304: path is supplied by the caller to load a JSONL event stream.
	if err != nil {
		return nil, &ExitError{Code: ExitRuntimeError, Err: err}
	}
	defer func() { _ = file.Close() }()
	records, err := replay.LoadStream(file)
	if err != nil {
		return nil, &ExitError{Code: ExitUsageOrValidationError, Err: err}
	}
	return records, nil
}

type summaryWriter struct {
	builder strings.Builder
	err     error
}

func (sw *summaryWriter) printf(format string, args ...any) {
	if sw.err != nil {
		return
	}
	_, sw.err = fmt.Fprintf(&sw.builder, format, args...)
}

func (sw *summaryWriter) flush(w io.Writer) error {
	if sw.err != nil {
		return sw.err
	}
	_, err := io.WriteString(w, sw.builder.String())
	return err
}

func writeReplaySummary(w io.Writer, report replay.ReplayReport) error {
	sw := &summaryWriter{}
	sw.printf("plan_revision: %s\n", report.PlanRevision)
	sw.printf("unit_status: %s\n", report.UnitStatus)
	if report.RetireReason != "" {
		sw.printf("retire_reason: %s\n", report.RetireReason)
	}
	sw.printf("events_processed: %d\n", report.EventsProcessed)
	sw.printf("ticks_processed: %d\n", report.TicksProcessed)
	sw.printf("actions: %d\n", len(report.Actions))
	sw.printf("warnings: %d\n", len(report.Warnings))
	writeGateStates(sw, report.GateStates)
	writeTimeoutPhases(sw, report.TimeoutPhases)
	writeReflexPhases(sw, report.ReflexPhases)
	writeActions(sw, report.Actions)
	writeWarnings(sw, report.Warnings)
	return sw.flush(w)
}

func writeGateStates(sw *summaryWriter, gates map[string]map[string]gatedomain.GateState) {
	for _, gate := range slices.Sorted(maps.Keys(gates)) {
		instances := gates[gate]
		for _, key := range slices.Sorted(maps.Keys(instances)) {
			state := instances[key]
			sw.printf("gate %s[%s] conflict=%t pins={%s} slots=%d\n",
				gate, key, state.Conflict, formatPins(state.Pins), len(state.Slots))
		}
	}
}

func formatPins(pins map[string]gatedomain.TriBool) string {
	parts := make([]string, 0, len(pins))
	for _, name := range slices.Sorted(maps.Keys(pins)) {
		parts = append(parts, fmt.Sprintf("%s=%v", name, pins[name]))
	}
	return strings.Join(parts, ",")
}

func writeTimeoutPhases(sw *summaryWriter, timeouts map[string]map[string]timeoutdomain.TimeoutPhase) {
	for _, timer := range slices.Sorted(maps.Keys(timeouts)) {
		instances := timeouts[timer]
		for _, key := range slices.Sorted(maps.Keys(instances)) {
			sw.printf("timeout %s[%s] phase=%v\n", timer, key, instances[key])
		}
	}
}

func writeReflexPhases(sw *summaryWriter, reflexes map[string]map[string]reflexdomain.ReflexPhase) {
	for _, reflex := range slices.Sorted(maps.Keys(reflexes)) {
		instances := reflexes[reflex]
		for _, key := range slices.Sorted(maps.Keys(instances)) {
			sw.printf("reflex %s[%s] phase=%v\n", reflex, key, instances[key])
		}
	}
}

func writeActions(sw *summaryWriter, actions []replay.RecordedAction) {
	for _, action := range actions {
		sw.printf("action %s provider=%s type=%s attempt=%d reconcile=%t status=%v remote_ref=%s\n",
			action.OperationID, action.Provider, action.ActionType, action.Attempt,
			action.IsReconcile, action.Status, action.RemoteRef)
	}
}

func writeWarnings(sw *summaryWriter, warnings []string) {
	for _, warning := range warnings {
		sw.printf("warning: %s\n", warning)
	}
}
