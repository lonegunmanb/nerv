package cli

import (
	"context"
	"errors"

	"github.com/lonegunmanb/nerv/internal/spi"
	"github.com/spf13/cobra"
)

func newReplayCmd(_ Options) *cobra.Command {
	cmd := &cobra.Command{Use: "replay", Args: cobra.NoArgs, RunE: pendingCommand}
	cmd.Flags().String("plan", "", "Path to a plan archive")
	cmd.Flags().String("events", "", "Path to a JSONL event stream")
	cmd.Flags().String("blobs-dir", "", "Directory containing replay blobs")
	cmd.Flags().Uint64("authz-epoch", 1, "Initial authorization epoch")
	cmd.Flags().Bool("json", false, "Write JSON output")
	_ = cmd.MarkFlagRequired("plan")   // The flag is registered immediately above.
	_ = cmd.MarkFlagRequired("events") // The flag is registered immediately above.
	return cmd
}

var ErrReadOnlyBlobStore = errors.New("nerv: directory blob store is read only")

type dirBlobStore struct{}

var _ spi.BlobStore = (*dirBlobStore)(nil)

func NewDirBlobStore(_ string) spi.BlobStore { return &dirBlobStore{} }

func (*dirBlobStore) Get(context.Context, string) ([]byte, error) { return nil, errPending }
func (*dirBlobStore) Stat(context.Context, string) (spi.BlobRef, error) {
	return spi.BlobRef{}, errPending
}
func (*dirBlobStore) Put(context.Context, []byte, string) (spi.BlobRef, error) {
	return spi.BlobRef{}, ErrReadOnlyBlobStore
}
func (*dirBlobStore) Delete(context.Context, string) error { return ErrReadOnlyBlobStore }
