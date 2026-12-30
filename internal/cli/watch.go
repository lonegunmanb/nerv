package cli

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"path/filepath"
	"strings"

	"github.com/lonegunmanb/nerv/internal/runtime/watch"
	"github.com/lonegunmanb/nerv/internal/store"
	"github.com/spf13/cobra"
)

func newWatchCmd(opts Options) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "watch",
		Short: "Manage dynamic one-shot nerv watches",
	}
	cmd.AddCommand(newWatchAddCmd(opts), newWatchListCmd(opts))
	return cmd
}

func newWatchAddCmd(opts Options) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "add <file.nerv.hcl>",
		Short: "Add a single-file nerv watch",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			return runWatchAdd(cmd, args, opts)
		},
	}
	cmd.Flags().String("id", "", "Override the watch unit ID")
	cmd.Flags().String("state-dir", ".nerv", "Directory for watch state and database")
	cmd.Flags().String("db-driver", "sqlite", "Storage driver")
	cmd.Flags().String("dsn", "", "Driver-specific data source name")
	cmd.Flags().Bool("nib", false, "Allow rules requiring the nib adapter")
	cmd.Flags().Bool("json", false, "Write JSON output")
	return cmd
}

func newWatchListCmd(opts Options) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "list",
		Short: "List managed nerv watches",
		Args:  noArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			return runWatchList(cmd, opts)
		},
	}
	cmd.Flags().String("state-dir", ".nerv", "Directory for watch state and database")
	cmd.Flags().String("db-driver", "sqlite", "Storage driver")
	cmd.Flags().String("dsn", "", "Driver-specific data source name")
	cmd.Flags().Bool("json", false, "Write JSON output")
	return cmd
}

func runWatchAdd(cmd *cobra.Command, args []string, opts Options) error {
	stateDir, driver, dsn, err := watchStoreConfig(cmd)
	if err != nil {
		return err
	}
	id, err := cmd.Flags().GetString("id")
	if err != nil {
		return &ExitError{Code: ExitRuntimeError, Err: err}
	}
	nib, err := cmd.Flags().GetBool("nib")
	if err != nil {
		return &ExitError{Code: ExitRuntimeError, Err: err}
	}
	asJSON, err := cmd.Flags().GetBool("json")
	if err != nil {
		return &ExitError{Code: ExitRuntimeError, Err: err}
	}
	st, err := openCLIStore(cmd.Context(), opts, driver, dsn)
	if err != nil {
		return err
	}
	defer func() { _ = st.Close() }()
	schemas, err := buildSchemaRegistry(opts, opts.Providers)
	if err != nil {
		return &ExitError{Code: ExitRuntimeError, Err: err}
	}
	mgr, err := watch.NewManager(watch.ManagerOptions{
		RootDir:    filepath.Join(stateDir, "watches"),
		Units:      st,
		Registry:   schemas,
		Loader:     nil,
		NibEnabled: nib,
		Now:        opts.Now,
	})
	if err != nil {
		return &ExitError{Code: ExitRuntimeError, Err: err}
	}
	entry, err := mgr.Add(cmd.Context(), args[0], id)
	if err != nil {
		code := ExitRuntimeError
		if isWatchUsageError(err) {
			code = ExitUsageOrValidationError
		}
		return &ExitError{Code: code, Err: err}
	}
	if asJSON {
		if err := writeJSON(cmd.OutOrStdout(), entry); err != nil {
			return &ExitError{Code: ExitRuntimeError, Err: err}
		}
		return nil
	}
	if _, err := fmt.Fprintf(cmd.OutOrStdout(), "watch %s %s (%s)\n", entry.UnitID, entry.Status, entry.SourcePath); err != nil {
		return &ExitError{Code: ExitRuntimeError, Err: err}
	}
	return nil
}

func runWatchList(cmd *cobra.Command, opts Options) error {
	stateDir, driver, dsn, err := watchStoreConfig(cmd)
	if err != nil {
		return err
	}
	asJSON, err := cmd.Flags().GetBool("json")
	if err != nil {
		return &ExitError{Code: ExitRuntimeError, Err: err}
	}
	st, err := openCLIStore(cmd.Context(), opts, driver, dsn)
	if err != nil {
		return err
	}
	defer func() { _ = st.Close() }()
	schemas, err := buildSchemaRegistry(opts, opts.Providers)
	if err != nil {
		return &ExitError{Code: ExitRuntimeError, Err: err}
	}
	mgr, err := watch.NewManager(watch.ManagerOptions{
		RootDir:  filepath.Join(stateDir, "watches"),
		Units:    st,
		Registry: schemas,
		Loader:   nil,
		Now:      opts.Now,
	})
	if err != nil {
		return &ExitError{Code: ExitRuntimeError, Err: err}
	}
	entries, err := mgr.List(cmd.Context())
	if err != nil {
		return &ExitError{Code: ExitRuntimeError, Err: err}
	}
	if entries == nil {
		entries = []watch.WatchEntry{}
	}
	if asJSON {
		if err := writeJSON(cmd.OutOrStdout(), entries); err != nil {
			return &ExitError{Code: ExitRuntimeError, Err: err}
		}
		return nil
	}
	for _, entry := range entries {
		if _, err := fmt.Fprintf(cmd.OutOrStdout(), "%s\t%s\t%s\t%s\n", entry.UnitID, entry.Status, entry.PlanRevision, entry.SourcePath); err != nil {
			return &ExitError{Code: ExitRuntimeError, Err: err}
		}
	}
	return nil
}

func watchStoreConfig(cmd *cobra.Command) (stateDir, driver, dsn string, err error) {
	stateDir, err = cmd.Flags().GetString("state-dir")
	if err != nil {
		return "", "", "", &ExitError{Code: ExitRuntimeError, Err: err}
	}
	driver, err = cmd.Flags().GetString("db-driver")
	if err != nil {
		return "", "", "", &ExitError{Code: ExitRuntimeError, Err: err}
	}
	dsn, err = cmd.Flags().GetString("dsn")
	if err != nil {
		return "", "", "", &ExitError{Code: ExitRuntimeError, Err: err}
	}
	if driver == "memory" {
		return "", "", "", &ExitError{
			Code: ExitUsageOrValidationError,
			Err:  errors.New("nerv: watch commands require a persistent driver; --db-driver=memory is not supported"),
		}
	}
	if driver == "sqlite" && dsn == "" {
		dsn = filepath.Join(stateDir, "nerv.db")
	}
	return stateDir, driver, dsn, nil
}

func openCLIStore(ctx context.Context, opts Options, driver, dsn string) (store.Store, error) {
	reg := opts.StoreRegistry
	if reg == nil {
		reg = DefaultStoreRegistry()
	}
	st, err := reg.Open(ctx, driver, dsn)
	if err != nil {
		return nil, &ExitError{Code: ExitRuntimeError, Err: err}
	}
	return st, nil
}

func isWatchUsageError(err error) bool {
	if errors.Is(err, watch.ErrInvalidUnitID) || errors.Is(err, watch.ErrWatchAlreadyExists) {
		return true
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	var pathErr *fs.PathError
	if errors.As(err, &pathErr) || errors.Is(err, fs.ErrNotExist) || errors.Is(err, fs.ErrPermission) {
		return false
	}
	msg := err.Error()
	return strings.Contains(msg, "watch: compile") || strings.Contains(msg, "watch: load")
}
