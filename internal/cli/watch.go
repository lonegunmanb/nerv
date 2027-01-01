package cli

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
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
	cmd.AddCommand(newWatchAddCmd(opts), newWatchListCmd(opts), newWatchUpdateCmd(opts))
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
	cmd.Flags().String("dir", "/", "Placement directory inside the watch tree")
	cmd.Flags().String("visibility", "", "Directory visibility (public, internal, private)")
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
	cmd.Flags().String("dir", "", "Filter watches by directory boundary")
	cmd.Flags().String("db-driver", "sqlite", "Storage driver")
	cmd.Flags().String("dsn", "", "Driver-specific data source name")
	cmd.Flags().Bool("json", false, "Write JSON output")
	return cmd
}

func newWatchUpdateCmd(opts Options) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "update <unit-id> <file.nerv.hcl>",
		Short: "Update an existing single-file nerv watch in place",
		Args:  cobra.ExactArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			return runWatchUpdate(cmd, args, opts)
		},
	}
	cmd.Flags().String("state-dir", ".nerv", "Directory for watch state and database")
	cmd.Flags().String("db-driver", "sqlite", "Storage driver")
	cmd.Flags().String("dsn", "", "Driver-specific data source name")
	cmd.Flags().Bool("nib", false, "Allow rules requiring the nib adapter")
	cmd.Flags().Bool("json", false, "Write JSON output")
	return cmd
}

func runWatchAdd(cmd *cobra.Command, args []string, opts Options) error {
	dirPath, visibility, err := watchPlacementFlags(cmd)
	if err != nil {
		return err
	}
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
		RootDir:        filepath.Join(stateDir, "watches"),
		ModuleRoot:     filepath.Dir(args[0]),
		Units:          st,
		Registry:       schemas,
		Loader:         nil,
		ModuleResolver: buildValidateOptions(filepath.Dir(args[0]), stateDir, nib).ModuleResolver,
		NibEnabled:     nib,
		Now:            opts.Now,
	})
	if err != nil {
		return &ExitError{Code: ExitRuntimeError, Err: err}
	}
	entry, err := mgr.AddWithOptions(cmd.Context(), watch.AddOptions{
		SourcePath: args[0],
		UnitID:     id,
		DirPath:    dirPath,
		Visibility: visibility,
	})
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
	dirFilter, err := watchDirFlag(cmd)
	if err != nil {
		return err
	}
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
		RootDir:        filepath.Join(stateDir, "watches"),
		Units:          st,
		Registry:       schemas,
		Loader:         nil,
		ModuleResolver: buildValidateOptions(".", stateDir, false).ModuleResolver,
		Now:            opts.Now,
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
	if dirFilter != "" {
		filtered := make([]watch.WatchEntry, 0, len(entries))
		for _, entry := range entries {
			if watchEntryInDir(entry.DirPath, dirFilter) {
				filtered = append(filtered, entry)
			}
		}
		entries = filtered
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

func runWatchUpdate(cmd *cobra.Command, args []string, opts Options) error {
	stateDir, driver, dsn, err := watchStoreConfig(cmd)
	if err != nil {
		return err
	}
	nib, err := cmd.Flags().GetBool("nib")
	if err != nil {
		return &ExitError{Code: ExitRuntimeError, Err: err}
	}
	asJSON, err := cmd.Flags().GetBool("json")
	if err != nil {
		return &ExitError{Code: ExitRuntimeError, Err: err}
	}
	srcBytes, err := os.ReadFile(args[1])
	if err != nil {
		return &ExitError{Code: ExitRuntimeError, Err: fmt.Errorf("nerv: read watch source %q: %w", args[1], err)}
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
		RootDir:        filepath.Join(stateDir, "watches"),
		ModuleRoot:     filepath.Dir(args[1]),
		Units:          st,
		Registry:       schemas,
		Loader:         nil,
		ModuleResolver: buildValidateOptions(filepath.Dir(args[1]), stateDir, nib).ModuleResolver,
		NibEnabled:     nib,
		Now:            opts.Now,
	})
	if err != nil {
		return &ExitError{Code: ExitRuntimeError, Err: err}
	}
	entry, err := mgr.UpdateUnit(cmd.Context(), args[0], srcBytes)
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
	if _, err := fmt.Fprintf(cmd.OutOrStdout(), "watch %s updated (%s)\n", entry.UnitID, entry.PlanRevision); err != nil {
		return &ExitError{Code: ExitRuntimeError, Err: err}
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

func watchPlacementFlags(cmd *cobra.Command) (string, store.Visibility, error) {
	dirPath, err := watchDirFlag(cmd)
	if err != nil {
		return "", "", err
	}
	if dirPath == "" {
		dirPath = "/"
	}
	rawVisibility, err := cmd.Flags().GetString("visibility")
	if err != nil {
		return "", "", &ExitError{Code: ExitRuntimeError, Err: err}
	}
	if rawVisibility == "" {
		return dirPath, "", nil
	}
	visibility := store.Visibility(rawVisibility)
	switch visibility {
	case store.VisibilityPublic, store.VisibilityInternal, store.VisibilityPrivate:
		return dirPath, visibility, nil
	default:
		return "", "", &ExitError{
			Code: ExitUsageOrValidationError,
			Err:  fmt.Errorf("nerv: invalid --visibility value %q: must be public, internal, or private", rawVisibility),
		}
	}
}

func watchDirFlag(cmd *cobra.Command) (string, error) {
	raw, err := cmd.Flags().GetString("dir")
	if err != nil {
		return "", &ExitError{Code: ExitRuntimeError, Err: err}
	}
	if raw == "" {
		return "", nil
	}
	normalized, err := store.NormalizeDirPath(raw)
	if err != nil {
		return "", &ExitError{
			Code: ExitUsageOrValidationError,
			Err:  fmt.Errorf("nerv: invalid --dir value %q: %w", raw, err),
		}
	}
	return normalized, nil
}

func watchEntryInDir(entryDir, normDir string) bool {
	if normDir == "/" {
		return true
	}
	entryDir, err := store.NormalizeDirPath(entryDir)
	if err != nil {
		return false
	}
	return entryDir == normDir || strings.HasPrefix(entryDir, normDir+"/")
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
	if errors.Is(err, watch.ErrInvalidUnitID) || errors.Is(err, watch.ErrWatchAlreadyExists) || errors.Is(err, store.ErrInvalidArgument) {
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
