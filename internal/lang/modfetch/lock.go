package modfetch

import (
	"context"
	"errors"

	"github.com/lonegunmanb/nerv/internal/lang"
)

var (
	ErrModuleDigestMismatch = errors.New("modfetch: module digest mismatch")
	ErrLockfileCorrupt      = errors.New("modfetch: corrupt module lockfile")
)

type LockFile struct {
	Entries []LockEntry `json:"entries"`
}

type LockEntry struct {
	RawSource     string `json:"raw_source"`
	CanonicalKey  string `json:"canonical_key"`
	RepoURL       string `json:"repo_url"`
	Subdir        string `json:"subdir"`
	Ref           string `json:"ref"`
	CommitSHA     string `json:"commit_sha"`
	ContentSHA256 string `json:"content_sha256"`
}

func ComputeDirDigest(string) (string, []lang.SourceFile, error) { return "", nil, errPending }

type LockedModuleResolver struct{}

func NewLockedModuleResolver(string, string) *LockedModuleResolver { return &LockedModuleResolver{} }
func (*LockedModuleResolver) Resolve(context.Context, string, string) (lang.ResolvedModule, error) {
	return lang.ResolvedModule{}, errPending
}
