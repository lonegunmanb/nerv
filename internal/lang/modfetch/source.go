// Package modfetch defines the remote module installation and offline cache contracts.
package modfetch

import "errors"

var (
	ErrUnsupportedSource = errors.New("modfetch: unsupported module source")
	errPending           = errors.New("modfetch: pending implementation in next worker")
)

type GitSource struct {
	RepoURL string
	Subdir  string
	Ref     string
}

func ParseGitSource(string) (GitSource, error) { return GitSource{}, errPending }
func (GitSource) CanonicalKey() string         { return "" }
