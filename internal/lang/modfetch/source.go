// Package modfetch defines the remote module installation and offline cache contracts.
package modfetch

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/url"
	"path"
	"strings"
	"unicode"
)

var ErrUnsupportedSource = errors.New("modfetch: unsupported module source")

type GitSource struct {
	RepoURL string
	Subdir  string
	Ref     string
}

// ParseGitSource parses and validates a pinned HTTPS Git module source.
func ParseGitSource(raw string) (GitSource, error) {
	if !strings.HasPrefix(raw, "git::https://") {
		return GitSource{}, fmt.Errorf("%w: only pinned git::https sources are allowed", ErrUnsupportedSource)
	}
	rest := strings.TrimPrefix(raw, "git::")
	if strings.ContainsAny(rest, "\\\x00\r\n") {
		return GitSource{}, fmt.Errorf("%w: source contains forbidden characters", ErrUnsupportedSource)
	}
	u, err := url.Parse(rest)
	if err != nil {
		return GitSource{}, fmt.Errorf("%w: %w", ErrUnsupportedSource, err)
	}
	if u.Scheme != "https" {
		return GitSource{}, fmt.Errorf("%w: only https is allowed", ErrUnsupportedSource)
	}
	if u.User != nil {
		return GitSource{}, fmt.Errorf("%w: embedded credentials are not allowed", ErrUnsupportedSource)
	}
	if u.Host == "" || u.Hostname() == "" {
		return GitSource{}, fmt.Errorf("%w: repository host is required", ErrUnsupportedSource)
	}
	if u.Fragment != "" || u.RawFragment != "" {
		return GitSource{}, fmt.Errorf("%w: URL fragments are not allowed", ErrUnsupportedSource)
	}
	if u.Opaque != "" {
		return GitSource{}, fmt.Errorf("%w: opaque URLs are not allowed", ErrUnsupportedSource)
	}
	if strings.ContainsAny(u.Host, " \t\\") || containsControl(u.Host) {
		return GitSource{}, fmt.Errorf("%w: invalid repository host", ErrUnsupportedSource)
	}

	query, err := url.ParseQuery(u.RawQuery)
	if err != nil {
		return GitSource{}, fmt.Errorf("%w: invalid query string", ErrUnsupportedSource)
	}
	if len(query) != 1 {
		return GitSource{}, fmt.Errorf("%w: exactly one ref query parameter is required", ErrUnsupportedSource)
	}
	refs, ok := query["ref"]
	if !ok || len(refs) != 1 || !validRef(refs[0]) {
		return GitSource{}, fmt.Errorf("%w: ref must be a single non-empty pinned value", ErrUnsupportedSource)
	}
	ref := refs[0]

	repoPath, subdir, err := splitRepoAndSubdir(u.Path)
	if err != nil {
		return GitSource{}, err
	}
	repoURL := (&url.URL{Scheme: "https", Host: u.Host, Path: repoPath}).String()
	return GitSource{RepoURL: repoURL, Subdir: subdir, Ref: ref}, nil
}

func splitRepoAndSubdir(urlPath string) (repoPath, subdir string, err error) {
	if !strings.HasPrefix(urlPath, "/") || containsControl(urlPath) {
		return "", "", fmt.Errorf("%w: invalid repository path", ErrUnsupportedSource)
	}
	if idx := strings.Index(urlPath, "//"); idx >= 0 {
		repoPath = urlPath[:idx]
		rawSubdir := urlPath[idx+2:]
		if rawSubdir == "" || strings.HasPrefix(rawSubdir, "/") || strings.ContainsAny(rawSubdir, "\\") {
			return "", "", fmt.Errorf("%w: invalid module subdirectory", ErrUnsupportedSource)
		}
		if err := validateSubdir(rawSubdir); err != nil {
			return "", "", err
		}
		subdir = path.Clean(rawSubdir)
		if subdir == "." || subdir == ".." || strings.HasPrefix(subdir, "../") {
			return "", "", fmt.Errorf("%w: invalid module subdirectory", ErrUnsupportedSource)
		}
	} else {
		repoPath = urlPath
	}
	trimmed := strings.TrimPrefix(repoPath, "/")
	if trimmed == "" || containsControl(repoPath) {
		return "", "", fmt.Errorf("%w: repository path is required", ErrUnsupportedSource)
	}
	for _, segment := range strings.Split(trimmed, "/") {
		if segment == "" || segment == "." || segment == ".." {
			return "", "", fmt.Errorf("%w: invalid repository path", ErrUnsupportedSource)
		}
		if strings.ContainsAny(segment, "\\:") {
			return "", "", fmt.Errorf("%w: invalid repository path", ErrUnsupportedSource)
		}
	}
	return repoPath, subdir, nil
}

func validateSubdir(raw string) error {
	if len(raw) >= 2 && ((raw[0] >= 'a' && raw[0] <= 'z') || (raw[0] >= 'A' && raw[0] <= 'Z')) && raw[1] == ':' {
		return fmt.Errorf("%w: Windows drive paths are not allowed in module subdirectories", ErrUnsupportedSource)
	}
	for _, segment := range strings.Split(raw, "/") {
		if segment == "" || segment == "." || segment == ".." {
			return fmt.Errorf("%w: module subdirectory contains an invalid path segment", ErrUnsupportedSource)
		}
		if containsControl(segment) || strings.ContainsAny(segment, "\\:") {
			return fmt.Errorf("%w: module subdirectory contains forbidden characters", ErrUnsupportedSource)
		}
	}
	return nil
}

func validRef(ref string) bool {
	if ref == "" || strings.HasPrefix(ref, "-") || strings.ContainsAny(ref, "\\") {
		return false
	}
	for _, r := range ref {
		if unicode.IsSpace(r) || unicode.IsControl(r) {
			return false
		}
	}
	return true
}

func containsControl(s string) bool {
	for _, r := range s {
		if unicode.IsControl(r) {
			return true
		}
	}
	return false
}

func isLowerHex(s string, length int) bool {
	if len(s) != length {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

// CanonicalKey returns the path-safe identity of a parsed Git source.
func (s GitSource) CanonicalKey() string {
	sum := sha256.Sum256([]byte(s.RepoURL + "//" + s.Subdir + "@" + s.Ref))
	return hex.EncodeToString(sum[:8])
}
