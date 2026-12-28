package local

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"github.com/lonegunmanb/nerv/internal/spi"
)

const defaultBlobContentType = "application/octet-stream"

var (
	ErrBlobNotFound  = errors.New("local: blob not found")
	ErrBlobCorrupted = errors.New("local: blob digest mismatch")
)

type blobMetadata struct {
	Digest      string `json:"digest"`
	SizeBytes   int64  `json:"size_bytes"`
	ContentType string `json:"content_type"`
}

type LocalCASBlobStore struct {
	rootDir string
	mu      sync.RWMutex
}

var _ spi.BlobStore = (*LocalCASBlobStore)(nil)

func NewLocalCASBlobStore(rootDir string) (*LocalCASBlobStore, error) {
	if strings.TrimSpace(rootDir) == "" {
		return nil, errors.New("local: CAS root directory must not be blank")
	}
	if err := os.MkdirAll(filepath.Join(rootDir, "sha256"), 0o750); err != nil {
		return nil, fmt.Errorf("local: create CAS root: %w", err)
	}
	return &LocalCASBlobStore{rootDir: rootDir}, nil
}

func (s *LocalCASBlobStore) Put(ctx context.Context, data []byte, contentType string) (spi.BlobRef, error) {
	if err := ctx.Err(); err != nil {
		return spi.BlobRef{}, err
	}
	if strings.TrimSpace(contentType) == "" {
		contentType = defaultBlobContentType
	}
	ref := spi.BlobRef{
		Digest:      digestBytes(data),
		SizeBytes:   int64(len(data)),
		ContentType: contentType,
	}
	finalPath, metaPath := s.blobPaths(ref.Digest)
	s.mu.Lock()
	defer s.mu.Unlock()
	existing, exists, err := readExistingBlobRef(finalPath, metaPath, ref)
	if err != nil {
		return spi.BlobRef{}, err
	}
	if exists {
		return existing, nil
	}
	if err := os.MkdirAll(filepath.Dir(finalPath), 0o750); err != nil {
		return spi.BlobRef{}, fmt.Errorf("local: create CAS shard directory: %w", err)
	}
	if err := removeStaleBlobFile(finalPath); err != nil {
		return spi.BlobRef{}, err
	}
	if err := removeStaleBlobFile(metaPath); err != nil {
		return spi.BlobRef{}, err
	}
	meta := blobMetadata{
		Digest:      ref.Digest,
		SizeBytes:   ref.SizeBytes,
		ContentType: ref.ContentType,
	}
	if err := writeFilesAtomically(finalPath, metaPath, data, meta); err != nil {
		return spi.BlobRef{}, err
	}
	return ref, nil
}

func readExistingBlobRef(finalPath, metaPath string, want spi.BlobRef) (spi.BlobRef, bool, error) {
	finalInfo, err := os.Stat(finalPath)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return spi.BlobRef{}, false, nil
		}
		return spi.BlobRef{}, false, fmt.Errorf("local: stat existing blob: %w", err)
	}
	metaInfo, err := os.Stat(metaPath)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return spi.BlobRef{}, false, nil
		}
		return spi.BlobRef{}, false, fmt.Errorf("local: stat existing blob metadata: %w", err)
	}
	if finalInfo.IsDir() || metaInfo.IsDir() {
		return spi.BlobRef{}, false, fmt.Errorf("%w: existing blob path is a directory", ErrBlobCorrupted)
	}
	raw, err := os.ReadFile(metaPath) //nolint:gosec // G304: digest validated via spi.ValidateDigest.
	if err != nil {
		return spi.BlobRef{}, false, fmt.Errorf("local: read existing blob metadata: %w", err)
	}
	var meta blobMetadata
	if err := json.Unmarshal(raw, &meta); err != nil {
		return spi.BlobRef{}, false, fmt.Errorf("%w: decode existing blob metadata: %w", ErrBlobCorrupted, err)
	}
	if meta.Digest != want.Digest || meta.SizeBytes != want.SizeBytes || finalInfo.Size() != meta.SizeBytes {
		return spi.BlobRef{}, false, fmt.Errorf("%w: existing blob metadata digest=%q size=%d file_size=%d does not match %q size=%d",
			ErrBlobCorrupted, meta.Digest, meta.SizeBytes, finalInfo.Size(), want.Digest, want.SizeBytes)
	}
	stored, err := os.ReadFile(finalPath) //nolint:gosec // G304: digest validated via spi.ValidateDigest.
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return spi.BlobRef{}, false, nil
		}
		return spi.BlobRef{}, false, fmt.Errorf("local: read existing blob: %w", err)
	}
	if int64(len(stored)) != want.SizeBytes || digestBytes(stored) != want.Digest {
		return spi.BlobRef{}, false, fmt.Errorf("%w: existing blob content does not match %q size=%d",
			ErrBlobCorrupted, want.Digest, want.SizeBytes)
	}
	return spi.BlobRef{Digest: meta.Digest, SizeBytes: meta.SizeBytes, ContentType: meta.ContentType}, true, nil
}

func removeStaleBlobFile(path string) error {
	if err := os.Remove(path); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("local: remove incomplete blob file %q: %w", path, err)
	}
	return nil
}

func writeFilesAtomically(finalPath, metaPath string, data []byte, meta blobMetadata) error {
	encoded, err := json.Marshal(meta)
	if err != nil {
		return fmt.Errorf("local: encode blob metadata: %w", err)
	}
	dir := filepath.Dir(finalPath)
	if err := writeFileAtomic(dir, ".tmp-*", finalPath, data); err != nil {
		return err
	}
	return writeFileAtomic(dir, ".tmp-meta-*", metaPath, encoded)
}

func writeFileAtomic(dir, pattern, target string, data []byte) error {
	tmp, err := os.CreateTemp(dir, pattern)
	if err != nil {
		return fmt.Errorf("local: create temp file for %q: %w", target, err)
	}
	tmpPath := tmp.Name()
	published := false
	closed := false
	defer func() {
		if !closed {
			_ = tmp.Close()
		}
		if !published {
			_ = os.Remove(tmpPath)
		}
	}()
	if _, err := tmp.Write(data); err != nil {
		return fmt.Errorf("local: write temp file for %q: %w", target, err)
	}
	if err := tmp.Sync(); err != nil {
		return fmt.Errorf("local: sync temp file for %q: %w", target, err)
	}
	if err := tmp.Close(); err != nil {
		closed = true
		return fmt.Errorf("local: close temp file for %q: %w", target, err)
	}
	closed = true
	if err := os.Rename(tmpPath, target); err != nil {
		return fmt.Errorf("local: publish %q: %w", target, err)
	}
	published = true
	return nil
}

func (s *LocalCASBlobStore) Get(ctx context.Context, digest string) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := spi.ValidateDigest(digest); err != nil {
		return nil, fmt.Errorf("local: invalid blob digest: %w", err)
	}
	finalPath, _ := s.blobPaths(digest)
	s.mu.RLock()
	data, err := os.ReadFile(finalPath) //nolint:gosec // G304: digest validated via spi.ValidateDigest.
	s.mu.RUnlock()
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil, fmt.Errorf("%w: %s", ErrBlobNotFound, digest)
		}
		return nil, fmt.Errorf("local: read blob %s: %w", digest, err)
	}
	if digestBytes(data) != digest {
		return nil, fmt.Errorf("%w: %s", ErrBlobCorrupted, digest)
	}
	return data, nil
}

func (s *LocalCASBlobStore) Stat(ctx context.Context, digest string) (spi.BlobRef, error) {
	if err := ctx.Err(); err != nil {
		return spi.BlobRef{}, err
	}
	if err := spi.ValidateDigest(digest); err != nil {
		return spi.BlobRef{}, fmt.Errorf("local: invalid blob digest: %w", err)
	}
	finalPath, metaPath := s.blobPaths(digest)
	s.mu.RLock()
	defer s.mu.RUnlock()
	info, err := os.Stat(finalPath)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return spi.BlobRef{}, fmt.Errorf("%w: %s", ErrBlobNotFound, digest)
		}
		return spi.BlobRef{}, fmt.Errorf("local: stat blob %s: %w", digest, err)
	}
	metaInfo, err := os.Stat(metaPath)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return spi.BlobRef{}, fmt.Errorf("%w: metadata for %s", ErrBlobNotFound, digest)
		}
		return spi.BlobRef{}, fmt.Errorf("local: stat blob metadata %s: %w", digest, err)
	}
	if info.IsDir() || metaInfo.IsDir() {
		return spi.BlobRef{}, fmt.Errorf("%w: blob path for %s is a directory", ErrBlobCorrupted, digest)
	}
	data, err := os.ReadFile(finalPath) //nolint:gosec // G304: digest validated via spi.ValidateDigest.
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return spi.BlobRef{}, fmt.Errorf("%w: %s", ErrBlobNotFound, digest)
		}
		return spi.BlobRef{}, fmt.Errorf("local: read blob %s: %w", digest, err)
	}
	if int64(len(data)) != info.Size() || digestBytes(data) != digest {
		return spi.BlobRef{}, fmt.Errorf("%w: %s content digest or size mismatch", ErrBlobCorrupted, digest)
	}
	raw, err := os.ReadFile(metaPath) //nolint:gosec // G304: digest validated via spi.ValidateDigest.
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return spi.BlobRef{}, fmt.Errorf("%w: metadata for %s", ErrBlobNotFound, digest)
		}
		return spi.BlobRef{}, fmt.Errorf("local: read blob metadata %s: %w", digest, err)
	}
	var meta blobMetadata
	if err := json.Unmarshal(raw, &meta); err != nil {
		return spi.BlobRef{}, fmt.Errorf("%w: decode metadata for %s: %w", ErrBlobCorrupted, digest, err)
	}
	if meta.Digest != digest || meta.SizeBytes != info.Size() {
		return spi.BlobRef{}, fmt.Errorf("%w: %s metadata digest=%q size=%d file_size=%d",
			ErrBlobCorrupted, digest, meta.Digest, meta.SizeBytes, info.Size())
	}
	return spi.BlobRef{Digest: meta.Digest, SizeBytes: meta.SizeBytes, ContentType: meta.ContentType}, nil
}

func (s *LocalCASBlobStore) Delete(ctx context.Context, digest string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := spi.ValidateDigest(digest); err != nil {
		return fmt.Errorf("local: invalid blob digest: %w", err)
	}
	finalPath, metaPath := s.blobPaths(digest)
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, path := range []string{metaPath, finalPath} {
		if err := os.Remove(path); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return fmt.Errorf("local: remove blob file %q: %w", path, err)
		}
	}
	return nil
}

func (s *LocalCASBlobStore) blobPaths(digest string) (string, string) {
	hexPart := strings.TrimPrefix(digest, "sha256:")
	finalPath := filepath.Join(s.rootDir, "sha256", hexPart[:2], hexPart)
	return finalPath, finalPath + ".meta.json"
}

func digestBytes(data []byte) string {
	sum := sha256.Sum256(data)
	return "sha256:" + hex.EncodeToString(sum[:])
}
