package nibadapter

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"

	"github.com/lonegunmanb/nerv/internal/spi"
	nibclient "github.com/lonegunmanb/sofa/nib/client"
)

var (
	// ErrBlobNotFound reports that a requested blob does not exist.
	ErrBlobNotFound = errors.New("nibadapter: blob not found")
	// ErrBlobDigestMismatch reports that downloaded bytes do not match the
	// expected SHA-256 digest.
	ErrBlobDigestMismatch = errors.New("nibadapter: blob digest mismatch")
)

// NibBlobStore implements spi.BlobStore over nib's presigned blob capabilities.
// Pinned nib v0.3.0 supports GET/HEAD/PUT presign methods only; Delete requires
// a namespace-scoped Config.BlobDeleter capability and fails closed otherwise.
type NibBlobStore struct {
	adapter *Adapter
}

var _ spi.BlobStore = (*NibBlobStore)(nil)

// Put uploads data through a presigned PUT URL and returns its content digest.
func (s *NibBlobStore) Put(ctx context.Context, data []byte, contentType string) (spi.BlobRef, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return spi.BlobRef{}, err
	}
	if strings.TrimSpace(contentType) == "" {
		contentType = "application/octet-stream"
	}
	hexDigest := sha256Hex(data)
	digest := "sha256:" + hexDigest
	presigned, err := s.presign(ctx, blobKeyForHex(hexDigest), http.MethodPut, hexDigest, int64(len(data)))
	if err != nil {
		return spi.BlobRef{}, err
	}
	req, err := s.newPresignedRequest(ctx, http.MethodPut, presigned.URL, presigned.Headers, data)
	if err != nil {
		return spi.BlobRef{}, err
	}
	if req.Header.Get("Content-Type") == "" {
		req.Header.Set("Content-Type", contentType)
	}
	resp, err := s.adapter.cfg.HTTPClient.Do(req)
	if err != nil {
		return spi.BlobRef{}, fmt.Errorf("nibadapter: put blob %s: %w", digest, err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return spi.BlobRef{}, blobStatusError("put", digest, resp)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	return spi.BlobRef{Digest: digest, SizeBytes: int64(len(data)), ContentType: contentType}, nil
}

// Get downloads and verifies a blob against its expected SHA-256 digest.
func (s *NibBlobStore) Get(ctx context.Context, digest string) ([]byte, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	hexDigest, err := digestHexFromDigest(digest)
	if err != nil {
		return nil, err
	}
	presigned, err := s.presign(ctx, blobKeyForHex(hexDigest), http.MethodGet, hexDigest, 0)
	if err != nil {
		return nil, err
	}
	req, err := s.newPresignedRequest(ctx, http.MethodGet, presigned.URL, presigned.Headers, nil)
	if err != nil {
		return nil, err
	}
	resp, err := s.adapter.cfg.HTTPClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("nibadapter: get blob %s: %w", digest, err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode == http.StatusNotFound {
		return nil, fmt.Errorf("%w: %s", ErrBlobNotFound, digest)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, blobStatusError("get", digest, resp)
	}
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("nibadapter: read blob %s: %w", digest, err)
	}
	if err := verifyDigest(data, hexDigest); err != nil {
		return nil, err
	}
	return data, nil
}

// Stat reads blob metadata through a presigned HEAD URL. Pinned nib's HEAD
// response supplies length and digest headers but may omit Content-Type, so
// BlobRef.ContentType can be empty or backend-supplied.
func (s *NibBlobStore) Stat(ctx context.Context, digest string) (spi.BlobRef, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return spi.BlobRef{}, err
	}
	hexDigest, err := digestHexFromDigest(digest)
	if err != nil {
		return spi.BlobRef{}, err
	}
	presigned, err := s.presign(ctx, blobKeyForHex(hexDigest), http.MethodHead, hexDigest, 0)
	if err != nil {
		return spi.BlobRef{}, err
	}
	req, err := s.newPresignedRequest(ctx, http.MethodHead, presigned.URL, presigned.Headers, nil)
	if err != nil {
		return spi.BlobRef{}, err
	}
	resp, err := s.adapter.cfg.HTTPClient.Do(req)
	if err != nil {
		return spi.BlobRef{}, fmt.Errorf("nibadapter: stat blob %s: %w", digest, err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode == http.StatusNotFound {
		return spi.BlobRef{}, fmt.Errorf("%w: %s", ErrBlobNotFound, digest)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return spi.BlobRef{}, blobStatusError("stat", digest, resp)
	}
	if headerDigest := strings.TrimSpace(resp.Header.Get("X-Nib-Sha256")); headerDigest != "" && !strings.EqualFold(headerDigest, hexDigest) {
		return spi.BlobRef{}, fmt.Errorf("%w: header %s, expected %s", ErrBlobDigestMismatch, headerDigest, hexDigest)
	}
	size := resp.ContentLength
	if size < 0 {
		size = 0
	}
	ref := spi.BlobRef{Digest: digest, SizeBytes: size, ContentType: resp.Header.Get("Content-Type")}
	if err := ref.Validate(); err != nil {
		return spi.BlobRef{}, err
	}
	return ref, nil
}

// Delete removes a blob through the configured namespace-scoped BlobDeleter.
// Pinned nib v0.3.0 has no DELETE blob route, so the adapter never invents a
// presigned DELETE capability. Missing objects are idempotent.
func (s *NibBlobStore) Delete(ctx context.Context, digest string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	hexDigest, err := digestHexFromDigest(digest)
	if err != nil {
		return err
	}
	if s.adapter.cfg.BlobDeleter == nil {
		return ErrBlobDeleteUnsupported
	}
	key := blobKeyForHex(hexDigest)
	if err := s.adapter.cfg.BlobDeleter.DeleteBlob(ctx, key); err != nil {
		if errors.Is(err, ErrBlobNotFound) {
			return nil
		}
		return fmt.Errorf("nibadapter: delete blob %s: %w", digest, err)
	}
	return nil
}

func (s *NibBlobStore) getRawByKey(ctx context.Context, key, digestHex string) ([]byte, error) {
	if strings.TrimSpace(key) == "" {
		return nil, errors.New("nibadapter: artifact blob key is empty")
	}
	if !isSHA256Hex(digestHex) {
		return nil, fmt.Errorf("nibadapter: artifact digest %q is not a valid sha256 digest", digestHex)
	}
	presigned, err := s.presign(ctx, key, http.MethodGet, digestHex, 0)
	if err != nil {
		return nil, err
	}
	req, err := s.newPresignedRequest(ctx, http.MethodGet, presigned.URL, presigned.Headers, nil)
	if err != nil {
		return nil, err
	}
	resp, err := s.adapter.cfg.HTTPClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("nibadapter: get artifact blob %q: %w", key, err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode == http.StatusNotFound {
		return nil, fmt.Errorf("%w: %s", ErrBlobNotFound, key)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, blobStatusError("get", key, resp)
	}
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("nibadapter: read artifact blob %q: %w", key, err)
	}
	if err := verifyDigest(data, digestHex); err != nil {
		return nil, err
	}
	return data, nil
}

func (s *NibBlobStore) presign(ctx context.Context, key, method, digestHex string, sizeBytes int64) (*nibclient.PresignBlobResponse, error) {
	resp, err := s.adapter.transport.PresignBlob(ctx, nibclient.PresignBlobRequest{
		Key:       key,
		Method:    method,
		SHA256:    digestHex,
		SizeBytes: sizeBytes,
	})
	if err != nil {
		return nil, fmt.Errorf("nibadapter: presign blob %q (%s): %w", key, method, err)
	}
	if resp == nil || strings.TrimSpace(resp.URL) == "" {
		return nil, fmt.Errorf("nibadapter: presign blob %q (%s): empty URL", key, method)
	}
	if strings.TrimSpace(resp.Method) != "" && !strings.EqualFold(strings.TrimSpace(resp.Method), method) {
		return nil, fmt.Errorf("nibadapter: presign blob %q: expected method %s, got %s", key, method, resp.Method)
	}
	return resp, nil
}

func (s *NibBlobStore) newPresignedRequest(ctx context.Context, method, rawURL string, headers map[string]string, body []byte) (*http.Request, error) {
	var reader io.Reader
	if body != nil {
		reader = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(ctx, method, rawURL, reader)
	if err != nil {
		return nil, fmt.Errorf("nibadapter: build blob %s request: %w", method, err)
	}
	for key, value := range headers {
		req.Header.Set(key, value)
	}
	return req, nil
}

func blobKeyForHex(digestHex string) string {
	return "ns/nerv/blobs/sha256/" + digestHex
}

func digestHexFromDigest(digest string) (string, error) {
	if err := spi.ValidateDigest(digest); err != nil {
		return "", err
	}
	return strings.TrimPrefix(digest, "sha256:"), nil
}

func sha256Hex(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func verifyDigest(data []byte, expectedHex string) error {
	actualHex := sha256Hex(data)
	if subtle.ConstantTimeCompare([]byte(actualHex), []byte(expectedHex)) != 1 {
		return fmt.Errorf("%w: expected %s, got %s", ErrBlobDigestMismatch, expectedHex, actualHex)
	}
	return nil
}

func isSHA256Hex(value string) bool {
	if len(value) != 64 {
		return false
	}
	for index := 0; index < len(value); index++ {
		char := value[index]
		if (char < '0' || char > '9') && (char < 'a' || char > 'f') {
			return false
		}
	}
	return true
}

func blobStatusError(operation, key string, resp *http.Response) error {
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	message := strings.TrimSpace(string(raw))
	if message == "" {
		return fmt.Errorf("nibadapter: %s blob %s: status %d", operation, key, resp.StatusCode)
	}
	return fmt.Errorf("nibadapter: %s blob %s: status %d: %s", operation, key, resp.StatusCode, message)
}
