package plugin_test

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"go/parser"
	"go/token"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"golang.org/x/tools/go/packages"

	"github.com/lonegunmanb/nerv/internal/lang"
	"github.com/lonegunmanb/nerv/internal/spi"
	"github.com/lonegunmanb/nerv/pkg/plugin"
)

func TestPluginSDK_Adversarial(t *testing.T) {
	// Probe 1: Redaction and MultiMarkerEcho cover output channels and both echo factors.
	// Probe 2: SecretRef, MarkerValidation, and FIFO cover hostile input and quota collisions.
	// Probe 3: ResolverCancellation, ResolverIO, and RegistryValidation use real public entrypoints.
	// Probe 4: SchemaRollback, StaticCopy, and ConcurrentEcho cover failed writes, aliasing, and races.
	// Probe 5: DependencyBoundary parses production imports; ExternalProviderBoundary type-checks an external module; Redaction and ResolverIO cross real I/O seams.
	t.Run("Redaction", testSecretRedaction)
	t.Run("MultiMarkerEcho", testMultiMarkerEcho)
	t.Run("SecretRef", testSecretRef)
	t.Run("MarkerValidation", testMarkerValidation)
	t.Run("FIFO", testEchoFIFO)
	t.Run("ResolverCancellation", testResolverCancellation)
	t.Run("ResolverIO", func(t *testing.T) {
		t.Run("Environment", testEnvResolver)
		t.Run("File", testFileResolver)
	})
	t.Run("RegistryValidation", testRegistryValidation)
	t.Run("SchemaRollback", testSchemaRollback)
	t.Run("ProviderSchemaCollision", testProviderSchemaCollision)
	t.Run("StaticCopy", testStaticResolver)
	t.Run("ConcurrentEcho", testConcurrentEcho)
	t.Run("DependencyBoundary", testDependencyBoundary)
	t.Run("ExternalProviderBoundary", testExternalProviderBoundary)
}

func testSecretRedaction(t *testing.T) {
	t.Parallel()
	const raw = "synthetic-token-29/+/=\n"
	const redacted = "[REDACTED]"
	secret := plugin.NewSecretValue(raw)
	if secret.Value() != raw {
		t.Fatal("explicit Value accessor did not return the fixture")
	}
	wrap := struct{ Secret plugin.SecretValue }{Secret: secret}
	for _, tc := range []struct{ verb, want string }{
		{"%s", redacted}, {"%v", redacted}, {"%+v", redacted}, {"%#v", redacted},
		{"%x", redacted}, {"%X", redacted}, {"%q", redacted},
	} {
		t.Run(tc.verb, func(t *testing.T) {
			got := fmt.Sprintf(tc.verb, secret)
			if got != tc.want {
				t.Errorf("format %s did not emit literal redaction", tc.verb)
			}
		})
	}
	t.Run("Serialization", func(t *testing.T) {
		nestedFmt := fmt.Sprintf("%+v", wrap)
		directString, goString := secret.String(), secret.GoString()
		directLog := secret.LogValue()
		jsonValue, jsonErr := json.Marshal(secret)
		jsonNested, nestedErr := json.Marshal(wrap)
		text, textErr := secret.MarshalText()
		var log bytes.Buffer
		slog.New(slog.NewJSONHandler(&log, nil)).Info("serialize secret", slog.Any("credential", secret))
		var record struct {
			Credential string `json:"credential"`
		}
		logErr := json.Unmarshal(log.Bytes(), &record)
		if nestedFmt != "{Secret:"+redacted+"}" || directString != redacted || goString != redacted {
			t.Error("nested fmt, String, or GoString did not redact")
		}
		if directLog.Kind() != slog.KindString || directLog.String() != redacted ||
			logErr != nil || record.Credential != redacted || strings.Contains(log.String(), "synthetic-token-29") {
			t.Error("LogValue or JSON slog handler did not redact")
		}
		if jsonErr != nil || string(jsonValue) != `"[REDACTED]"` ||
			nestedErr != nil || string(jsonNested) != `{"Secret":"[REDACTED]"}` {
			t.Error("JSON did not encode literal redaction for the value and nested field")
		}
		if textErr != nil || string(text) != redacted {
			t.Error("MarshalText did not emit literal redaction")
		}
	})
	t.Run("PrivateField", func(t *testing.T) {
		const privateRaw = "synthetic-private-credential-29"
		type clientConfig struct {
			credential plugin.SecretValue
		}
		cfg := clientConfig{credential: plugin.NewSecretValue(privateRaw)}
		hexToken := hex.EncodeToString([]byte(privateRaw))
		for _, verb := range []string{"%v", "%+v", "%#v", "%s", "%q", "%x", "%X"} {
			out := fmt.Sprintf(verb, cfg)
			if strings.Contains(out, privateRaw) || strings.Contains(strings.ToLower(out), hexToken) {
				t.Errorf("%s leaked a private SecretValue field: %q", verb, out)
			}
		}
		var log bytes.Buffer
		slog.New(slog.NewJSONHandler(&log, nil)).Info("client", slog.Any("config", cfg))
		if strings.Contains(log.String(), privateRaw) {
			t.Errorf("slog leaked a private SecretValue field: %s", log.String())
		}
		if cfg.credential.Value() != privateRaw {
			t.Error("Value() did not preserve the private credential")
		}
		var zero plugin.SecretValue
		if zero.Value() != "" || fmt.Sprintf("%+v", zero) != redacted {
			t.Errorf("zero SecretValue: Value=%q, format=%q", zero.Value(), fmt.Sprintf("%+v", zero))
		}
	})
}

func testSecretRef(t *testing.T) {
	t.Parallel()
	maxName := strings.Repeat("a", 64)
	for _, tc := range []struct{ ref, want string }{
		{"Gh_01-pat", "Gh_01-pat"}, {"secret.Gh_01-pat", "Gh_01-pat"},
		{" \tsecret.Gh_01-pat.ref\r\n", "Gh_01-pat"}, {"x", "x"}, {"secret." + maxName + ".ref", maxName},
		{"foo.ref", ""}, {"secret.", ""}, {"secret..ref", ""}, {"secret.a.b.c", ""},
		{"../etc/passwd", ""}, {"secret.a\\b.ref", ""}, {"secret. a.ref", ""},
		{"secret.a .ref", ""}, {"secret.a.other", ""}, {"other.a.ref", ""}, {"Secret.a.ref", ""},
		{"secret.a.REF", ""}, {"a.b", ""}, {"aé", ""}, {"a\x00", ""}, {" \t", ""},
		{"secret." + maxName + "a.ref", ""},
	} {
		t.Run(strconv.Quote(tc.ref), func(t *testing.T) {
			got, err := plugin.ParseSecretRef(tc.ref)
			if tc.want == "" {
				if !errors.Is(err, plugin.ErrInvalidSecretRef) {
					t.Errorf("ParseSecretRef(%q) error = %v; want ErrInvalidSecretRef", tc.ref, err)
				}
			} else if err != nil || got != tc.want {
				t.Errorf("ParseSecretRef(%q) = %q, %v; want %q", tc.ref, got, err, tc.want)
			}
		})
	}
	t.Run("InvalidRefRedaction", func(t *testing.T) {
		fixtures := []struct{ label, ref string }{
			{"long PAT", "github_pat_QC_ONLY_" + strings.Repeat("x", 74)},
			{"dotted bearer", "eyJhbGciOiJIUzI1NiJ9." + strings.Repeat("A", 80) + ".signature"},
		}
		dir := t.TempDir()
		file, fileErr := plugin.NewFileSecretResolver(dir)
		static, staticErr := plugin.NewStaticSecretResolver(map[string]string{"present": "value"})
		if fileErr != nil || staticErr != nil || file == nil || static == nil {
			t.Fatalf("resolver fixtures: file error %v, static error %v", fileErr, staticErr)
		}
		env := plugin.NewEnvSecretResolver("QC_")
		for _, fixture := range fixtures {
			t.Run(fixture.label, func(t *testing.T) {
				_, parseErr := plugin.ParseSecretRef(fixture.ref)
				checkInvalidSecretRefError(t, parseErr, fixture.ref)
				for _, tc := range []struct {
					name     string
					resolver plugin.SecretResolver
				}{
					{"Env", env}, {"File", file}, {"Static", static},
				} {
					t.Run(tc.name, func(t *testing.T) {
						got, resolveErr := tc.resolver.Resolve(t.Context(), fixture.ref)
						checkInvalidSecretRefError(t, resolveErr, fixture.ref)
						if got.Value() != "" {
							t.Error("Resolve returned a nonempty secret for an invalid reference")
						}
					})
				}
				_, staticKeyErr := plugin.NewStaticSecretResolver(map[string]string{fixture.ref: "value"})
				checkInvalidSecretRefError(t, staticKeyErr, fixture.ref)
			})
		}
	})
}

func checkInvalidSecretRefError(t *testing.T, err error, submitted string) {
	t.Helper()
	if !errors.Is(err, plugin.ErrInvalidSecretRef) {
		t.Errorf("error = %v; want ErrInvalidSecretRef", err)
	}
	if err == nil {
		t.Fatal("expected an invalid secret reference error")
	}
	printable := fmt.Sprintf("%v %+v %#v %q", err, err, err, err)
	if strings.Contains(printable, submitted) {
		t.Errorf("error leaked the submitted reference: %q", printable)
	}
}

func writeSecretFixture(t *testing.T, dir, name, contents string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, name), []byte(contents), 0o600); err != nil {
		t.Fatal(err)
	}
}

func testEnvResolver(t *testing.T) {
	t.Setenv("NERV_SECRET_GITHUB_PAT", "default-token")
	t.Setenv("PLUGIN_TEST_GITHUB_PAT", "custom-token")
	t.Setenv("PLUGIN_TEST_BLANK", " \t\r\n")
	t.Setenv("PLUGIN_TEST_EMPTY", "")
	t.Setenv("PLUGIN_TEST_MISSING", "restore-on-cleanup")
	if err := os.Unsetenv("PLUGIN_TEST_MISSING"); err != nil {
		t.Fatal(err)
	}
	defaultResolver := plugin.NewEnvSecretResolver("")
	custom := plugin.NewEnvSecretResolver("PLUGIN_TEST_")
	for _, tc := range []struct {
		label, ref, want string
		resolver         plugin.SecretResolver
		wantErr          error
	}{
		{"default prefix", "secret.github-pat.ref", "default-token", defaultResolver, nil},
		{"custom prefix", "secret.GitHub-paT", "custom-token", custom, nil},
		{"blank", "blank", "", custom, plugin.ErrSecretNotFound},
		{"empty", "empty", "", custom, plugin.ErrSecretNotFound},
		{"missing", "missing", "", custom, plugin.ErrSecretNotFound},
		{"invalid", "github-pat.ref", "", custom, plugin.ErrInvalidSecretRef},
	} {
		t.Run(tc.label, func(t *testing.T) {
			got, err := tc.resolver.Resolve(t.Context(), tc.ref)
			checkResolved(t, got, err, tc.want, tc.wantErr)
		})
	}
}

func testFileResolver(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	const raw = "  file-token \t"
	writeSecretFixture(t, dir, "github-pat", raw+"\r\n")
	writeSecretFixture(t, dir, "empty", "")
	writeSecretFixture(t, dir, "newline-only", "\r\n")
	resolver, err := plugin.NewFileSecretResolver(dir)
	if err != nil || resolver == nil {
		t.Fatalf("NewFileSecretResolver with real directory = %v", err)
	}
	for _, tc := range []struct {
		ref, want string
		wantErr   error
	}{
		{"secret.github-pat.ref", raw, nil}, {"empty", "", plugin.ErrSecretNotFound},
		{"newline-only", "", plugin.ErrSecretNotFound}, {"missing", "", plugin.ErrSecretNotFound},
		{"../outside", "", plugin.ErrInvalidSecretRef},
	} {
		t.Run(tc.ref, func(t *testing.T) {
			got, err := resolver.Resolve(t.Context(), tc.ref)
			checkResolved(t, got, err, tc.want, tc.wantErr)
		})
	}
	t.Run("RejectBlankDirectory", func(t *testing.T) {
		_, emptyErr := plugin.NewFileSecretResolver("")
		_, blankErr := plugin.NewFileSecretResolver(" \t")
		if emptyErr == nil || blankErr == nil {
			t.Error("NewFileSecretResolver accepted an empty or whitespace-only path")
		}
	})
	t.Run("ExactDirectoryAndWhitespaceContents", func(t *testing.T) {
		root := t.TempDir()
		plain := filepath.Join(root, "secrets")
		spaced := filepath.Join(root, "secrets\u00a0")
		if err := os.Mkdir(plain, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.Mkdir(spaced, 0o700); err != nil {
			t.Fatal(err)
		}
		writeSecretFixture(t, plain, "token", "wrong")
		writeSecretFixture(t, spaced, "token", "right")
		writeSecretFixture(t, plain, "legacy-password", " \t\r\n")
		writeSecretFixture(t, plain, "crlf-only", "\r\n")
		padded, paddedErr := plugin.NewFileSecretResolver(spaced)
		regular, regularErr := plugin.NewFileSecretResolver(plain)
		if paddedErr != nil || regularErr != nil || padded == nil || regular == nil {
			t.Fatalf("resolver fixtures: padded error %v, regular error %v", paddedErr, regularErr)
		}
		token, tokenErr := padded.Resolve(t.Context(), "token")
		password, passwordErr := regular.Resolve(t.Context(), "legacy-password")
		crlfOnly, crlfErr := regular.Resolve(t.Context(), "crlf-only")
		checkResolved(t, token, tokenErr, "right", nil)
		checkResolved(t, password, passwordErr, " \t", nil)
		checkResolved(t, crlfOnly, crlfErr, "", plugin.ErrSecretNotFound)
	})
	t.Run("ZeroValue", func(t *testing.T) {
		var zero plugin.FileSecretResolver
		got, err := zero.Resolve(t.Context(), "token")
		if err == nil || got.Value() != "" {
			t.Errorf("zero FileSecretResolver.Resolve = %q, %v; want an error", got.Value(), err)
		}
	})
}

func testStaticResolver(t *testing.T) {
	t.Parallel()
	input := map[string]string{" \tsecret.github-pat.ref ": "original-token"}
	resolver, err := plugin.NewStaticSecretResolver(input)
	if err != nil || resolver == nil {
		t.Fatalf("NewStaticSecretResolver for valid input = %v", err)
	}
	delete(input, " \tsecret.github-pat.ref ")
	input["github-pat"] = "mutated"
	input["new"] = "added"
	bare, bareErr := resolver.Resolve(t.Context(), "github-pat")
	qualified, qualifiedErr := resolver.Resolve(t.Context(), "secret.github-pat.ref")
	added, addedErr := resolver.Resolve(t.Context(), "new")
	invalid, invalidErr := resolver.Resolve(t.Context(), "github-pat.ref")
	_, badKeyErr := plugin.NewStaticSecretResolver(map[string]string{"github-pat.ref": "ignored"})
	checkResolved(t, bare, bareErr, "original-token", nil)
	checkResolved(t, qualified, qualifiedErr, "original-token", nil)
	checkResolved(t, added, addedErr, "", plugin.ErrSecretNotFound)
	checkResolved(t, invalid, invalidErr, "", plugin.ErrInvalidSecretRef)
	if !errors.Is(badKeyErr, plugin.ErrInvalidSecretRef) {
		t.Errorf("invalid static key error = %v; want ErrInvalidSecretRef", badKeyErr)
	}
}

func checkResolved(t *testing.T, value plugin.SecretValue, err error, want string, wantErr error) {
	t.Helper()
	if !errors.Is(err, wantErr) {
		t.Errorf("Resolve error = %v; want %v", err, wantErr)
	}
	if value.Value() != want {
		t.Error("Resolve returned an unexpected secret value")
	}
}

func testResolverCancellation(t *testing.T) {
	t.Setenv("PLUGIN_TEST_PRESENT", "env-token")
	dir := t.TempDir()
	writeSecretFixture(t, dir, "present", "file-token")
	file, fileErr := plugin.NewFileSecretResolver(dir)
	static, staticErr := plugin.NewStaticSecretResolver(map[string]string{"present": "static-token"})
	if fileErr != nil || staticErr != nil || file == nil || static == nil {
		t.Fatalf("resolver fixtures: file error %v, static error %v", fileErr, staticErr)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	for _, tc := range []struct {
		name     string
		resolver plugin.SecretResolver
	}{
		{"Env", plugin.NewEnvSecretResolver("PLUGIN_TEST_")}, {"File", file}, {"Static", static},
	} {
		t.Run(tc.name, func(t *testing.T) {
			present, presentErr := tc.resolver.Resolve(ctx, "present")
			invalid, invalidErr := tc.resolver.Resolve(ctx, "bad.ref")
			checkResolved(t, present, presentErr, "", context.Canceled)
			checkResolved(t, invalid, invalidErr, "", context.Canceled)
		})
	}
}

const (
	trustedBot = "bot-42"
	origin     = "nerv:unit.1_a"
)

func markerBody(originID, operationID string) string {
	return "<!-- nerv:origin=" + originID + " nerv:op=" + operationID + " -->"
}

func newEchoGuard(t *testing.T, opts plugin.EchoGuardOptions) *plugin.EchoGuard {
	t.Helper()
	guard, err := plugin.NewEchoGuard(opts)
	if err != nil || guard == nil {
		t.Fatalf("NewEchoGuard with valid options = %v", err)
	}
	return guard
}

func testMultiMarkerEcho(t *testing.T) {
	t.Parallel()
	forged := markerBody(origin, "untracked-op")
	real := markerBody(origin, "tracked-op")
	wrongOrigin := markerBody("other", "tracked-op")
	malformed := markerBody("fake--origin", "ignored") + markerBody(origin, "tracked--op") +
		"<!-- nerv:origin=" + origin + " --><!-- nerv:op=tracked-op -->"
	body := malformed + "\n> Quoted external comment: " + forged + "\nRecorded response\n" + real
	t.Run("Extract", func(t *testing.T) {
		got := plugin.ExtractAllMarkers(body)
		firstOrigin, firstOp, ok := plugin.ExtractMarkers(body)
		empty := plugin.ExtractAllMarkers(malformed)
		_, _, invalidOK := plugin.ExtractMarkers(malformed)
		want := []plugin.Marker{{OriginID: origin, OperationID: "untracked-op"}, {OriginID: origin, OperationID: "tracked-op"}}
		if !slices.Equal(got, want) {
			t.Errorf("ExtractAllMarkers = %v; want %v", got, want)
		}
		if !ok || firstOrigin != origin || firstOp != "untracked-op" {
			t.Errorf("ExtractMarkers = %q, %q, %t; want first legal marker", firstOrigin, firstOp, ok)
		}
		if empty == nil || len(empty) != 0 || invalidOK {
			t.Errorf("malformed marker extraction: all = %#v, first ok = %t", empty, invalidOK)
		}
	})
	t.Run("SenderAndOperation", func(t *testing.T) {
		guard := newEchoGuard(t, plugin.EchoGuardOptions{
			OriginID: origin, TrustedSenderIDs: []string{" \t", " " + trustedBot + " ", " " + trustedBot + " "},
		})
		before := guard.IsSelfEcho(trustedBot, real)
		recordErr := guard.RecordOperation("tracked-op")
		for _, tc := range []struct {
			label, sender, payload string
			want                   bool
		}{
			{"quoted marker before real one", trustedBot, body, true},
			{"untrusted sender", "human", body, false}, {"empty sender", "", real, false},
			{"blank sender", " \t", real, false}, {"case differs", "BOT-42", real, false},
			{"unknown operation", trustedBot, forged, false}, {"wrong origin", trustedBot, wrongOrigin, false},
			{"no marker", trustedBot, "ordinary text", false}, {"only malformed pairs", trustedBot, malformed, false},
			{"factors from different pairs", trustedBot, forged + wrongOrigin, false},
		} {
			t.Run(tc.label, func(t *testing.T) {
				got := guard.IsSelfEcho(tc.sender, tc.payload)
				if before || recordErr != nil {
					t.Fatalf("unexpected tracking setup: echoed before record = %t, record error = %v", before, recordErr)
				}
				if got != tc.want {
					t.Errorf("IsSelfEcho = %t; want %t", got, tc.want)
				}
			})
		}
	})
	t.Run("AnyOriginWhenUnset", func(t *testing.T) {
		guard := newEchoGuard(t, plugin.EchoGuardOptions{TrustedSenderIDs: []string{trustedBot}})
		err := guard.RecordOperation("tracked-op")
		matched := guard.IsSelfEcho(trustedBot, wrongOrigin)
		untrusted := guard.IsSelfEcho("human", wrongOrigin)
		if err != nil || !matched || untrusted {
			t.Errorf("unset origin: record error = %v, trusted = %t, untrusted = %t", err, matched, untrusted)
		}
	})
}

func testMarkerValidation(t *testing.T) {
	t.Parallel()
	t.Run("WireFormat", func(t *testing.T) {
		maxID := "X" + strings.Repeat("a", 127)
		got, err := plugin.FormatMarkers(origin, maxID)
		if err != nil || got != markerBody(origin, maxID) {
			t.Errorf("FormatMarkers = %q, %v; want %q", got, err, markerBody(origin, maxID))
		}
	})
	for _, id := range []string{"", " ", "a b", "a--b", "a-->b", "a/b", "aé", strings.Repeat("x", 129)} {
		t.Run(strconv.Quote(id), func(t *testing.T) {
			guard := newEchoGuard(t, plugin.EchoGuardOptions{TrustedSenderIDs: []string{trustedBot}, MaxTrackedOps: 1})
			seedErr := guard.RecordOperation("tracked-op")
			_, formatOriginErr := plugin.FormatMarkers(id, "valid-op")
			_, formatOpErr := plugin.FormatMarkers(origin, id)
			var originErr error
			if id != "" { // The empty OriginID option intentionally means any origin.
				_, originErr = plugin.NewEchoGuard(plugin.EchoGuardOptions{OriginID: id})
			}
			recordErr := guard.RecordOperation(id)
			stillTracked := guard.IsSelfEcho(trustedBot, markerBody(origin, "tracked-op"))
			if formatOriginErr == nil || formatOpErr == nil || recordErr == nil || (id != "" && originErr == nil) {
				t.Errorf("invalid ID %q: format origin = %v, format op = %v, guard origin = %v, record = %v",
					id, formatOriginErr, formatOpErr, originErr, recordErr)
			}
			if seedErr != nil || !stillTracked {
				t.Errorf("valid record lost after invalid input: seed error = %v, retained = %t", seedErr, stillTracked)
			}
		})
	}
	t.Run("NegativeLimit", func(t *testing.T) {
		_, err := plugin.NewEchoGuard(plugin.EchoGuardOptions{MaxTrackedOps: -1})
		if err == nil {
			t.Error("NewEchoGuard accepted negative capacity")
		}
	})
	t.Run("ZeroValueGuard", func(t *testing.T) {
		var guard plugin.EchoGuard
		if guard.IsSelfEcho(trustedBot, markerBody(origin, "zero-op")) {
			t.Error("zero EchoGuard must not trust senders")
		}
		if err := guard.RecordOperation("zero-op"); err != nil {
			t.Fatalf("zero EchoGuard RecordOperation = %v", err)
		}
	})
}

func testEchoFIFO(t *testing.T) {
	t.Parallel()
	guard := newEchoGuard(t, plugin.EchoGuardOptions{MaxTrackedOps: 2, TrustedSenderIDs: []string{trustedBot}})
	seen := func(id string) bool { return guard.IsSelfEcho(trustedBot, markerBody(origin, id)) }
	op1, op2, op3 := "op-1", "op-2", "op-3"
	recordErr := errors.Join(guard.RecordOperation(op1), guard.RecordOperation(op1), guard.RecordOperation(op2))
	atCapacity := [3]bool{seen(op1), seen(op2), seen(op3)}
	duplicateErr := guard.RecordOperation(op1)
	afterDuplicate := [3]bool{seen(op1), seen(op2), seen(op3)}
	thirdErr := guard.RecordOperation(op3)
	afterThird := [3]bool{seen(op1), seen(op2), seen(op3)}
	reinsertErr := guard.RecordOperation(op1)
	afterReinsert := [3]bool{seen(op1), seen(op2), seen(op3)}
	if err := errors.Join(recordErr, duplicateErr, thirdErr, reinsertErr); err != nil {
		t.Fatalf("valid RecordOperation calls failed: %v", err)
	}
	for _, tc := range []struct {
		stage     string
		got, want [3]bool
	}{
		{"at capacity", atCapacity, [3]bool{true, true, false}},
		{"after duplicate at capacity", afterDuplicate, [3]bool{true, true, false}},
		{"after new operation", afterThird, [3]bool{false, true, true}},
		{"after reinsert", afterReinsert, [3]bool{true, false, true}},
	} {
		if tc.got != tc.want {
			t.Errorf("%s: membership of op-1, op-2, op-3 = %v; want %v", tc.stage, tc.got, tc.want)
		}
	}
}

func TestEchoGuard_DefaultCapacity(t *testing.T) {
	t.Parallel()
	const capacity = 8192
	guard := newEchoGuard(t, plugin.EchoGuardOptions{TrustedSenderIDs: []string{trustedBot}})
	var setupErr error
	for i := 1; i <= capacity; i++ {
		if err := guard.RecordOperation("op-" + strconv.Itoa(i)); err != nil && setupErr == nil {
			setupErr = err
		}
	}
	seen := func(id int) bool { return guard.IsSelfEcho(trustedBot, markerBody(origin, "op-"+strconv.Itoa(id))) }
	firstAtCapacity := seen(1)
	overflowErr := guard.RecordOperation("op-" + strconv.Itoa(capacity+1))
	afterOverflow := [3]bool{seen(1), seen(2), seen(capacity + 1)}
	if setupErr != nil || overflowErr != nil {
		t.Fatalf("RecordOperation at default capacity: setup = %v, overflow = %v", setupErr, overflowErr)
	}
	if !firstAtCapacity || afterOverflow != [3]bool{false, true, true} {
		t.Errorf("default FIFO: retained first at capacity = %t; after overflow (oldest, next, newest) = %v", firstAtCapacity, afterOverflow)
	}
}

func testConcurrentEcho(t *testing.T) {
	t.Parallel()
	const workers = 24
	guard := newEchoGuard(t, plugin.EchoGuardOptions{MaxTrackedOps: workers + 1, TrustedSenderIDs: []string{trustedBot}})
	seedErr := guard.RecordOperation("anchor")
	anchorBody := markerBody(origin, "anchor")
	start := make(chan struct{})
	var wg sync.WaitGroup
	var results [workers]struct {
		err                          error
		before, after, trustedAnchor bool
	}
	for i := range workers {
		wg.Go(func() {
			id := "parallel-" + strconv.Itoa(i)
			body := markerBody(origin, id)
			<-start
			results[i].before = guard.IsSelfEcho(trustedBot, body)
			results[i].err = errors.Join(guard.RecordOperation(id), guard.RecordOperation("anchor"))
			results[i].after = guard.IsSelfEcho(trustedBot, body)
			results[i].trustedAnchor = guard.IsSelfEcho(trustedBot, anchorBody)
		})
	}
	close(start)
	wg.Wait()
	if seedErr != nil {
		t.Fatal(seedErr)
	}
	for i, result := range results {
		id := "parallel-" + strconv.Itoa(i)
		retained := guard.IsSelfEcho(trustedBot, markerBody(origin, id))
		if result.err != nil || result.before || !result.after || !result.trustedAnchor || !retained {
			t.Errorf("worker %d: error=%v before=%t after=%t anchor=%t retained=%t", i, result.err, result.before, result.after, result.trustedAnchor, retained)
		}
	}
}

type fixtureProvider struct {
	name         string
	schemas      []lang.BlockSchema
	pollSpec     spi.CollectorSpec
	pollDeps     plugin.ProviderDeps
	actionType   string
	actionConfig []byte
	actionDeps   plugin.ProviderDeps
}

type fixtureActionHandler struct{}

func (*fixtureActionHandler) Execute(context.Context, spi.ActionRequest) (spi.ActionReceipt, error) {
	return spi.ActionReceipt{OperationID: "fixture-operation"}, nil
}
func (*fixtureActionHandler) Reconcile(context.Context, string, string) (spi.ActionReceipt, error) {
	return spi.ActionReceipt{OperationID: "fixture-operation"}, nil
}

func (p *fixtureProvider) Name() string                { return p.name }
func (p *fixtureProvider) Schemas() []lang.BlockSchema { return p.schemas }
func (p *fixtureProvider) NewPoller(spec spi.CollectorSpec, deps plugin.ProviderDeps) (plugin.PollFunc, error) {
	p.pollSpec, p.pollDeps = spec, deps
	return func(_ context.Context, cursor string) (plugin.PollResult, error) {
		return plugin.PollResult{NextCursor: cursor + ":fixture"}, nil
	}, nil
}
func (p *fixtureProvider) NewActionHandler(actionType string, cfgJSON []byte, deps plugin.ProviderDeps) (plugin.ActionHandler, error) {
	p.actionType, p.actionConfig, p.actionDeps = actionType, append([]byte(nil), cfgJSON...), deps
	return &fixtureActionHandler{}, nil
}

func signalSchema(provider, typ string) lang.BlockSchema {
	return lang.BlockSchema{
		Kind: lang.KindSignal, Provider: provider, TypeName: provider + "_" + typ,
		Execution: spi.ExecutionPureNetworkIO,
	}
}

func testRegistryValidation(t *testing.T) {
	t.Parallel()
	valid := signalSchema("alpha", "event")
	foreign := signalSchema("other", "event")
	for _, schema := range []lang.BlockSchema{valid, foreign} {
		if err := schema.Validate(); err != nil {
			t.Fatalf("fixture schema %q must be independently valid: %v", schema.TypeName, err)
		}
	}
	invalid := valid
	invalid.Kind = "unknown"
	var typedNil *fixtureProvider
	for _, tc := range []struct {
		label    string
		provider plugin.Provider
		name     string
	}{
		{"nil", nil, ""},
		{"typed nil", typedNil, ""},
		{"empty", &fixtureProvider{}, ""},
		{"leading space", &fixtureProvider{name: " alpha"}, " alpha"},
		{"trailing space", &fixtureProvider{name: "alpha "}, "alpha "},
		{"foreign schema", &fixtureProvider{name: "alpha", schemas: []lang.BlockSchema{valid, foreign}}, "alpha"},
		{"invalid schema", &fixtureProvider{name: "alpha", schemas: []lang.BlockSchema{valid, invalid}}, "alpha"},
		{"duplicate key", &fixtureProvider{name: "alpha", schemas: []lang.BlockSchema{valid, valid}}, "alpha"},
	} {
		t.Run(tc.label, func(t *testing.T) {
			registry := plugin.NewRegistry()
			before := registry.Names()
			err := registry.Register(tc.provider)
			_, found := registry.Get(tc.name)
			after := registry.Names()
			if err == nil || found || len(before) != 0 || len(after) != 0 {
				t.Errorf("invalid registration: error = %v, found = %t, before = %v, after = %v", err, found, before, after)
			}
		})
	}
}

func TestProvider_FactoryContract(t *testing.T) {
	t.Parallel()
	providerFixture := &fixtureProvider{name: "factory"}
	var provider plugin.Provider = providerFixture
	spec := spi.CollectorSpec{ID: "collector-29", Provider: "factory", SignalType: "factory_event", ConfigJSON: []byte(`{"mode":"test"}`)}
	secrets := plugin.NewEnvSecretResolver("FACTORY_")
	echo := newEchoGuard(t, plugin.EchoGuardOptions{TrustedSenderIDs: []string{trustedBot}})
	client := &http.Client{Timeout: time.Second}
	now := time.Unix(29, 0).UTC()
	deps := plugin.ProviderDeps{Secrets: secrets, Echo: echo, HTTPClient: client, Now: func() time.Time { return now }}
	actionConfig := []byte(`{"target":"fixture"}`)

	poller, pollErr := provider.NewPoller(spec, deps)
	pollResult, pollCallErr := poller(t.Context(), "cursor-29")
	handler, actionErr := provider.NewActionHandler("fixture_action", actionConfig, deps)
	receipt, executeErr := handler.Execute(t.Context(), spi.ActionRequest{})
	if pollErr != nil || pollCallErr != nil || pollResult.NextCursor != "cursor-29:fixture" {
		t.Errorf("NewPoller result = %+v, factory error = %v, call error = %v", pollResult, pollErr, pollCallErr)
	}
	if providerFixture.pollSpec.ID != spec.ID || providerFixture.pollSpec.Provider != spec.Provider ||
		!bytes.Equal(providerFixture.pollSpec.ConfigJSON, spec.ConfigJSON) ||
		providerFixture.pollDeps.Secrets != secrets || providerFixture.pollDeps.Echo != echo ||
		providerFixture.pollDeps.HTTPClient != client || providerFixture.pollDeps.Now() != now {
		t.Error("NewPoller did not preserve its spec and injected dependencies")
	}
	if actionErr != nil || handler == nil || executeErr != nil || receipt.OperationID != "fixture-operation" {
		t.Errorf("NewActionHandler returned handler=%T, error=%v; Execute receipt=%+v, error=%v", handler, actionErr, receipt, executeErr)
	}
	if providerFixture.actionType != "fixture_action" || !bytes.Equal(providerFixture.actionConfig, actionConfig) ||
		providerFixture.actionDeps.Secrets != secrets || providerFixture.actionDeps.Echo != echo ||
		providerFixture.actionDeps.HTTPClient != client || providerFixture.actionDeps.Now() != now {
		t.Error("NewActionHandler did not preserve its action arguments and injected dependencies")
	}
}

func TestRegistry_RegistrationAndAssembly(t *testing.T) {
	t.Parallel()
	registry, other := plugin.NewRegistry(), plugin.NewRegistry()
	signal := signalSchema("alpha", "shared")
	reflex := signal
	reflex.Kind, reflex.Idempotency = lang.KindReflex, spi.IdempotencyIdempotent
	zeta := signalSchema("zeta", "event")
	alphaProvider := &fixtureProvider{name: "alpha", schemas: []lang.BlockSchema{signal, reflex}}
	zetaProvider := &fixtureProvider{name: "zeta", schemas: []lang.BlockSchema{zeta}}
	for _, schema := range []lang.BlockSchema{signal, reflex, zeta} {
		if err := schema.Validate(); err != nil {
			t.Fatalf("fixture schema %q (%s) is invalid: %v", schema.TypeName, schema.Kind, err)
		}
	}
	initial := registry.Names()
	zetaErr, alphaErr := registry.Register(zetaProvider), registry.Register(alphaProvider)
	dupErr := registry.Register(&fixtureProvider{name: "alpha"})
	got, found := registry.Get("alpha")
	missing, missingOK := registry.Get("missing")
	_, otherFound := other.Get("alpha")
	names, otherNames := registry.Names(), other.Names()
	langRegistry := lang.NewSchemaRegistry()
	rejectNilErr := registry.RegisterSchemas(nil)
	assemblyErr := registry.RegisterSchemas(langRegistry)
	if zetaErr != nil || alphaErr != nil || !errors.Is(dupErr, plugin.ErrProviderAlreadyRegistered) {
		t.Fatalf("provider registration errors: zeta = %v, alpha = %v, duplicate = %v", zetaErr, alphaErr, dupErr)
	}
	if !found || got != alphaProvider || missingOK || missing != nil || otherFound {
		t.Error("Get returned the wrong provider, found a missing provider, or leaked into another instance")
	}
	if initial == nil || len(initial) != 0 || otherNames == nil || len(otherNames) != 0 ||
		!slices.Equal(names, []string{"alpha", "zeta"}) {
		t.Errorf("Names: initial = %#v, registered = %#v, independent registry = %#v", initial, names, otherNames)
	}
	if rejectNilErr == nil || assemblyErr != nil {
		t.Fatalf("RegisterSchemas: nil destination error = %v, fresh destination error = %v", rejectNilErr, assemblyErr)
	}
	for _, schema := range []lang.BlockSchema{signal, reflex, zeta} {
		checkSchema(t, langRegistry, schema)
	}
}

func testSchemaRollback(t *testing.T) {
	t.Parallel()
	registry := plugin.NewRegistry()
	early := signalSchema("alpha", "event")
	lateFirst := signalSchema("zeta", "first")
	lateConflict := signalSchema("zeta", "conflict")
	lateAfter := signalSchema("zeta", "after")
	existing := lateConflict
	existing.MaxTimeout = 1 // Distinguish the incumbent from the provider's proposed duplicate.
	unrelated := signalSchema("preexisting", "event")
	dest := lang.NewSchemaRegistry()
	for _, schema := range []lang.BlockSchema{existing, unrelated} {
		if err := dest.Register(schema); err != nil {
			t.Fatalf("cannot seed destination: %v", err)
		}
		checkSchema(t, dest, schema)
	}
	for _, schema := range []lang.BlockSchema{early, lateFirst, lateAfter} {
		if _, present := dest.Lookup(schema.Kind, schema.TypeName); present {
			t.Fatalf("unexpected fixture entry %q before assembly", schema.TypeName)
		}
	}
	registerErr := errors.Join(
		registry.Register(&fixtureProvider{name: "zeta", schemas: []lang.BlockSchema{lateFirst, lateConflict, lateAfter}}),
		registry.Register(&fixtureProvider{name: "alpha", schemas: []lang.BlockSchema{early}}),
	)
	conflictErr := registry.RegisterSchemas(dest)
	retry := lang.NewSchemaRegistry()
	retryErr := registry.RegisterSchemas(retry)
	if registerErr != nil || conflictErr == nil || retryErr != nil {
		t.Fatalf("register error = %v, first assembly error = %v, clean retry error = %v", registerErr, conflictErr, retryErr)
	}
	for _, schema := range []lang.BlockSchema{early, lateFirst, lateAfter} {
		if _, present := dest.Lookup(schema.Kind, schema.TypeName); present {
			t.Errorf("failed RegisterSchemas partially installed %q", schema.TypeName)
		}
	}
	checkSchema(t, dest, existing)
	checkSchema(t, dest, unrelated)
	for _, schema := range []lang.BlockSchema{early, lateFirst, lateConflict, lateAfter} {
		checkSchema(t, retry, schema)
	}
}

func testProviderSchemaCollision(t *testing.T) {
	t.Parallel()
	registry := plugin.NewRegistry()
	unique := signalSchema("alpha", "unique")
	collisionAlpha := signalSchema("alpha", "shared")
	distinctBeta := signalSchema("beta", "distinct")
	// Register beta with a valid snapshot, then expose the provider-to-provider collision
	// through its public Schemas method. This keeps both providers successfully registered
	// while exercising assembly's full preflight against a changing provider declaration.
	beta := &fixtureProvider{name: "beta", schemas: []lang.BlockSchema{signalSchema("beta", "initial")}}
	registerErr := errors.Join(
		registry.Register(&fixtureProvider{name: "alpha", schemas: []lang.BlockSchema{unique, collisionAlpha}}),
		registry.Register(beta),
	)
	beta.schemas = []lang.BlockSchema{collisionAlpha, distinctBeta}
	dest := lang.NewSchemaRegistry()
	assemblyErr := registry.RegisterSchemas(dest)
	if registerErr != nil || assemblyErr == nil {
		t.Fatalf("provider registration error = %v, source collision assembly error = %v", registerErr, assemblyErr)
	}
	for _, schema := range []lang.BlockSchema{unique, collisionAlpha, distinctBeta} {
		if _, found := dest.Lookup(schema.Kind, schema.TypeName); found {
			t.Errorf("failed source-collision assembly partially installed %q from provider %q", schema.TypeName, schema.Provider)
		}
	}
}

func checkSchema(t *testing.T, dest *lang.SchemaRegistry, want lang.BlockSchema) {
	t.Helper()
	got, found := dest.Lookup(want.Kind, want.TypeName)
	if !found || !reflect.DeepEqual(got, want) {
		t.Errorf("lookup %s %q = %+v, %t; want %+v", want.Kind, want.TypeName, got, found, want)
	}
}

func testDependencyBoundary(t *testing.T) {
	t.Parallel()
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatal(err)
	}
	files := token.NewFileSet()
	count := 0
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		count++
		source, err := parser.ParseFile(files, name, nil, parser.ImportsOnly)
		if err != nil {
			t.Fatal(err)
		}
		for _, spec := range source.Imports {
			path, err := strconv.Unquote(spec.Path.Value)
			if err != nil {
				t.Fatal(err)
			}
			segments := "/" + path + "/"
			if strings.Contains(segments, "/internal/runtime/") || strings.Contains(segments, "/internal/store/") ||
				strings.HasPrefix(segments, "/modernc.org/sqlite/") || strings.Contains(segments, "/nib/") {
				t.Errorf("%s imports prohibited package %q", files.Position(spec.Pos()), path)
			}
		}
	}
	if count == 0 {
		t.Fatal("no production source files inspected")
	}
}

func testExternalProviderBoundary(t *testing.T) {
	t.Parallel()
	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(t.TempDir(), "external provider")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	goMod := fmt.Sprintf("module example.com/nerv-external-provider\n\ngo 1.27\n\nrequire github.com/lonegunmanb/nerv v0.0.0\n\nreplace github.com/lonegunmanb/nerv => %q\n", filepath.ToSlash(root))
	if err := os.WriteFile(filepath.Join(dir, "go.mod"), []byte(goMod), 0o600); err != nil {
		t.Fatal(err)
	}
	const fixture = `package main

import (
	"context"

	"github.com/lonegunmanb/nerv/pkg/plugin"
)

type provider struct{}
type handler struct{}

func (provider) Name() string { return "external" }
func (provider) Schemas() []plugin.BlockSchema {
	return []plugin.BlockSchema{{
		Kind:       plugin.KindSignal,
		Provider:   "external",
		TypeName:   "external_event",
		Execution:  plugin.ExecutionPureNetworkIO,
		Attributes: map[string]plugin.AttrSchema{},
	}}
}
func (provider) NewPoller(spec plugin.CollectorSpec, deps plugin.ProviderDeps) (plugin.PollFunc, error) {
	return func(context.Context, string) (plugin.PollResult, error) {
		return plugin.PollResult{Events: []plugin.EventEnvelope{{SignalType: "external_event"}}, NextCursor: spec.ID}, nil
	}, nil
}
func (provider) NewActionHandler(actionType string, cfgJSON []byte, deps plugin.ProviderDeps) (plugin.ActionHandler, error) {
	return handler{}, nil
}
func (handler) Execute(ctx context.Context, req plugin.ActionRequest) (plugin.ActionReceipt, error) {
	return plugin.ActionReceipt{OperationID: req.ActionType, Status: plugin.ActionStatusSucceeded}, nil
}
func (handler) Reconcile(ctx context.Context, operationID, remoteRef string) (plugin.ActionReceipt, error) {
	return plugin.ActionReceipt{OperationID: operationID, RemoteRef: remoteRef, Status: plugin.ActionStatusSucceeded}, nil
}

var _ plugin.Provider = provider{}
var _ plugin.ActionHandler = handler{}

func main() {
	registry := plugin.NewRegistry()
	if err := registry.Register(provider{}); err != nil {
		panic(err)
	}
	dest := &plugin.SchemaRegistry{}
	if err := registry.RegisterSchemas(dest); err != nil {
		panic(err)
	}
	if _, ok := dest.Lookup(plugin.KindSignal, "external_event"); !ok {
		panic("external_event was not registered")
	}
	registered, ok := registry.Get("external")
	if !ok {
		panic("external provider was not registered")
	}
	poller, err := registered.NewPoller(plugin.CollectorSpec{ID: "collector-1", Provider: "external", SignalType: "external_event"}, plugin.ProviderDeps{})
	if err != nil {
		panic(err)
	}
	result, err := poller(context.Background(), "")
	if err != nil || len(result.Events) != 1 || result.Events[0].SignalType != "external_event" || result.NextCursor != "collector-1" {
		panic("unexpected PollResult")
	}
	actionHandler, err := registered.NewActionHandler("external_action", nil, plugin.ProviderDeps{})
	if err != nil {
		panic(err)
	}
	receipt, err := actionHandler.Execute(context.Background(), plugin.ActionRequest{ActionType: "external_action"})
	if err != nil || receipt.Status != plugin.ActionStatusSucceeded {
		panic("unexpected Execute receipt")
	}
	reconciled, err := actionHandler.Reconcile(context.Background(), "op-1", "remote-1")
	if err != nil || reconciled.RemoteRef != "remote-1" {
		panic("unexpected Reconcile receipt")
	}
}
`
	fixturePath := filepath.Join(dir, "main.go")
	if err := os.WriteFile(fixturePath, []byte(fixture), 0o600); err != nil {
		t.Fatal(err)
	}
	source, err := parser.ParseFile(token.NewFileSet(), fixturePath, nil, parser.ImportsOnly)
	if err != nil {
		t.Fatal(err)
	}
	for _, spec := range source.Imports {
		path, err := strconv.Unquote(spec.Path.Value)
		if err != nil {
			t.Fatal(err)
		}
		if path != "context" && path != "github.com/lonegunmanb/nerv/pkg/plugin" {
			t.Errorf("external fixture imports non-public package %q", path)
		}
	}
	cfg := &packages.Config{
		Mode: packages.NeedName | packages.NeedTypes | packages.NeedSyntax,
		Dir:  dir,
		Env:  append(os.Environ(), "GOWORK=off", "GOPACKAGESDRIVER=off", "GOFLAGS=-mod=mod", "GOPROXY=off", "GOSUMDB=off"),
	}
	pkgs, loadErr := packages.Load(cfg, ".")
	if loadErr != nil || len(pkgs) != 1 {
		t.Fatalf("external provider fixture load: packages=%d, err=%v", len(pkgs), loadErr)
	}
	if errs := pkgs[0].Errors; len(errs) != 0 {
		t.Fatalf("external provider fixture type-check failed: %v", errs)
	}
}
