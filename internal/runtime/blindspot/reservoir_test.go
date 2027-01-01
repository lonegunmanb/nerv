package blindspot_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/lonegunmanb/nerv/internal/runtime/blindspot"
	"github.com/lonegunmanb/nerv/internal/runtime/local"
	"github.com/lonegunmanb/nerv/internal/store"
)

func TestLifecycleAndBlindspot_Adversarial(t *testing.T) {
	t.Run("Probe3_AlgorithmRAndQuota", testAlgorithmRAndQuota)
	t.Run("Probe4_RedactionUTF8AndSQLiteRestart", testRedactionUTF8AndSQLiteRestart)
	t.Run("Probe5_ForbiddenImports", testForbiddenImports)
}

func testAlgorithmRAndQuota(t *testing.T) {
	ctx := t.Context()
	cfg := blindspot.ReservoirConfig{
		Capacity:            32,
		MaxSamplesPerMinute: 5000,
		MaxExcerptBytes:     512,
		Seed:                42,
		Now:                 reservoirEpoch,
	}
	run := func(t *testing.T) []blindspot.BlindspotSample {
		t.Helper()
		s := store.NewMemStore()
		t.Cleanup(func() { must(t, s.Close()) })
		r, err := blindspot.NewReservoir(s, cfg)
		must(t, err)
		for i := 0; i < 1000; i++ {
			sample := blindspot.BlindspotSample{
				SignalID:       fmt.Sprintf("sig-%04d", i),
				SignalType:     "wild",
				ResourceKey:    fmt.Sprintf("key-%04d", i),
				ObservedAt:     reservoirEpoch().Add(time.Duration(i) * time.Second),
				PayloadExcerpt: fmt.Sprintf("payload-%04d", i),
			}
			_, err := r.ObserveUnmatched(ctx, "global", sample)
			must(t, err)
		}
		samples, seen, dropped, err := r.ListSamples(ctx, "global", 0)
		must(t, err)
		if len(samples) != 32 || seen != 1000 || dropped != 0 {
			t.Fatalf("reservoir state: len=%d seen=%d dropped=%d", len(samples), seen, dropped)
		}
		limited, _, _, err := r.ListSamples(ctx, "global", 5)
		must(t, err)
		if !reflect.DeepEqual(limited, samples[:5]) {
			t.Fatalf("limited samples = %v, want first 5 of %v", limited, samples)
		}
		for i := 1; i < len(samples); i++ {
			if samples[i-1].ObservedAt.Before(samples[i].ObservedAt) {
				t.Fatalf("samples not ordered by ObservedAt DESC: %+v then %+v", samples[i-1], samples[i])
			}
		}
		return samples
	}
	first := run(t)
	second := run(t)
	if !reflect.DeepEqual(first, second) {
		t.Fatalf("same seed produced different samples:\nfirst=%v\nsecond=%v", first, second)
	}

	now := reservoirEpoch()
	quotaStore := store.NewMemStore()
	t.Cleanup(func() { must(t, quotaStore.Close()) })
	quota, err := blindspot.NewReservoir(quotaStore, blindspot.ReservoirConfig{
		Capacity:            16,
		MaxSamplesPerMinute: 2,
		Seed:                7,
		Now:                 func() time.Time { return now },
	})
	must(t, err)
	for i := 0; i < 5; i++ {
		retained, err := quota.ObserveUnmatched(ctx, "global", blindspot.BlindspotSample{
			SignalID:       fmt.Sprintf("quota-%d", i),
			ObservedAt:     now.Add(time.Duration(i) * time.Millisecond),
			PayloadExcerpt: "payload",
		})
		must(t, err)
		if want := i < 2; retained != want {
			t.Fatalf("observation %d retained=%v, want %v", i, retained, want)
		}
	}
	samples, seen, dropped, err := quota.ListSamples(ctx, "global", 0)
	must(t, err)
	if len(samples) != 2 || seen != 2 || dropped != 3 {
		t.Fatalf("quota state: len=%d seen=%d dropped=%d", len(samples), seen, dropped)
	}
	now = now.Add(61 * time.Second)
	retained, err := quota.ObserveUnmatched(ctx, "global", blindspot.BlindspotSample{
		SignalID:       "quota-after-window",
		ObservedAt:     now,
		PayloadExcerpt: "payload",
	})
	must(t, err)
	if !retained {
		t.Fatal("quota window did not reopen after one minute")
	}
	_, seen, dropped, err = quota.ListSamples(ctx, "global", 0)
	must(t, err)
	if seen != 3 || dropped != 3 {
		t.Fatalf("post-window counters: seen=%d dropped=%d", seen, dropped)
	}
}

func testRedactionUTF8AndSQLiteRestart(t *testing.T) {
	ctx := t.Context()
	sqliteStore, reopen := openSQLiteStore(t)
	cfg := blindspot.ReservoirConfig{
		Capacity:            64,
		MaxSamplesPerMinute: 10000,
		MaxExcerptBytes:     96,
		Seed:                99,
		Now:                 reservoirEpoch,
	}
	reservoir, err := blindspot.NewReservoir(sqliteStore, cfg)
	must(t, err)
	raw := "token=ghp_" + strings.Repeat("a", 24) + " 中文" + strings.Repeat("中", 80)
	retained, err := reservoir.ObserveUnmatched(ctx, "sanitize", blindspot.BlindspotSample{
		SignalID:       "secret-signal",
		SignalType:     "wild",
		ObservedAt:     reservoirEpoch(),
		PayloadExcerpt: raw,
	})
	must(t, err)
	if !retained {
		t.Fatal("first sample was not retained")
	}
	sanitized, _, _, err := reservoir.ListSamples(ctx, "sanitize", 0)
	must(t, err)
	if len(sanitized) != 1 {
		t.Fatalf("sanitized samples = %v", sanitized)
	}
	excerpt := sanitized[0].PayloadExcerpt
	if strings.Contains(excerpt, "ghp_") || !strings.Contains(excerpt, "[REDACTED]") {
		t.Fatalf("credential was not redacted: %q", excerpt)
	}
	if len(excerpt) > cfg.MaxExcerptBytes || !utf8.ValidString(excerpt) {
		t.Fatalf("excerpt truncation invalid: bytes=%d valid_utf8=%v value=%q", len(excerpt), utf8.ValidString(excerpt), excerpt)
	}

	restartInputs := make([]blindspot.BlindspotSample, 1000)
	for i := range restartInputs {
		restartInputs[i] = blindspot.BlindspotSample{
			SignalID:       fmt.Sprintf("restart-%04d", i),
			SignalType:     "wild",
			SignalName:     "noise",
			ResourceKey:    fmt.Sprintf("resource-%04d", i),
			ObservedAt:     reservoirEpoch().Add(time.Duration(i) * time.Second),
			PayloadExcerpt: fmt.Sprintf("unmatched payload %04d", i),
		}
	}
	restartCfg := cfg
	restartCfg.Capacity = 64
	split, err := blindspot.NewReservoir(sqliteStore, restartCfg)
	must(t, err)
	for i := 0; i < 500; i++ {
		_, err := split.ObserveUnmatched(ctx, "restart", restartInputs[i])
		must(t, err)
	}
	sqliteStore = reopen(t)
	splitAfterRestart, err := blindspot.NewReservoir(sqliteStore, restartCfg)
	must(t, err)
	for i := 500; i < 1000; i++ {
		_, err := splitAfterRestart.ObserveUnmatched(ctx, "restart", restartInputs[i])
		must(t, err)
	}
	splitSamples, splitSeen, splitDropped, err := splitAfterRestart.ListSamples(ctx, "restart", 0)
	must(t, err)

	continuousStore := store.NewMemStore()
	t.Cleanup(func() { must(t, continuousStore.Close()) })
	continuous, err := blindspot.NewReservoir(continuousStore, restartCfg)
	must(t, err)
	for _, input := range restartInputs {
		_, err := continuous.ObserveUnmatched(ctx, "restart", input)
		must(t, err)
	}
	continuousSamples, continuousSeen, continuousDropped, err := continuous.ListSamples(ctx, "restart", 0)
	must(t, err)
	if splitSeen != 1000 || continuousSeen != 1000 || splitDropped != 0 || continuousDropped != 0 {
		t.Fatalf("restart counters differ: split=(%d,%d) continuous=(%d,%d)", splitSeen, splitDropped, continuousSeen, continuousDropped)
	}
	splitJSON, err := json.Marshal(splitSamples)
	must(t, err)
	continuousJSON, err := json.Marshal(continuousSamples)
	must(t, err)
	if !bytes.Equal(splitJSON, continuousJSON) {
		t.Fatalf("restart samples differ:\nsplit=%s\ncontinuous=%s", splitJSON, continuousJSON)
	}
}

func testForbiddenImports(t *testing.T) {
	wd, err := os.Getwd()
	must(t, err)
	repoRoot := filepath.Clean(filepath.Join(wd, "..", "..", ".."))
	for _, rel := range []string{"internal/runtime/engine", "internal/runtime/blindspot", "internal/store"} {
		dir := filepath.Join(repoRoot, rel)
		entries, err := os.ReadDir(dir)
		must(t, err)
		for _, entry := range entries {
			if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".go") || strings.HasSuffix(entry.Name(), "_test.go") {
				continue
			}
			path := filepath.Join(dir, entry.Name())
			file, err := parser.ParseFile(token.NewFileSet(), path, nil, parser.ImportsOnly)
			must(t, err)
			for _, spec := range file.Imports {
				importPath, err := strconv.Unquote(spec.Path.Value)
				must(t, err)
				if forbiddenImport(importPath) {
					t.Errorf("%s imports forbidden package %q", path, importPath)
				}
			}
		}
	}
}

func forbiddenImport(importPath string) bool {
	if importPath == "database/sql" || importPath == "modernc.org/sqlite" || strings.HasPrefix(importPath, "modernc.org/sqlite/") {
		return true
	}
	if strings.Contains(importPath, "/internal/authz") {
		return true
	}
	for _, segment := range strings.Split(importPath, "/") {
		if segment == "nib" {
			return true
		}
	}
	return false
}

func openSQLiteStore(t *testing.T) (store.Store, func(*testing.T) store.Store) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "blindspot.sqlite")
	var current store.Store
	open := func() store.Store {
		s, err := local.OpenSQLiteStore(context.Background(), path)
		must(t, err)
		current = s
		return s
	}
	s := open()
	t.Cleanup(func() { must(t, current.Close()) })
	return s, func(t *testing.T) store.Store {
		t.Helper()
		must(t, current.Close())
		return open()
	}
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func reservoirEpoch() time.Time {
	return time.Date(2026, time.February, 3, 4, 5, 6, 0, time.UTC)
}
