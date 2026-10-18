package manifest

import (
	"bytes"
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"dlsm/internal/fsio"
	"dlsm/internal/stats"
)

func TestPublishBoundariesAndProtectedInputs(t *testing.T) {
	dir := dataDir(t)
	ctx := context.Background()
	old := emptyManifest()
	if err := Publish(ctx, dir, old, stats.New()); err != nil {
		t.Fatal(err)
	}
	next := testManifest()
	next.ManifestGeneration = 1
	final := filepath.Join(dir, "lsm", "MANIFEST.json")
	tmp := filepath.Join(dir, "lsm", "tmp", TempManifestFileName(1))
	walPath := filepath.Join(dir, "lsm", "wal", "protected.log")
	sstPath := filepath.Join(dir, "lsm", "sst", next.SSTables[0].File)
	putFile(t, walPath, []byte("protected WAL"))
	putFile(t, sstPath, []byte("fixture"))
	var hits []string
	fsio.SetHook(func(ctx context.Context, hook string) error {
		hits = append(hits, hook)
		switch hook {
		case "manifest.after-temp-sync.before-rename":
			if !bytes.Equal(readFile(t, final), encode(t, old)) || !bytes.Equal(readFile(t, tmp), encode(t, next)) {
				t.Fatal("pre-rename hook did not retain complete old and candidate manifests")
			}
		case "manifest.after-rename.before-directory-sync":
			if !bytes.Equal(readFile(t, final), encode(t, next)) {
				t.Fatal("post-rename hook did not see the complete candidate")
			}
			if _, err := os.Lstat(tmp); !errors.Is(err, fs.ErrNotExist) {
				t.Fatalf("temporary manifest after rename: %v", err)
			}
		default:
			t.Fatalf("unexpected hook %s", hook)
		}
		if string(readFile(t, walPath)) != "protected WAL" || string(readFile(t, sstPath)) != "fixture" {
			t.Fatal("publisher altered protected inputs")
		}
		return nil
	})
	t.Cleanup(func() { fsio.SetHook(nil) })
	if err := Publish(ctx, dir, next, stats.New()); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(hits, []string{"manifest.after-temp-sync.before-rename", "manifest.after-rename.before-directory-sync"}) {
		t.Fatalf("hook order: %v", hits)
	}
	got, err := Load(dir)
	if err != nil || !reflect.DeepEqual(got, next) {
		t.Fatalf("published manifest: %+v %v", got, err)
	}
}

func TestPublishBeforeRenameFailureAndSameGenerationRetry(t *testing.T) {
	dir := dataDir(t)
	ctx := context.Background()
	old := emptyManifest()
	counters := stats.New()
	if err := Publish(ctx, dir, old, counters); err != nil {
		t.Fatal(err)
	}
	oldBytes := readFile(t, filepath.Join(dir, "lsm", "MANIFEST.json"))
	next := testManifest()
	next.ManifestGeneration = 1
	want := errors.New("rename failed")
	fsio.SetHook(func(ctx context.Context, hook string) error {
		if hook != "manifest.after-temp-sync.before-rename" {
			t.Fatal("advanced beyond failed rename")
		}
		return want
	})
	t.Cleanup(func() { fsio.SetHook(nil) })
	err := Publish(ctx, dir, next, counters)
	var publication *PublicationError
	if !errors.As(err, &publication) || publication.Renamed || !errors.Is(err, want) || !errors.Is(err, fsio.ErrInjected) {
		t.Fatalf("pre-rename failure = %v", err)
	}
	if !bytes.Equal(readFile(t, filepath.Join(dir, "lsm", "MANIFEST.json")), oldBytes) {
		t.Fatal("failed rename changed the authoritative manifest")
	}
	tmp := filepath.Join(dir, "lsm", "tmp", TempManifestFileName(1))
	if !bytes.Equal(readFile(t, tmp), encode(t, next)) {
		t.Fatal("candidate was not complete before rename")
	}
	if got := counters.Snapshot().TemporaryFilesRemoved; got != 0 {
		t.Fatalf("nonexistent tmp and rename counted as cleanup: %d", got)
	}
	fsio.SetHook(nil)
	next.SSTables[0].TableID = 8
	next.SSTables[0].File = TableFileName(8)
	next.NextTableID = 9
	if err := Publish(ctx, dir, next, counters); err != nil {
		t.Fatalf("retry failed on leftover temporary manifest: %v", err)
	}
	got, err := Load(dir)
	if err != nil || !reflect.DeepEqual(got, next) {
		t.Fatalf("retry published %+v %v", got, err)
	}
	if got := counters.Snapshot().TemporaryFilesRemoved; got != 1 {
		t.Fatalf("retry removed one abandoned temporary manifest, counter %d", got)
	}
}

func TestPublishDirectorySyncFailureIsUncertain(t *testing.T) {
	dir := dataDir(t)
	ctx := context.Background()
	if err := Publish(ctx, dir, emptyManifest(), stats.New()); err != nil {
		t.Fatal(err)
	}
	next := testManifest()
	input := filepath.Join(dir, "lsm", "wal", "protected.log")
	output := filepath.Join(dir, "lsm", "sst", next.SSTables[0].File)
	putFile(t, input, []byte("WAL"))
	putFile(t, output, []byte("fixture"))
	var syncHits int
	want := errors.New("directory sync failed")
	fsio.SetHook(func(ctx context.Context, hook string) error {
		if hook == "manifest.after-rename.before-directory-sync" {
			syncHits++
			return want
		}
		return nil
	})
	t.Cleanup(func() { fsio.SetHook(nil) })
	err := Publish(ctx, dir, next, stats.New())
	var publication *PublicationError
	if !errors.As(err, &publication) || !publication.Renamed || !errors.Is(err, want) || syncHits != 1 {
		t.Fatalf("post-rename result: %v, sync hits %d", err, syncHits)
	}
	if !bytes.Equal(readFile(t, filepath.Join(dir, "lsm", "MANIFEST.json")), encode(t, next)) {
		t.Fatal("renamed manifest changed after sync failure")
	}
	if string(readFile(t, input)) != "WAL" || string(readFile(t, output)) != "fixture" {
		t.Fatal("publisher removed or changed protected input/output")
	}
}

func TestPublishInvalidCandidateDoesNotTouchDisk(t *testing.T) {
	dir := dataDir(t)
	ctx := context.Background()
	if err := Publish(ctx, dir, emptyManifest(), stats.New()); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "lsm", "MANIFEST.json")
	before := readFile(t, path)
	next := testManifest()
	next.FlushedThroughSequence = 0
	if err := Publish(ctx, dir, next, stats.New()); err == nil {
		t.Fatal("invalid candidate published")
	}
	if !bytes.Equal(before, readFile(t, path)) {
		t.Fatal("invalid candidate changed manifest")
	}
	entries, err := os.ReadDir(filepath.Join(dir, "lsm", "tmp"))
	if err != nil || len(entries) != 0 {
		t.Fatalf("invalid candidate created temporary files: %v %v", entries, err)
	}
}

func TestPublishRealRenameFailureHasSameStage(t *testing.T) {
	dir := dataDir(t)
	if err := os.Mkdir(filepath.Join(dir, "lsm", "MANIFEST.json"), 0o755); err != nil {
		t.Fatal(err)
	}
	err := Publish(context.Background(), dir, emptyManifest(), stats.New())
	var publication *PublicationError
	var linkError *os.LinkError
	if !errors.As(err, &publication) || publication.Renamed || !errors.As(err, &linkError) {
		t.Fatalf("real rename error not preserved: %v", err)
	}
}

func TestPublishPreservesUnexpectedTemporaryObject(t *testing.T) {
	dir := dataDir(t)
	tmp := filepath.Join(dir, "lsm", "tmp", TempManifestFileName(0))
	if err := os.Mkdir(tmp, 0o755); err != nil {
		t.Fatal(err)
	}
	counters := stats.New()
	err := Publish(context.Background(), dir, emptyManifest(), counters)
	var publication *PublicationError
	if !errors.As(err, &publication) || publication.Renamed {
		t.Fatalf("unexpected object replaced: %v", err)
	}
	if info, err := os.Lstat(tmp); err != nil || !info.IsDir() {
		t.Fatalf("unexpected directory removed: %v %v", info, err)
	}
	if got := counters.Snapshot().TemporaryFilesRemoved; got != 0 {
		t.Fatalf("unsuccessful removal counted: %d", got)
	}
}

func TestPublishCountsCleanupEvenWhenLaterPublicationFails(t *testing.T) {
	dir := dataDir(t)
	tmp := filepath.Join(dir, "lsm", "tmp", TempManifestFileName(0))
	putFile(t, tmp, []byte("abandoned candidate"))
	counters := stats.New()
	fsio.SetHook(func(context.Context, string) error { return errors.New("injected rename failure") })
	t.Cleanup(func() { fsio.SetHook(nil) })
	if err := Publish(context.Background(), dir, emptyManifest(), counters); err == nil {
		t.Fatal("injected publication succeeded")
	}
	if got := counters.Snapshot().TemporaryFilesRemoved; got != 1 {
		t.Fatalf("real cleanup lost after publication error: %d", got)
	}
}

func TestPublishRequiresCountersBeforeChangingFiles(t *testing.T) {
	dir := dataDir(t)
	tmp := filepath.Join(dir, "lsm", "tmp", TempManifestFileName(0))
	putFile(t, tmp, []byte("preserved"))
	if err := Publish(context.Background(), dir, emptyManifest(), nil); err == nil {
		t.Fatal("nil counters accepted")
	}
	if string(readFile(t, tmp)) != "preserved" {
		t.Fatal("invalid configuration changed storage")
	}
}
