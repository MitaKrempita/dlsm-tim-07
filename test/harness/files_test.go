package harness

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func writeTree(t *testing.T, dir string) {
	t.Helper()
	for _, d := range []string{"lsm/wal", "lsm/sst", "lsm/tmp"} {
		if err := os.MkdirAll(filepath.Join(dir, d), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	files := map[string][]byte{
		"node.json":                            []byte(`{"nodeId":"standalone"}`),
		"lsm/wal/wal-00000000000000000001.log": {0x4c, 0x53, 0x4d, 0x57, 0x41, 0x4c, 0x30, 0x31},
		"lsm/sst/sst-00000000000000000001.sst": bytes.Repeat([]byte{0xab}, 100),
	}
	for name, data := range files {
		if err := os.WriteFile(filepath.Join(dir, name), data, 0o644); err != nil {
			t.Fatal(err)
		}
	}
}

func TestPatchByteRecordsAndRefusesNoOps(t *testing.T) {
	dir := t.TempDir()
	writeTree(t, dir)
	rel := "lsm/wal/wal-00000000000000000001.log"
	edit, err := PatchByte(dir, rel, 3, 0x00)
	if err != nil {
		t.Fatal(err)
	}
	if edit.File != rel || edit.Offset != 3 || *edit.OldByte != 0x57 || *edit.NewByte != 0 ||
		edit.LengthBefore != 8 || edit.LengthAfter != 8 || edit.Edit != EditPatchByte {
		t.Fatalf("edit = %+v", edit)
	}
	got, _ := os.ReadFile(filepath.Join(dir, rel))
	if !bytes.Equal(got, []byte{0x4c, 0x53, 0x4d, 0x00, 0x41, 0x4c, 0x30, 0x31}) {
		t.Fatalf("file = % x", got)
	}
	if _, err := PatchByte(dir, rel, 3, 0x00); err == nil {
		t.Fatal("patch to the same byte accepted")
	}
	if _, err := PatchByte(dir, rel, 8, 1); err == nil {
		t.Fatal("offset at EOF accepted")
	}
	if _, err := PatchByte(dir, "../outside", 0, 1); err == nil {
		t.Fatal("path outside the data directory accepted")
	}
	flip, err := FlipByte(dir, rel, 0, 0xff)
	if err != nil || *flip.NewByte != 0x4c^0xff {
		t.Fatalf("flip = %+v, %v", flip, err)
	}
}

func TestTruncateAndRemove(t *testing.T) {
	dir := t.TempDir()
	writeTree(t, dir)
	rel := "lsm/sst/sst-00000000000000000001.sst"
	edit, err := TruncateFile(dir, rel, 60)
	if err != nil || edit.LengthBefore != 100 || edit.LengthAfter != 60 {
		t.Fatalf("truncate = %+v, %v", edit, err)
	}
	if _, err := TruncateFile(dir, rel, 60); err == nil {
		t.Fatal("truncate that does not shrink accepted")
	}
	rm, err := RemoveFile(dir, rel)
	if err != nil || rm.LengthBefore != 60 {
		t.Fatalf("remove = %+v, %v", rm, err)
	}
	if _, err := os.Stat(filepath.Join(dir, rel)); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("file still there")
	}
}

func TestCloneDirCopiesTreeAndRefusesExistingDestination(t *testing.T) {
	src := t.TempDir()
	writeTree(t, src)
	dst := filepath.Join(t.TempDir(), "clone")
	ev, err := CloneDir(src, dst)
	if err != nil {
		t.Fatal(err)
	}
	if ev.Files != 3 || ev.Bytes != int64(len(`{"nodeId":"standalone"}`)+8+100) {
		t.Fatalf("clone = %+v", ev)
	}
	for _, rel := range []string{"node.json", "lsm/wal/wal-00000000000000000001.log", "lsm/sst/sst-00000000000000000001.sst"} {
		a, _ := os.ReadFile(filepath.Join(src, rel))
		b, err := os.ReadFile(filepath.Join(dst, rel))
		if err != nil || !bytes.Equal(a, b) {
			t.Fatalf("%s differs: %v", rel, err)
		}
	}
	if info, err := os.Stat(filepath.Join(dst, "lsm/tmp")); err != nil || !info.IsDir() {
		t.Fatalf("empty directory not cloned: %v", err)
	}
	if _, err := CloneDir(src, dst); err == nil {
		t.Fatal("clone onto an existing destination accepted")
	}
}

func TestBusyRegistryBlocksEditsInsideAndAround(t *testing.T) {
	root := t.TempDir()
	data := filepath.Join(root, "sub", "data")
	writeTree(t, data)
	release := markBusy(data)
	for _, dir := range []string{data, filepath.Join(root, "sub"), filepath.Join(data, "lsm")} {
		if err := checkIdle(dir); !errors.Is(err, ErrDirBusy) {
			t.Fatalf("checkIdle(%s) = %v", dir, err)
		}
	}
	if err := checkIdle(filepath.Join(root, "other")); err != nil {
		t.Fatalf("unrelated dir busy: %v", err)
	}
	if _, err := PatchByte(data, "node.json", 0, 'x'); !errors.Is(err, ErrDirBusy) {
		t.Fatalf("patch = %v", err)
	}
	release()
	release() // idempotent
	if _, err := PatchByte(data, "node.json", 0, 'x'); err != nil {
		t.Fatal(err)
	}
}
