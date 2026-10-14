// Owner: Fića.
//
// files.go makes the offline changes scenarios need on a stopped data
// directory: change one byte, truncate a file, remove a file, or clone the
// whole directory for an independent subcase. Every change is refused while
// a database process holds the directory (busy.go) and returns a record of
// the file, offset, old and new byte and length (spec §29, "Zajednička
// pravila"; CLAUDE.md §10-K8). Paths inside the data directory are relative
// and may not leave it.
//
// This is test infrastructure: it writes with package os directly. The
// rule that only internal/fsio changes files applies to production code.

package harness

import (
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
)

// File edit kinds.
const (
	EditPatchByte = "PATCH_BYTE"
	EditTruncate  = "TRUNCATE"
	EditRemove    = "REMOVE"
	EditMkdir     = "MKDIR"
)

// FileEdit records one offline change.
type FileEdit struct {
	DataDir      string `json:"dataDir"`
	File         string `json:"file"` // relative to DataDir
	Edit         string `json:"edit"`
	Offset       int64  `json:"offset"`
	OldByte      *int   `json:"oldByte,omitempty"`
	NewByte      *int   `json:"newByte,omitempty"`
	LengthBefore int64  `json:"lengthBefore"`
	LengthAfter  int64  `json:"lengthAfter"`
}

func localPath(dataDir, rel string) (string, error) {
	if !filepath.IsLocal(rel) {
		return "", fmt.Errorf("harness: %q is not a path inside the data directory", rel)
	}
	return filepath.Join(dataDir, rel), nil
}

// PatchByte sets the byte at offset of dataDir/rel to newByte. The byte
// must exist and must change: an edit that leaves the file as it was would
// make a corruption test pass for the wrong reason.
func PatchByte(dataDir, rel string, offset int64, newByte byte) (FileEdit, error) {
	return patch(dataDir, rel, offset, func(byte) byte { return newByte })
}

// FlipByte XORs the byte at offset with mask (mask != 0).
func FlipByte(dataDir, rel string, offset int64, mask byte) (FileEdit, error) {
	if mask == 0 {
		return FileEdit{}, errors.New("harness: flip mask is 0")
	}
	return patch(dataDir, rel, offset, func(old byte) byte { return old ^ mask })
}

func patch(dataDir, rel string, offset int64, change func(byte) byte) (FileEdit, error) {
	edit := FileEdit{DataDir: dataDir, File: rel, Edit: EditPatchByte, Offset: offset}
	if err := checkIdle(dataDir); err != nil {
		return edit, err
	}
	path, err := localPath(dataDir, rel)
	if err != nil {
		return edit, err
	}
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return edit, err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return edit, err
	}
	edit.LengthBefore, edit.LengthAfter = info.Size(), info.Size()
	if offset < 0 || offset >= info.Size() {
		return edit, fmt.Errorf("harness: offset %d outside %s (%d bytes)", offset, rel, info.Size())
	}
	var b [1]byte
	if _, err := f.ReadAt(b[:], offset); err != nil {
		return edit, err
	}
	old := b[0]
	b[0] = change(old)
	if b[0] == old {
		return edit, fmt.Errorf("harness: byte %d of %s is already 0x%02x", offset, rel, old)
	}
	if _, err := f.WriteAt(b[:], offset); err != nil {
		return edit, err
	}
	if err := f.Sync(); err != nil {
		return edit, err
	}
	oldInt, newInt := int(old), int(b[0])
	edit.OldByte, edit.NewByte = &oldInt, &newInt
	return edit, f.Close()
}

// TruncateFile shortens dataDir/rel to newLength bytes; it must shrink.
func TruncateFile(dataDir, rel string, newLength int64) (FileEdit, error) {
	edit := FileEdit{DataDir: dataDir, File: rel, Edit: EditTruncate, Offset: newLength}
	if err := checkIdle(dataDir); err != nil {
		return edit, err
	}
	path, err := localPath(dataDir, rel)
	if err != nil {
		return edit, err
	}
	info, err := os.Stat(path)
	if err != nil {
		return edit, err
	}
	edit.LengthBefore = info.Size()
	if newLength < 0 || newLength >= info.Size() {
		return edit, fmt.Errorf("harness: truncate %s from %d to %d does not shrink it", rel, info.Size(), newLength)
	}
	if err := os.Truncate(path, newLength); err != nil {
		return edit, err
	}
	edit.LengthAfter = newLength
	return edit, nil
}

// RemoveFile deletes dataDir/rel (a missing referenced file).
func RemoveFile(dataDir, rel string) (FileEdit, error) {
	edit := FileEdit{DataDir: dataDir, File: rel, Edit: EditRemove}
	if err := checkIdle(dataDir); err != nil {
		return edit, err
	}
	path, err := localPath(dataDir, rel)
	if err != nil {
		return edit, err
	}
	info, err := os.Stat(path)
	if err != nil {
		return edit, err
	}
	edit.LengthBefore = info.Size()
	return edit, os.Remove(path)
}

// MakeDir creates the directory dataDir/rel; its parent must exist and rel
// must not. Mkdir, not MkdirAll: an edit that creates more than it records
// would hide what the scenario prepared.
func MakeDir(dataDir, rel string) (FileEdit, error) {
	edit := FileEdit{DataDir: dataDir, File: rel, Edit: EditMkdir}
	if err := checkIdle(dataDir); err != nil {
		return edit, err
	}
	path, err := localPath(dataDir, rel)
	if err != nil {
		return edit, err
	}
	return edit, os.Mkdir(path, 0o755)
}

// CloneDir copies the stopped directory src to dst, which must not exist.
// Only directories and regular files are allowed; anything else is an
// error rather than a silently different copy.
func CloneDir(src, dst string) (CloneEvent, error) {
	ev := CloneEvent{Source: src, Destination: dst}
	if err := checkIdle(src); err != nil {
		return ev, err
	}
	if _, err := os.Lstat(dst); err == nil {
		return ev, fmt.Errorf("harness: clone destination %s exists", dst)
	} else if !errors.Is(err, fs.ErrNotExist) {
		return ev, err
	}
	err := filepath.WalkDir(src, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(src, path)
		if err != nil {
			return err
		}
		target := filepath.Join(dst, rel)
		info, err := d.Info()
		if err != nil {
			return err
		}
		switch {
		case d.IsDir():
			return os.Mkdir(target, info.Mode().Perm())
		case info.Mode().IsRegular():
			n, err := copyFile(path, target, info.Mode().Perm())
			ev.Files++
			ev.Bytes += n
			return err
		default:
			return fmt.Errorf("harness: cannot clone %s: mode %v", rel, info.Mode())
		}
	})
	return ev, err
}

func copyFile(src, dst string, perm fs.FileMode) (int64, error) {
	in, err := os.Open(src)
	if err != nil {
		return 0, err
	}
	defer in.Close()
	out, err := os.OpenFile(dst, os.O_WRONLY|os.O_CREATE|os.O_EXCL, perm)
	if err != nil {
		return 0, err
	}
	n, err := io.Copy(out, in)
	if err != nil {
		out.Close()
		return n, err
	}
	if err := out.Sync(); err != nil {
		out.Close()
		return n, err
	}
	return n, out.Close()
}
