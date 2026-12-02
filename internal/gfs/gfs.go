// Package gfs is the file-system interface the rest of the system writes
// through. The paper stores SSTables and commit logs in GFS (Section 4), which
// is what lets a different tablet server pick up a tablet after its server
// dies. bigtable-go does not implement GFS; the Local implementation uses one
// directory that every process in the cluster shares, which gives the same
// property on a single host.
//
// Keeping every file operation behind this interface also lets tests wrap it
// to inject faults: torn writes, corrupted reads, slow or failing syncs.
package gfs

import (
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

// ErrNotExist is returned when a file does not exist. It matches
// errors.Is(err, fs.ErrNotExist).
var ErrNotExist = fs.ErrNotExist

// ErrInvalidPath is returned for names that escape the file system root.
var ErrInvalidPath = errors.New("gfs: invalid path")

// WriteFile is an append-only file. SSTables and commit logs are the only
// things bigtable-go writes, and neither is ever modified in place.
type WriteFile interface {
	io.Writer
	// Sync makes everything written so far durable.
	Sync() error
	Close() error
}

// ReadFile is a file opened for reading.
type ReadFile interface {
	io.Reader
	io.ReaderAt
	Size() int64
	Close() error
}

// FS is a flat-ish namespace of files in directories. Names use forward
// slashes and are relative to the file system root.
type FS interface {
	// Create makes a new file, truncating any existing one.
	Create(name string) (WriteFile, error)
	// OpenAppend opens a file for appending, creating it if needed.
	OpenAppend(name string) (WriteFile, error)
	Open(name string) (ReadFile, error)
	// Rename atomically replaces newName with oldName and makes the
	// change durable. Writers build an SSTable under a temporary name and
	// rename it into place so a crash never exposes a partial file.
	Rename(oldName, newName string) error
	// Remove deletes a file. Removing a missing file is not an error.
	Remove(name string) error
	// List returns the names (not paths) of the files in a directory,
	// sorted. A missing directory yields an empty list.
	List(dir string) ([]string, error)
	MkdirAll(dir string) error
	// SyncDir makes the directory entries of dir durable. A newly created
	// file is not guaranteed to survive a crash until its directory is synced.
	SyncDir(dir string) error
	// Size returns the length of a file.
	Size(name string) (int64, error)
	// ModTime returns when a file was last written. The master's garbage
	// collection uses it to leave alone files that are too new to judge.
	ModTime(name string) (time.Time, error)
	// Dirs returns the names of the subdirectories of dir, sorted.
	Dirs(dir string) ([]string, error)
}

// Local is an FS rooted at a directory on the local disk.
type Local struct {
	root string
}

// NewLocal returns an FS rooted at dir, creating it if needed.
func NewLocal(dir string) (*Local, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	abs, err := filepath.Abs(dir)
	if err != nil {
		return nil, err
	}
	return &Local{root: abs}, nil
}

func (l *Local) path(name string) (string, error) {
	if name == "" || strings.HasPrefix(name, "/") || strings.Contains(name, "\x00") {
		return "", ErrInvalidPath
	}
	for _, part := range strings.Split(name, "/") {
		if part == ".." {
			return "", ErrInvalidPath
		}
	}
	return filepath.Join(l.root, filepath.FromSlash(name)), nil
}

func (l *Local) Create(name string) (WriteFile, error) {
	p, err := l.path(name)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		return nil, err
	}
	return os.OpenFile(p, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o644)
}

func (l *Local) OpenAppend(name string) (WriteFile, error) {
	p, err := l.path(name)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		return nil, err
	}
	return os.OpenFile(p, os.O_WRONLY|os.O_CREATE|os.O_APPEND, 0o644)
}

type localReader struct {
	*os.File
	size int64
}

func (r localReader) Size() int64 { return r.size }

func (l *Local) Open(name string) (ReadFile, error) {
	p, err := l.path(name)
	if err != nil {
		return nil, err
	}
	f, err := os.Open(p)
	if err != nil {
		return nil, err
	}
	st, err := f.Stat()
	if err != nil {
		f.Close()
		return nil, err
	}
	return localReader{File: f, size: st.Size()}, nil
}

func (l *Local) Rename(oldName, newName string) error {
	op, err := l.path(oldName)
	if err != nil {
		return err
	}
	np, err := l.path(newName)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(np), 0o755); err != nil {
		return err
	}
	if err := os.Rename(op, np); err != nil {
		return err
	}
	return syncDir(filepath.Dir(np))
}

func (l *Local) Remove(name string) error {
	p, err := l.path(name)
	if err != nil {
		return err
	}
	if err := os.Remove(p); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	return nil
}

func (l *Local) List(dir string) ([]string, error) {
	p, err := l.path(dir)
	if err != nil {
		return nil, err
	}
	entries, err := os.ReadDir(p)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	names := make([]string, 0, len(entries))
	for _, e := range entries {
		if !e.IsDir() {
			names = append(names, e.Name())
		}
	}
	sort.Strings(names)
	return names, nil
}

func (l *Local) MkdirAll(dir string) error {
	p, err := l.path(dir)
	if err != nil {
		return err
	}
	return os.MkdirAll(p, 0o755)
}

func (l *Local) SyncDir(dir string) error {
	p, err := l.path(dir)
	if err != nil {
		return err
	}
	return syncDir(p)
}

func (l *Local) Size(name string) (int64, error) {
	p, err := l.path(name)
	if err != nil {
		return 0, err
	}
	st, err := os.Stat(p)
	if err != nil {
		return 0, err
	}
	return st.Size(), nil
}

func (l *Local) ModTime(name string) (time.Time, error) {
	p, err := l.path(name)
	if err != nil {
		return time.Time{}, err
	}
	st, err := os.Stat(p)
	if err != nil {
		return time.Time{}, err
	}
	return st.ModTime(), nil
}

func (l *Local) Dirs(dir string) ([]string, error) {
	p, err := l.path(dir)
	if err != nil {
		return nil, err
	}
	entries, err := os.ReadDir(p)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var names []string
	for _, e := range entries {
		if e.IsDir() {
			names = append(names, e.Name())
		}
	}
	sort.Strings(names)
	return names, nil
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

// Root returns the directory this file system is rooted at. Tests use it to
// damage files directly.
func (l *Local) Root() string { return l.root }
