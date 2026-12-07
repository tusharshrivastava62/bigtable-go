package faults

import (
	"errors"
	"strings"
	"sync"
	"time"

	"github.com/tusharshrivastava62/bigtable-go/internal/gfs"
)

// ErrTorn is returned by a write that was cut short, the way a write is when the
// machine dies in the middle of it. The file keeps whatever part had been
// written, and every later write to it fails.
var ErrTorn = errors.New("faults: write torn")

// ArmTear makes the next write to a file whose name contains match write only
// keep bytes of its buffer and fail. A negative keep writes half. The tear fires
// once.
func (c *Controller) ArmTear(match string, keep int) {
	c.mu.Lock()
	c.tears = append(c.tears, &tear{match: match, keep: keep})
	c.mu.Unlock()
}

// WrapFS returns fs with the controller's disk faults applied.
func (c *Controller) WrapFS(fs gfs.FS) *FS { return &FS{FS: fs, c: c} }

// FS is a file system that injects the faults of a Controller.
type FS struct {
	gfs.FS
	c *Controller
}

func (f *FS) wrapWrite(name string, w gfs.WriteFile, err error) (gfs.WriteFile, error) {
	if err != nil {
		return nil, err
	}
	return &writeFile{WriteFile: w, name: name, c: f.c}, nil
}

func (f *FS) Create(name string) (gfs.WriteFile, error) {
	w, err := f.FS.Create(name)
	return f.wrapWrite(name, w, err)
}

func (f *FS) OpenAppend(name string) (gfs.WriteFile, error) {
	w, err := f.FS.OpenAppend(name)
	return f.wrapWrite(name, w, err)
}

func (f *FS) Open(name string) (gfs.ReadFile, error) {
	r, err := f.FS.Open(name)
	if err != nil {
		return nil, err
	}
	return &readFile{ReadFile: r, name: name, c: f.c}, nil
}

func (c *Controller) diskApplies(name string) bool {
	return c.disk.Match == nil || c.disk.Match(name)
}

type writeFile struct {
	gfs.WriteFile
	name string
	c    *Controller

	mu   sync.Mutex
	torn bool
}

func (w *writeFile) Write(p []byte) (int, error) {
	w.mu.Lock()
	torn := w.torn
	w.mu.Unlock()
	if torn {
		return 0, ErrTorn
	}
	c := w.c
	c.mu.Lock()
	var t *tear
	for i, x := range c.tears {
		if strings.Contains(w.name, x.match) {
			t = x
			c.tears = append(c.tears[:i], c.tears[i+1:]...)
			break
		}
	}
	if t != nil {
		keep := t.keep
		if keep < 0 || keep > len(p) {
			keep = len(p) / 2
		}
		c.note("torn-write", "%s: %d of %d bytes", w.name, keep, len(p))
		c.mu.Unlock()
		w.mu.Lock()
		w.torn = true
		w.mu.Unlock()
		n, err := w.WriteFile.Write(p[:keep])
		if err == nil {
			w.WriteFile.Sync() // what was written reached the disk before the failure
			err = ErrTorn
		}
		return n, err
	}
	c.mu.Unlock()
	return w.WriteFile.Write(p)
}

func (w *writeFile) Sync() error {
	c := w.c
	c.mu.Lock()
	var d time.Duration
	if c.diskApplies(w.name) && c.disk.SlowSync > 0 && c.roll(c.disk.SlowProb) {
		d = time.Duration(c.rng.Int63n(int64(c.disk.SlowSync)) + 1)
		c.note("slow-sync", "%s: +%v", w.name, d)
	}
	c.mu.Unlock()
	if d > 0 {
		time.Sleep(d)
	}
	return w.WriteFile.Sync()
}

type readFile struct {
	gfs.ReadFile
	name string
	c    *Controller
}

func (r *readFile) flip(p []byte, n int) {
	if n == 0 {
		return
	}
	c := r.c
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.diskApplies(r.name) || !c.roll(c.disk.CorruptRead) {
		return
	}
	i := c.rng.Intn(n)
	bit := byte(1) << uint(c.rng.Intn(8))
	p[i] ^= bit
	c.note("corrupt-read", "%s: byte %d of a %d byte read", r.name, i, n)
}

func (r *readFile) ReadAt(p []byte, off int64) (int, error) {
	n, err := r.ReadFile.ReadAt(p, off)
	r.flip(p, n)
	return n, err
}

func (r *readFile) Read(p []byte) (int, error) {
	n, err := r.ReadFile.Read(p)
	r.flip(p, n)
	return n, err
}

// CorruptFile flips one bit of the byte at offset off of a file on fs, for good.
// It rewrites the file through the interface, which is fine for the small files
// tests use.
func CorruptFile(fs gfs.FS, name string, off int64) error {
	r, err := fs.Open(name)
	if err != nil {
		return err
	}
	buf := make([]byte, r.Size())
	if _, err := r.ReadAt(buf, 0); err != nil && int64(len(buf)) > 0 {
		r.Close()
		return err
	}
	r.Close()
	if off < 0 || off >= int64(len(buf)) {
		return errors.New("faults: offset outside the file")
	}
	buf[off] ^= 0x10
	w, err := fs.Create(name)
	if err != nil {
		return err
	}
	if _, err := w.Write(buf); err != nil {
		w.Close()
		return err
	}
	if err := w.Sync(); err != nil {
		w.Close()
		return err
	}
	return w.Close()
}
