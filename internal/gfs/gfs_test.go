package gfs

import (
	"errors"
	"io"
	"reflect"
	"testing"
)

func newFS(t *testing.T) *Local {
	t.Helper()
	l, err := NewLocal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	return l
}

func write(t *testing.T, f FS, name, data string) {
	t.Helper()
	w, err := f.Create(name)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := io.WriteString(w, data); err != nil {
		t.Fatal(err)
	}
	if err := w.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestCreateOpenReadAt(t *testing.T) {
	f := newFS(t)
	write(t, f, "tablets/t1/000001.sst", "hello world")
	r, err := f.Open("tablets/t1/000001.sst")
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	if r.Size() != 11 {
		t.Errorf("size = %d, want 11", r.Size())
	}
	buf := make([]byte, 5)
	if _, err := r.ReadAt(buf, 6); err != nil || string(buf) != "world" {
		t.Errorf("ReadAt = %q, %v", buf, err)
	}
}

func TestAppendKeepsExistingData(t *testing.T) {
	f := newFS(t)
	for _, chunk := range []string{"abc", "def"} {
		w, err := f.OpenAppend("log/000001.log")
		if err != nil {
			t.Fatal(err)
		}
		io.WriteString(w, chunk)
		w.Close()
	}
	n, err := f.Size("log/000001.log")
	if err != nil || n != 6 {
		t.Errorf("size = %d, %v; want 6", n, err)
	}
}

func TestRenameReplaces(t *testing.T) {
	f := newFS(t)
	write(t, f, "a.tmp", "new")
	write(t, f, "a.sst", "old")
	if err := f.Rename("a.tmp", "a.sst"); err != nil {
		t.Fatal(err)
	}
	r, _ := f.Open("a.sst")
	defer r.Close()
	b, _ := io.ReadAll(r)
	if string(b) != "new" {
		t.Errorf("content = %q", b)
	}
	if _, err := f.Open("a.tmp"); !errors.Is(err, ErrNotExist) {
		t.Errorf("temp file should be gone, err = %v", err)
	}
}

func TestListAndRemove(t *testing.T) {
	f := newFS(t)
	write(t, f, "d/b", "1")
	write(t, f, "d/a", "1")
	write(t, f, "d/sub/c", "1")
	names, err := f.List("d")
	if err != nil || !reflect.DeepEqual(names, []string{"a", "b"}) {
		t.Errorf("List = %v, %v", names, err)
	}
	if err := f.Remove("d/a"); err != nil {
		t.Fatal(err)
	}
	if err := f.Remove("d/a"); err != nil {
		t.Errorf("removing a missing file must not fail: %v", err)
	}
	names, _ = f.List("nothing-here")
	if len(names) != 0 {
		t.Errorf("missing dir should list empty, got %v", names)
	}
}

func TestOpenMissing(t *testing.T) {
	f := newFS(t)
	if _, err := f.Open("nope"); !errors.Is(err, ErrNotExist) {
		t.Errorf("err = %v, want ErrNotExist", err)
	}
}

func TestPathsCannotEscapeRoot(t *testing.T) {
	f := newFS(t)
	for _, name := range []string{"", "/etc/passwd", "../x", "a/../../x", "a\x00b"} {
		if _, err := f.Create(name); !errors.Is(err, ErrInvalidPath) {
			t.Errorf("Create(%q) err = %v, want ErrInvalidPath", name, err)
		}
	}
}
