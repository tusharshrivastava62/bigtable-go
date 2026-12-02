package tablet

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"

	"github.com/tusharshrivastava62/bigtable-go/internal/gfs"
)

// Manifest is the persistent description of a tablet: the SSTables that make
// it up and the point in the commit log from which replay starts (Section 5.3:
// the METADATA table holds the list of SSTables that comprise a tablet and a
// set of redo points). A standalone tablet keeps it in a file; once the
// METADATA tablet exists it holds the same information.
type Manifest struct {
	Table    string   `json:"table"`
	StartRow []byte   `json:"start_row"`
	EndRow   []byte   `json:"end_row"`
	SSTables []string `json:"sstables"` // newest first, relative to the FS root
	// Redo has one entry for every commit log that may hold data for this
	// tablet that is not yet in an SSTable, keyed by the log's directory. The
	// value is the highest sequence number in that log whose effects for this
	// tablet are fully contained in SSTables; replay skips records at or below
	// it. Sequence numbers belong to a log, so a number from one server's log
	// means nothing in another's. A tablet that moves or recovers from a crash
	// replays every log listed here (Section 5.3: the METADATA table holds a set
	// of redo points).
	Redo     map[string]uint64 `json:"redo,omitempty"`
	NextFile uint64            `json:"next_file"`
}

// ManifestStore persists a tablet's Manifest.
type ManifestStore interface {
	// Load returns the stored manifest, or ok=false if none exists yet.
	Load() (m Manifest, ok bool, err error)
	// Save durably replaces the stored manifest.
	Save(m Manifest) error
}

var errBadManifest = errors.New("tablet: corrupt manifest")

type fileStore struct {
	fs   gfs.FS
	path string
}

// NewFileStore keeps a manifest in a file, replaced atomically on every save.
func NewFileStore(fs gfs.FS, path string) ManifestStore { return &fileStore{fs: fs, path: path} }

func (s *fileStore) Load() (Manifest, bool, error) {
	f, err := s.fs.Open(s.path)
	if errors.Is(err, gfs.ErrNotExist) {
		return Manifest{}, false, nil
	}
	if err != nil {
		return Manifest{}, false, err
	}
	defer f.Close()
	buf := make([]byte, f.Size())
	if _, err := f.ReadAt(buf, 0); err != nil && err != io.EOF {
		return Manifest{}, false, err
	}
	if len(buf) < 4 || crc32.Checksum(buf[4:], crcTable) != binary.LittleEndian.Uint32(buf) {
		return Manifest{}, false, errBadManifest
	}
	var m Manifest
	if err := json.Unmarshal(buf[4:], &m); err != nil {
		return Manifest{}, false, fmt.Errorf("%w: %v", errBadManifest, err)
	}
	return m, true, nil
}

func (s *fileStore) Save(m Manifest) error {
	body, err := json.Marshal(m)
	if err != nil {
		return err
	}
	buf := make([]byte, 4, 4+len(body))
	buf = append(buf, body...)
	binary.LittleEndian.PutUint32(buf, crc32.Checksum(body, crcTable))
	tmp := s.path + ".tmp"
	w, err := s.fs.Create(tmp)
	if err != nil {
		return err
	}
	if _, err := w.Write(buf); err != nil {
		w.Close()
		s.fs.Remove(tmp)
		return err
	}
	if err := w.Sync(); err != nil {
		w.Close()
		s.fs.Remove(tmp)
		return err
	}
	if err := w.Close(); err != nil {
		s.fs.Remove(tmp)
		return err
	}
	return s.fs.Rename(tmp, s.path)
}

var crcTable = crc32.MakeTable(crc32.Castagnoli)
