// Package metadata implements the METADATA table and the three-level tablet
// location hierarchy of Section 5.1.
//
// A Bigtable table is split into tablets, and clients must find the tablet
// server for a row without asking the master. The paper stores that
// information in a special METADATA table, with one row per tablet whose key
// encodes the tablet's table and its end row. A client finds a row's tablet by
// looking up the first METADATA row at or after (table, row). METADATA is itself
// a table split into tablets, whose locations live in the first of them, the
// root tablet, which is never split. The root tablet's location is in the lock
// service (Chubby in the paper), so a lookup is lock service, then root tablet,
// then a METADATA tablet, then the user tablet: three levels.
package metadata

import (
	"errors"
	"fmt"
	"strings"
)

const (
	// MetadataTable is the name of the METADATA table.
	MetadataTable = "METADATA"

	// Paths in the lock service (Section 4).
	RootPath   = "/bigtable/root"
	ServersDir = "/bigtable/servers"
	TablesDir  = "/bigtable/tables"
	// MasterPath is the lock that makes a master the active one. MasterInfoPath
	// is an ephemeral file holding the active master's address.
	MasterPath     = "/bigtable/master"
	MasterInfoPath = "/bigtable/master-info"

	// A METADATA row holds a tablet's description in one column and its
	// assigned server in another, so that updating one never disturbs the
	// other.
	FamilyTablet = "tablet"
	QualMeta     = "meta"
	FamilyLoc    = "loc"
	QualServer   = "server"

	// RootTabletEnd is where the root tablet's row range ends. Every
	// descriptor of a METADATA tablet sorts below it and every descriptor of a
	// user tablet sorts at or above it, so the root tablet holds exactly the
	// locations of the METADATA tablets and never needs to split.
	RootTabletEnd = "\x02"

	classMetadata byte = 0x01
	classUser     byte = 0x02
	markBounded   byte = 0x01
	markUnbounded byte = 0x02
)

// Families are the column families of the METADATA table.
var Families = []string{FamilyTablet, FamilyLoc}

// ErrBadTableName is returned for table names that cannot be encoded.
var ErrBadTableName = errors.New("metadata: invalid table name")

// ValidateTableName checks that a name can be used as a table name. The bytes
// 0x00 to 0x03 are reserved by the row key encoding.
func ValidateTableName(name string) error {
	if name == "" || len(name) > 256 || name == MetadataTable {
		return fmt.Errorf("%w: %q", ErrBadTableName, name)
	}
	if strings.ContainsAny(name, "\x00\x01\x02\x03/") {
		return fmt.Errorf("%w: %q contains a reserved character", ErrBadTableName, name)
	}
	return nil
}

func class(table string) byte {
	if table == MetadataTable {
		return classMetadata
	}
	return classUser
}

// RowKey returns the METADATA row key of the tablet of table whose rows end
// before end. An empty end means the tablet extends to the end of the table; it
// sorts after every bounded tablet of the same table.
func RowKey(table, end string) string {
	b := []byte{class(table)}
	b = append(b, table...)
	b = append(b, 0x00)
	if end == "" {
		return string(append(b, markUnbounded))
	}
	b = append(b, markBounded)
	return string(append(b, end...))
}

// LookupKey returns the key from which to scan METADATA to find the tablet
// containing row: the smallest key greater than the descriptor of any tablet of
// the table that ends at or before row. The first descriptor at or after it is
// the tablet that serves row.
func LookupKey(table, row string) string {
	b := []byte{class(table)}
	b = append(b, table...)
	b = append(b, 0x00, markBounded)
	b = append(b, row...)
	return string(append(b, 0x00))
}

// TableKeys returns the range of METADATA keys holding every descriptor of
// table: [start, end).
func TableKeys(table string) (start, end string) {
	prefix := string([]byte{class(table)}) + table
	return prefix + "\x00", prefix + "\x03"
}

// ParseRowKey is the inverse of RowKey.
func ParseRowKey(key string) (table, end string, err error) {
	if len(key) < 3 || (key[0] != classMetadata && key[0] != classUser) {
		return "", "", fmt.Errorf("metadata: malformed row key %q", key)
	}
	i := strings.IndexByte(key[1:], 0x00)
	if i < 0 || 1+i+1 >= len(key) {
		return "", "", fmt.Errorf("metadata: malformed row key %q", key)
	}
	table = key[1 : 1+i]
	rest := key[1+i+1:]
	switch rest[0] {
	case markUnbounded:
		if len(rest) != 1 {
			return "", "", fmt.Errorf("metadata: malformed row key %q", key)
		}
		return table, "", nil
	case markBounded:
		return table, rest[1:], nil
	}
	return "", "", fmt.Errorf("metadata: malformed row key %q", key)
}
