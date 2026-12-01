package cell

// Iterator walks encoded keys in ascending order. The memtable and SSTable
// iterators both implement it, so a tablet can merge them (Section 5.3: reads
// execute on a merged view of the SSTables and the memtable).
//
// Key and Value are valid only until the next call that moves the iterator.
type Iterator interface {
	// Seek positions the iterator at the first entry whose key is >= key.
	// A nil key positions it at the first entry.
	Seek(key []byte)
	Next()
	Valid() bool
	// Key returns the encoded key (see Key.Encode).
	Key() []byte
	Value() []byte
	// Err reports a failure that ended iteration early, such as a checksum
	// mismatch. It is nil when the iterator simply ran out of entries.
	Err() error
}
