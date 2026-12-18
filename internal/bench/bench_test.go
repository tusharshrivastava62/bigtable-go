package bench

import (
	"context"
	"testing"
	"time"
)

// The harness itself: every workload runs, nothing errors, every row it wrote
// reads back, and recovery measures something.
func TestHarnessRunsEveryWorkload(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	b, err := Start(ctx, Config{Dir: t.TempDir(), Servers: 2, Rows: 600, ValueSize: 100, Clients: 8, Duration: 300 * time.Millisecond, MemtableBytes: 64 << 20})
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	for _, r := range b.Paper() {
		if r.Errors != 0 || r.Ops == 0 {
			t.Errorf("%s: %d ops, %d errors", r.Name, r.Ops, r.Errors)
		}
	}
	for _, w := range []string{"A", "B", "F"} {
		r, err := b.YCSB(w)
		if err != nil || r.Errors != 0 || r.Ops == 0 {
			t.Errorf("YCSB %s: %+v, %v", w, r, err)
		}
	}
	for i := 0; i < 600; i++ {
		if err := b.read(rowKey(i)); err != nil {
			t.Fatalf("row %d: %v", i, err)
		}
	}
}
