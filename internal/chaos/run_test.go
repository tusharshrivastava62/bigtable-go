package chaos_test

import (
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/tusharshrivastava62/bigtable-go/internal/chaos"
)

// TestChaos runs the workload under the nemesis for each seed and requires the
// history to be linearizable. CHAOS_SEEDS (comma separated) and CHAOS_DURATION
// (a Go duration) choose what to run; CHAOS_OUT names a directory for the
// visualization of a violation.
func TestChaos(t *testing.T) {
	seeds := []int64{1, 2}
	if v := os.Getenv("CHAOS_SEEDS"); v != "" {
		seeds = nil
		for _, f := range strings.Split(v, ",") {
			n, err := strconv.ParseInt(strings.TrimSpace(f), 10, 64)
			if err != nil {
				t.Fatalf("CHAOS_SEEDS: %v", err)
			}
			seeds = append(seeds, n)
		}
	}
	dur := 6 * time.Second
	if v := os.Getenv("CHAOS_DURATION"); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil {
			t.Fatalf("CHAOS_DURATION: %v", err)
		}
		dur = d
	}
	for _, seed := range seeds {
		seed := seed
		t.Run("seed"+strconv.FormatInt(seed, 10), func(t *testing.T) {
			rep, err := chaos.Run(ctxFor(t, dur+3*time.Minute), chaos.Config{Seed: seed, Dir: t.TempDir(), Duration: dur})
			if err != nil {
				t.Fatal(err)
			}
			t.Log("\n" + rep.String())
			if !rep.OK() {
				if out := os.Getenv("CHAOS_OUT"); out != "" {
					rep.Result.WriteHTML(filepath.Join(out, "seed"+strconv.FormatInt(seed, 10)+".html"))
				}
				t.Errorf("seed %d: the history is not linearizable", seed)
			}
		})
	}
}
