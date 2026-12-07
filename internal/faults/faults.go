// Package faults injects failures into the pieces the rest of the system talks
// to: the file system (torn writes, corrupted reads, slow syncs) and gRPC
// connections (dropped requests, dropped responses, delayed responses).
//
// Every decision comes from one seeded generator, so the same seed gives the
// same sequence of decisions. What it cannot fix is the order in which
// goroutines ask for them, so a seed reproduces a fault schedule, not an
// interleaving. The Controller keeps a log of what it injected, which a failing
// test prints along with the seed.
package faults

import (
	"fmt"
	"math/rand"
	"sync"
	"time"
)

// NetFaults describes what happens to calls through the interceptors.
type NetFaults struct {
	// DropRequest is the probability that a call fails before it is sent.
	DropRequest float64
	// DropResponse is the probability that a call is carried out and its answer
	// lost, so the caller sees a failure for work that happened.
	DropResponse float64
	// MaxDelay delays the answer to a call by up to this long.
	MaxDelay time.Duration
	// DelayProb is the probability a call is delayed. Zero with a MaxDelay means
	// every call.
	DelayProb float64
	// Match selects the gRPC methods affected, by full method name. The default
	// is every method.
	Match func(method string) bool
}

// DiskFaults describes what happens to files.
type DiskFaults struct {
	// SlowSync is the longest extra time a Sync may take, and SlowProb the
	// probability that one does.
	SlowSync time.Duration
	SlowProb float64
	// CorruptRead is the probability that a read returns its data with one bit
	// flipped.
	CorruptRead float64
	// Match selects the files affected, by name. The default is every file.
	Match func(name string) bool
}

// Event is one injected fault.
type Event struct {
	At     time.Duration // since the controller was created
	Kind   string
	Detail string
}

func (e Event) String() string {
	return fmt.Sprintf("%8.3fs %-14s %s", e.At.Seconds(), e.Kind, e.Detail)
}

// Controller decides when faults happen.
type Controller struct {
	seed  int64
	begin time.Time

	mu     sync.Mutex
	rng    *rand.Rand
	net    NetFaults
	disk   DiskFaults
	events []Event
	tears  []*tear
}

type tear struct {
	match string
	keep  int // bytes of the next write that make it to the file; -1 for half
}

// New returns a Controller with no faults enabled.
func New(seed int64) *Controller {
	return &Controller{seed: seed, begin: time.Now(), rng: rand.New(rand.NewSource(seed))}
}

// Seed returns the seed the controller was created with.
func (c *Controller) Seed() int64 { return c.seed }

// SetNet replaces the network fault settings. The zero value turns them off.
func (c *Controller) SetNet(n NetFaults) {
	c.mu.Lock()
	c.net = n
	c.mu.Unlock()
}

// SetDisk replaces the disk fault settings. The zero value turns them off.
func (c *Controller) SetDisk(d DiskFaults) {
	c.mu.Lock()
	c.disk = d
	c.mu.Unlock()
}

// Quiet turns every probabilistic fault off. Armed tears stay armed.
func (c *Controller) Quiet() {
	c.SetNet(NetFaults{})
	c.SetDisk(DiskFaults{})
}

// Events returns the faults injected so far.
func (c *Controller) Events() []Event {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]Event(nil), c.events...)
}

// Count returns how many faults of the given kind were injected.
func (c *Controller) Count(kind string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := 0
	for _, e := range c.events {
		if e.Kind == kind {
			n++
		}
	}
	return n
}

// Report formats the seed and the log for a test failure message.
func (c *Controller) Report() string {
	s := fmt.Sprintf("fault seed %d, %d faults\n", c.seed, len(c.Events()))
	for _, e := range c.Events() {
		s += e.String() + "\n"
	}
	return s
}

func (c *Controller) note(kind, format string, args ...any) {
	c.events = append(c.events, Event{At: time.Since(c.begin), Kind: kind, Detail: fmt.Sprintf(format, args...)})
}

// roll reports whether an event of probability p happens. The caller holds mu.
func (c *Controller) roll(p float64) bool {
	return p > 0 && c.rng.Float64() < p
}
