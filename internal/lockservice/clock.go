package lockservice

import "time"

// Clock supplies time to the lock service. Tests substitute their own.
type Clock interface {
	Now() time.Time
}

// monoClock reads wall time once and afterwards follows the monotonic clock,
// so a step in the system clock cannot make every session look expired at once.
type monoClock struct{ base time.Time }

func newMonoClock() Clock { return monoClock{base: time.Now()} }

func (c monoClock) Now() time.Time { return c.base.Add(time.Since(c.base)) }
