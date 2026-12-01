package lockservice

import (
	"context"
	"sync"
)

const watchBuffer = 1024

// hub fans state-machine events out to watchers. Delivery never blocks the
// state machine: a watcher that falls behind has its channel closed, which
// tells it to read the state again (see Store.Watch).
type hub struct {
	mu       sync.Mutex
	watchers map[*watcher]struct{}
}

type watcher struct {
	path   string
	ch     chan Event
	closed bool
}

func newHub() *hub { return &hub{watchers: map[*watcher]struct{}{}} }

func (h *hub) add(ctx context.Context, path string) <-chan Event {
	w := &watcher{path: path, ch: make(chan Event, watchBuffer)}
	h.mu.Lock()
	h.watchers[w] = struct{}{}
	h.mu.Unlock()
	go func() {
		<-ctx.Done()
		h.remove(w)
	}()
	return w.ch
}

func (h *hub) remove(w *watcher) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if _, ok := h.watchers[w]; ok {
		delete(h.watchers, w)
		if !w.closed {
			w.closed = true
			close(w.ch)
		}
	}
}

func (h *hub) publish(events []Event) {
	if len(events) == 0 {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	for w := range h.watchers {
		for _, e := range events {
			if !under(w.path, e.Path) {
				continue
			}
			select {
			case w.ch <- e:
			default:
				// Too far behind. Closing the channel is the signal to resync.
				delete(h.watchers, w)
				w.closed = true
				close(w.ch)
			}
			if w.closed {
				break
			}
		}
	}
}

// closeAll ends every watch, for example when a node stops being the leader.
func (h *hub) closeAll() {
	h.mu.Lock()
	defer h.mu.Unlock()
	for w := range h.watchers {
		delete(h.watchers, w)
		if !w.closed {
			w.closed = true
			close(w.ch)
		}
	}
}
