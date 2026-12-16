package kafkabroker

import "sync"

// offsetTracker commits a Kafka offset only once every earlier message of its
// partition is settled. Committing past an unsettled message would skip it after a crash.
type offsetTracker struct {
	mu    sync.Mutex
	parts map[int]*partState
}

type partState struct {
	pending []int64        // delivered offsets not yet committed, ascending
	settled map[int64]bool // offsets settled but still behind an unsettled one
}

func newOffsetTracker() *offsetTracker {
	return &offsetTracker{parts: make(map[int]*partState)}
}

// track registers a delivered offset. Offsets must be tracked in ascending order per partition.
func (t *offsetTracker) track(part int, off int64) {
	t.mu.Lock()
	defer t.mu.Unlock()
	p := t.partition(part)
	p.pending = append(p.pending, off)
}

// forget drops the most recently tracked offset when it was never handed to a worker.
func (t *offsetTracker) forget(part int, off int64) {
	t.mu.Lock()
	defer t.mu.Unlock()
	p := t.partition(part)
	if n := len(p.pending); n > 0 && p.pending[n-1] == off {
		p.pending = p.pending[:n-1]
	}
}

// settle marks off as done. If the contiguous settled prefix grows, commit is called
// with its highest offset. Commits run under the lock, so they stay monotonic.
func (t *offsetTracker) settle(part int, off int64, commit func(int64) error) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	p := t.partition(part)
	p.settled[off] = true

	n := 0
	for n < len(p.pending) && p.settled[p.pending[n]] {
		n++
	}
	if n == 0 {
		return nil
	}
	if err := commit(p.pending[n-1]); err != nil {
		return err
	}
	for _, o := range p.pending[:n] {
		delete(p.settled, o)
	}
	p.pending = p.pending[n:]
	return nil
}

// unsettled reports how many delivered offsets still wait for settlement.
func (t *offsetTracker) unsettled() int {
	t.mu.Lock()
	defer t.mu.Unlock()
	total := 0
	for _, p := range t.parts {
		total += len(p.pending)
	}
	return total
}

func (t *offsetTracker) partition(part int) *partState {
	p, ok := t.parts[part]
	if !ok {
		p = &partState{settled: make(map[int64]bool)}
		t.parts[part] = p
	}
	return p
}
