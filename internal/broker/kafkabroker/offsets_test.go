package kafkabroker

import (
	"errors"
	"testing"
)

type commitLog struct{ offsets []int64 }

func (c *commitLog) commit(off int64) error {
	c.offsets = append(c.offsets, off)
	return nil
}

func TestSettleInOrderCommitsEach(t *testing.T) {
	tr := newOffsetTracker()
	var c commitLog
	for _, o := range []int64{10, 11, 12} {
		tr.track(0, o)
	}
	for _, o := range []int64{10, 11, 12} {
		if err := tr.settle(0, o, c.commit); err != nil {
			t.Fatal(err)
		}
	}
	if want := []int64{10, 11, 12}; !equal(c.offsets, want) {
		t.Fatalf("commits = %v, want %v", c.offsets, want)
	}
}

func TestSettleOutOfOrderWaitsForGap(t *testing.T) {
	tr := newOffsetTracker()
	var c commitLog
	for _, o := range []int64{1, 2, 3} {
		tr.track(0, o)
	}

	_ = tr.settle(0, 2, c.commit)
	if len(c.offsets) != 0 {
		t.Fatalf("committed %v while offset 1 is unsettled", c.offsets)
	}
	_ = tr.settle(0, 1, c.commit)
	if want := []int64{2}; !equal(c.offsets, want) {
		t.Fatalf("commits = %v, want %v (1 and 2 settled)", c.offsets, want)
	}
	_ = tr.settle(0, 3, c.commit)
	if want := []int64{2, 3}; !equal(c.offsets, want) {
		t.Fatalf("commits = %v, want %v", c.offsets, want)
	}
	if n := tr.unsettled(); n != 0 {
		t.Fatalf("unsettled = %d, want 0", n)
	}
}

func TestPartitionsAreIndependent(t *testing.T) {
	tr := newOffsetTracker()
	var c0, c1 commitLog
	tr.track(0, 5)
	tr.track(1, 9)
	_ = tr.settle(1, 9, c1.commit)
	if want := []int64{9}; !equal(c1.offsets, want) {
		t.Fatalf("partition 1 commits = %v, want %v", c1.offsets, want)
	}
	if len(c0.offsets) != 0 {
		t.Fatalf("partition 0 committed %v without settlement", c0.offsets)
	}
}

func TestFailedCommitKeepsMessagePending(t *testing.T) {
	tr := newOffsetTracker()
	tr.track(0, 7)
	boom := errors.New("kafka down")
	if err := tr.settle(0, 7, func(int64) error { return boom }); !errors.Is(err, boom) {
		t.Fatalf("err = %v, want %v", err, boom)
	}
	if n := tr.unsettled(); n != 1 {
		t.Fatalf("unsettled = %d after failed commit, want 1", n)
	}
	var c commitLog
	if err := tr.settle(0, 7, c.commit); err != nil {
		t.Fatal(err)
	}
	if want := []int64{7}; !equal(c.offsets, want) {
		t.Fatalf("retry commits = %v, want %v", c.offsets, want)
	}
}

func equal(a, b []int64) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func TestForgetDropsUndeliveredOffset(t *testing.T) {
	tr := newOffsetTracker()
	var c commitLog
	tr.track(0, 4)
	tr.track(0, 5)
	tr.forget(0, 5) // fetch was cancelled before offset 5 reached a worker
	if n := tr.unsettled(); n != 1 {
		t.Fatalf("unsettled = %d after forget, want 1", n)
	}
	_ = tr.settle(0, 4, c.commit)
	if want := []int64{4}; !equal(c.offsets, want) {
		t.Fatalf("commits = %v, want %v", c.offsets, want)
	}
}
