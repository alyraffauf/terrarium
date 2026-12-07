package palustre

import (
	"context"
	"testing"
	"time"
)

func TestBackfillYieldDurationMonotonicAndBounded(t *testing.T) {
	if got := BackfillYieldDuration(0); got != 0 {
		t.Fatalf("0ms latency yielded %v, want 0", got)
	}
	if got := BackfillYieldDuration(24 * time.Millisecond); got != 0 {
		t.Fatalf("24ms latency yielded %v, want 0", got)
	}
	soft := BackfillYieldDuration(50 * time.Millisecond)
	if soft != 100*time.Millisecond {
		t.Fatalf("50ms latency yielded %v, want 100ms", soft)
	}
	hard := BackfillYieldDuration(150 * time.Millisecond)
	if hard != 600*time.Millisecond {
		t.Fatalf("150ms latency yielded %v, want 600ms", hard)
	}
	capped := BackfillYieldDuration(5 * time.Second)
	if capped != defaultMaxBackfillLag {
		t.Fatalf("5s latency yielded %v, want cap %v", capped, defaultMaxBackfillLag)
	}
}

func TestWritePacerSmoothsAndRecovers(t *testing.T) {
	var pacer WritePacer
	for range 16 {
		pacer.Observe(200 * time.Millisecond)
	}
	if pacer.BackfillDelay() <= 0 {
		t.Fatalf("expected non-zero delay after slow commits, got %v", pacer.BackfillDelay())
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if pacer.YieldBackfill(ctx) {
		t.Fatal("expected YieldBackfill to return false on cancelled context")
	}
	if pacer.Yields() != 1 {
		t.Fatalf("yields=%d want 1", pacer.Yields())
	}
	// Recovery after fast commits.
	for range 64 {
		pacer.Observe(1 * time.Millisecond)
	}
	if got := pacer.BackfillDelay(); got != 0 {
		t.Fatalf("expected recovery to 0 delay, got %v (ewma %v)", got, pacer.Latency())
	}
}
