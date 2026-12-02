package followers

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/alyraffauf/terrarium/palustre"
)

type Checkpoint struct {
	TimeUS, Seq int64
	Endpoint    string
}

type StreamStore interface {
	Owner(context.Context) (string, error)
	ResumeCursor(context.Context, string) (int64, error)
	ResetStream(context.Context) error
	RecoverStream(ctx context.Context, endpoint string, seq int64, detail string) error
	// Ingest commits the candidate, owner-follow invalidation, and checkpoint together.
	Ingest(ctx context.Context, candidate string, position Checkpoint, followChanged bool) error
}

type StreamWrite struct {
	Candidate     string
	Position      Checkpoint
	FollowChanged bool
}

// replayBuffer belongs to one connection. Live events commit immediately.
type replayBuffer struct {
	StreamStore
	writeBatch func(context.Context, []StreamWrite) error
	pending    []StreamWrite
	lastFlush  time.Time
}

func (b *replayBuffer) Ingest(ctx context.Context, did string, p Checkpoint, changed bool) error {
	b.pending = append(b.pending, StreamWrite{did, p, changed})
	if len(b.pending) >= 128 || time.Since(b.lastFlush) >= time.Second || time.Since(time.UnixMicro(p.TimeUS)) < 5*time.Second {
		return b.flush(ctx)
	}
	return nil
}

func (b *replayBuffer) flush(ctx context.Context) error {
	if len(b.pending) == 0 {
		return nil
	}
	err := b.writeBatch(ctx, b.pending)
	// On failure the connection ends and the durable cursor replays this batch.
	b.pending = b.pending[:0]
	b.lastFlush = time.Now()
	return err
}

func (b *replayBuffer) RecoverStream(ctx context.Context, endpoint string, seq int64, detail string) error {
	if err := b.flush(ctx); err != nil {
		return err
	}
	return b.StreamStore.RecoverStream(ctx, endpoint, seq, detail)
}

type Collector struct {
	WriteReplayBatch func(context.Context, []StreamWrite) error
	Store            StreamStore
	Endpoint         string
	SelectCandidate  func(context.Context, palustre.Event) (bool, error)
}

func (c Collector) Run(ctx context.Context) error {
	var delay time.Duration
	for ctx.Err() == nil {
		started := time.Now()
		err := c.stream(ctx)
		if ctx.Err() != nil {
			return nil
		}
		if errors.Is(err, palustre.ErrStreamGap) {
			if err := c.Store.ResetStream(ctx); err != nil {
				return err
			}
		}
		delay = palustre.StreamRetryDelay(delay, time.Since(started))
		slog.Warn("Jetstream disconnected", "error", err, "retry_in", delay)
		if !palustre.Pause(ctx, delay) {
			return nil
		}

	}
	return nil
}

func (c Collector) stream(ctx context.Context) error {
	owner, err := c.Store.Owner(ctx)
	if err != nil {
		return err
	}
	cursor, err := c.Store.ResumeCursor(ctx, c.Endpoint)
	if err != nil {
		return err
	}
	var buffer *replayBuffer
	if c.WriteReplayBatch != nil {
		buffer = &replayBuffer{StreamStore: c.Store, writeBatch: c.WriteReplayBatch}
		c.Store = buffer
	}
	var lastCheckpoint time.Time
	err = palustre.Stream(ctx, c.Endpoint, cursor, func(payload []byte) error {
		saveUnrelated := time.Since(lastCheckpoint) >= time.Second
		if err := c.IngestFrame(ctx, owner, payload, saveUnrelated); err != nil {
			return err
		}
		if saveUnrelated {
			lastCheckpoint = time.Now()
		}
		return nil
	})
	if buffer != nil {
		if flushErr := buffer.flush(ctx); flushErr != nil {
			return flushErr
		}
	}
	return err
}

func (c Collector) IngestFrame(ctx context.Context, owner string, payload []byte, saveUnrelated bool) error {
	event, err := palustre.ClassifyFrame(payload)
	if err != nil {
		return err
	}
	update := event.Payload
	if event.Recover {
		// Advance this endpoint's sequence while preserving the last trusted timestamp.
		detail := string(payload[:min(len(payload), 2048)])
		slog.Warn("skipping invalid Jetstream event; requesting reconciliation", "frame", detail)
		return c.Store.RecoverStream(ctx, c.Endpoint, update.Seq, detail)
	}
	if event.Kind == "info" {
		return nil
	}
	selected, err := c.SelectCandidate(ctx, event)
	if err != nil {
		return err
	}
	followChanged := update.Did == owner && (event.Kind == "sync" || event.Kind == "commit" && update.Collection == palustre.FollowCollection)
	if !selected && !followChanged && !saveUnrelated {
		return nil
	}
	var did string
	if selected {
		did = update.Did
	}
	return c.Store.Ingest(ctx, did, Checkpoint{TimeUS: event.Witnessed.UnixMicro(), Seq: update.Seq, Endpoint: c.Endpoint}, followChanged)
}
