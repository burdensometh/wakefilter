package journal

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"time"
)

const MaxCheckBytes = 16 << 20

type Check struct {
	CapturedAt     time.Time `json:"captured_at"`
	SnapshotBytes  int64     `json:"snapshot_bytes"`
	SnapshotNewest uint64    `json:"snapshot_newest"`
	Previous       uint64    `json:"previous"`
	CheckedBytes   int64     `json:"checked_bytes"`
	FirstSequence  uint64    `json:"first_sequence,omitempty"`
	LastSequence   uint64    `json:"last_sequence"`
	Frames         uint64    `json:"frames"`
	Records        uint64    `json:"records"`
	Batches        uint64    `json:"batches"`
	RouteCopies    uint64    `json:"route_copies"`
	PayloadBytes   uint64    `json:"payload_bytes"`
	Complete       bool      `json:"complete"`
}

type CheckError struct {
	Offset int64
	Cause  error
}

func (e *CheckError) Error() string {
	return fmt.Sprintf("journal offset %d: %v", e.Offset, e.Cause)
}

func (e *CheckError) Unwrap() error { return e.Cause }

type snapshot struct {
	file     *os.File
	size     int64
	newest   uint64
	previous uint64
	at       time.Time
}

func (s *Store) openSnapshot() (snapshot, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return snapshot{}, ErrClosed
	}
	file, err := os.Open(s.path)
	if err != nil {
		return snapshot{}, err
	}
	return snapshot{
		file:     file,
		size:     s.size,
		newest:   s.last,
		previous: s.previous,
		at:       time.Now().UTC(),
	}, nil
}

// Check independently reads a bounded committed prefix. Renaming a compacted
// file does not affect the descriptor or byte boundary of an in-flight check.
func (s *Store) Check(ctx context.Context, budget int64) (Check, error) {
	if budget < fileHeaderSize || budget > MaxCheckBytes {
		return Check{}, fmt.Errorf("check budget must be between %d and %d", fileHeaderSize, MaxCheckBytes)
	}
	input, err := s.openSnapshot()
	if err != nil {
		return Check{}, err
	}
	defer input.file.Close()

	result := Check{
		CapturedAt:     input.at,
		SnapshotBytes:  input.size,
		SnapshotNewest: input.newest,
		Previous:       input.previous,
		LastSequence:   input.previous,
	}
	budget = min(budget, input.size)
	section := io.NewSectionReader(input.file, 0, budget)
	reader := bufio.NewReaderSize(section, 64<<10)
	previous, err := readHeader(reader)
	if err != nil {
		return result, &CheckError{Cause: err}
	}
	if previous != input.previous {
		return result, &CheckError{Cause: errors.New("checkpoint differs from live descriptor")}
	}
	result.CheckedBytes = fileHeaderSize
	for result.CheckedBytes < budget {
		if err := ctx.Err(); err != nil {
			return result, err
		}
		records, size, err := readFrame(reader)
		if err != nil {
			if budget < input.size && errors.Is(err, io.ErrUnexpectedEOF) {
				break
			}
			return result, &CheckError{Offset: result.CheckedBytes, Cause: err}
		}
		if err := result.add(records, size); err != nil {
			return result, &CheckError{Offset: result.CheckedBytes, Cause: err}
		}
	}
	if result.CheckedBytes == input.size {
		if result.LastSequence != input.newest {
			return result, &CheckError{
				Offset: result.CheckedBytes,
				Cause:  errors.New("last receipt differs from snapshot high watermark"),
			}
		}
		result.Complete = true
	}
	return result, nil
}

func (c *Check) add(records []Receipt, size int64) error {
	last := c.LastSequence
	var copies uint64
	var bytes uint64
	for _, record := range records {
		want, err := nextSequence(last)
		if err != nil || record.Sequence != want {
			return fmt.Errorf("unexpected receipt sequence %d after %d", record.Sequence, last)
		}
		last = record.Sequence
		copies += uint64(record.Targets)
		bytes += uint64(record.PayloadBytes)
	}
	if c.Records == 0 {
		c.FirstSequence = records[0].Sequence
	}
	c.LastSequence = last
	c.CheckedBytes += size
	c.Frames++
	if len(records) > 1 {
		c.Batches++
	}
	c.Records += uint64(len(records))
	c.RouteCopies += copies
	c.PayloadBytes += bytes
	return nil
}
