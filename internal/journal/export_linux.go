package journal

import (
	"bufio"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
)

const cursorSize = 40

var ErrCursor = errors.New("invalid journal export cursor")

type ExportPage struct {
	Previous  uint64    `json:"previous"`
	Newest    uint64    `json:"newest"`
	Receipts  []Receipt `json:"receipts"`
	Next      string    `json:"next,omitempty"`
	Complete  bool      `json:"complete"`
	BytesRead int64     `json:"bytes_read"`
}

type cursor struct {
	previous uint64
	newest   uint64
	size     int64
	offset   int64
	after    uint64
}

func (s *Store) Export(ctx context.Context, next string, limit int, budget int64) (ExportPage, error) {
	if limit < 1 || limit > 512 || budget < maxFrameBytes+frameHeaderSize || budget > MaxCheckBytes {
		return ExportPage{}, ErrCursor
	}
	input, err := s.openSnapshot()
	if err != nil {
		return ExportPage{}, err
	}
	defer input.file.Close()
	position := cursor{
		previous: input.previous,
		newest:   input.newest,
		size:     input.size,
		offset:   fileHeaderSize,
		after:    input.previous,
	}
	if next != "" {
		position, err = s.decodeCursor(next)
		if err != nil {
			return ExportPage{}, err
		}
		if position.previous != input.previous {
			return ExportPage{}, ErrGone
		}
		if !position.valid(input) {
			return ExportPage{}, ErrCursor
		}
	}
	page, err := scanPage(ctx, input.file, &position, limit, budget)
	if err != nil {
		return page, err
	}
	if !page.Complete {
		page.Next = s.encodeCursor(position)
	}
	return page, nil
}

func (c cursor) valid(input snapshot) bool {
	return c.size <= input.size && c.offset >= fileHeaderSize && c.offset < c.size &&
		c.after >= c.previous && c.after < c.newest && c.newest <= input.newest
}

func scanPage(ctx context.Context, file io.ReaderAt, position *cursor, limit int, budget int64) (ExportPage, error) {
	page := ExportPage{
		Previous: position.previous,
		Newest:   position.newest,
		Receipts: make([]Receipt, 0, limit),
	}
	start := position.offset
	end := min(position.size, start+budget)
	input := bufio.NewReaderSize(io.NewSectionReader(file, start, end-start), 64<<10)
	for position.offset < end && len(page.Receipts) < limit {
		if err := ctx.Err(); err != nil {
			return page, err
		}
		records, size, err := readFrame(input)
		if err != nil {
			if errors.Is(err, io.ErrUnexpectedEOF) && end < position.size && position.offset > start {
				break
			}
			return page, &CheckError{Offset: position.offset, Cause: err}
		}
		page.BytesRead += size
		used, err := position.consume(&page, records, limit)
		if err != nil {
			return page, &CheckError{Offset: position.offset, Cause: err}
		}
		if !used {
			break
		}
		position.offset += size
	}
	page.Complete = position.offset == position.size
	if page.Complete && position.after != position.newest {
		return page, &CheckError{
			Offset: position.offset,
			Cause:  errors.New("export did not reach its expected high watermark"),
		}
	}
	return page, nil
}

// A page can end inside a transaction frame. Its continuation reopens the
// containing frame and skips exactly the receipts already returned.
func (c *cursor) consume(page *ExportPage, records []Receipt, limit int) (bool, error) {
	firstWanted, err := nextSequence(c.after)
	if err != nil {
		return false, err
	}
	first, last := records[0].Sequence, records[len(records)-1].Sequence
	if first > firstWanted || last < firstWanted {
		return false, fmt.Errorf("frame range %d to %d does not include %d", first, last, firstWanted)
	}
	for i, record := range records {
		if uint64(i) > ^uint64(0)-first || record.Sequence != first+uint64(i) {
			return false, errors.New("nonconsecutive sequence inside export frame")
		}
		if record.Sequence > c.newest {
			return false, errors.New("frame exceeds export high watermark")
		}
	}
	for _, record := range records[firstWanted-first:] {
		page.Receipts = append(page.Receipts, record)
		c.after = record.Sequence
		if len(page.Receipts) == limit {
			break
		}
	}
	return c.after == last, nil
}

func (s *Store) encodeCursor(c cursor) string {
	var raw [cursorSize + sha256.Size]byte
	for i, word := range []uint64{c.previous, c.newest, uint64(c.size), uint64(c.offset), c.after} {
		binary.BigEndian.PutUint64(raw[i*8:], word)
	}
	mac := hmac.New(sha256.New, s.cursorKey[:])
	mac.Write(raw[:cursorSize])
	copy(raw[cursorSize:], mac.Sum(nil))
	return base64.RawURLEncoding.EncodeToString(raw[:])
}

func (s *Store) decodeCursor(token string) (cursor, error) {
	if len(token) != base64.RawURLEncoding.EncodedLen(cursorSize+sha256.Size) {
		return cursor{}, ErrCursor
	}
	raw, err := base64.RawURLEncoding.Strict().DecodeString(token)
	if err != nil || len(raw) != cursorSize+sha256.Size {
		return cursor{}, ErrCursor
	}
	mac := hmac.New(sha256.New, s.cursorKey[:])
	mac.Write(raw[:cursorSize])
	if !hmac.Equal(raw[cursorSize:], mac.Sum(nil)) {
		return cursor{}, ErrCursor
	}
	return cursor{
		previous: binary.BigEndian.Uint64(raw),
		newest:   binary.BigEndian.Uint64(raw[8:]),
		size:     int64(binary.BigEndian.Uint64(raw[16:])),
		offset:   int64(binary.BigEndian.Uint64(raw[24:])),
		after:    binary.BigEndian.Uint64(raw[32:]),
	}, nil
}
