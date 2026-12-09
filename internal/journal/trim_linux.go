package journal

import (
	"bufio"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"
)

// Trim removes the maximal prefix of receipts accepted before cutoff while
// keeping at least minKeep of the newest receipts. Unlike Compact it retains
// every on-file receipt inside the retention window, including receipts that
// have aged out of the in-memory index. Frames are kept whole, the sequence
// watermark is preserved, and the next append continues without a gap.
func (s *Store) Trim(cutoff time.Time, minKeep int) (CompactResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	result := CompactResult{
		Before:       s.size,
		After:        s.size,
		Bounds:       s.recent.bounds(s.last),
		FilePrevious: s.previous,
	}
	if err := s.canWrite(); err != nil {
		return result, err
	}
	if minKeep < 0 || minKeep > s.options.Recent {
		return result, fmt.Errorf("retention floor must be between 0 and %d receipts", s.options.Recent)
	}
	total := s.last - s.previous
	if total == 0 || uint64(minKeep) >= total {
		result.DirectorySynced = true
		return result, nil
	}
	cut, err := s.locateCut(cutoff, uint64(minKeep))
	if err != nil {
		return result, err
	}
	if cut.previous == s.previous {
		result.DirectorySynced = true
		return result, nil
	}
	file, err := os.CreateTemp(filepath.Dir(s.path), ".events-trim-")
	if err != nil {
		return result, err
	}
	installed := false
	defer func() {
		if !installed {
			file.Close()
			os.Remove(file.Name())
		}
	}()
	if err := writeAll(file, makeHeader(cut.previous)); err != nil {
		return result, err
	}
	if _, err := io.Copy(file, io.NewSectionReader(s.file, cut.offset, s.size-cut.offset)); err != nil {
		return result, err
	}
	if err := file.Sync(); err != nil {
		return result, err
	}
	size := int64(fileHeaderSize) + s.size - cut.offset
	if size > s.options.MaxBytes {
		return result, ErrFull
	}
	if err := os.Rename(file.Name(), s.path); err != nil {
		return result, err
	}
	installed = true
	kept := make([]Receipt, 0, s.recent.size)
	for i := 0; i < s.recent.size; i++ {
		if record := s.recent.at(i); record.Sequence > cut.previous {
			kept = append(kept, record)
		}
	}
	return result, s.adopt(file, size, cut.previous, kept, CleanOriginAuto, &result)
}

type cutPoint struct {
	offset   int64
	previous uint64
}

// locateCut finds the frame boundary up to which the journal can be dropped.
// Acceptance times are non-decreasing along the journal, so the first frame
// holding a receipt inside the retention window ends the removable prefix.
// The floor cut keeps at least floor of the newest receipts and may point
// earlier; both cuts land on frame boundaries.
func (s *Store) locateCut(cutoff time.Time, floor uint64) (cutPoint, error) {
	cut := cutPoint{offset: s.size, previous: s.last}
	var floorFrom uint64
	if floor > 0 {
		floorFrom = s.last - floor + 1
	}
	var floorCut cutPoint
	reader := bufio.NewReaderSize(io.NewSectionReader(s.file, fileHeaderSize, s.size-fileHeaderSize), 64<<10)
	offset := int64(fileHeaderSize)
	want := s.previous
	for offset < s.size {
		records, length, err := readFrame(reader)
		if err != nil {
			return cutPoint{}, fmt.Errorf("scan journal at %d: %w", offset, err)
		}
		first := records[0].Sequence
		last := records[len(records)-1].Sequence
		if first != want+1 {
			return cutPoint{}, fmt.Errorf("invalid journal sequence %d after %d at %d", first, want, offset)
		}
		want = last
		if first <= floorFrom && floorFrom <= last {
			floorCut = cutPoint{offset: offset, previous: first - 1}
		}
		if !records[len(records)-1].AcceptedAt.Before(cutoff) {
			cut = cutPoint{offset: offset, previous: first - 1}
			break
		}
		offset += length
	}
	if floorCut.offset != 0 && floorCut.previous < cut.previous {
		cut = floorCut
	}
	return cut, nil
}
