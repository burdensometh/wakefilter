package journal

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"
)

type CompactResult struct {
	Before          int64  `json:"before_bytes"`
	After           int64  `json:"after_bytes"`
	Bounds          Bounds `json:"bounds"`
	FilePrevious    uint64 `json:"file_previous"`
	Installed       bool   `json:"installed"`
	DirectorySynced bool   `json:"directory_synced"`
}

// CleanEvent describes one installed removal of a receipt prefix. The
// removed range is everything up to and including RemovedThrough.
type CleanEvent struct {
	CleanedAt      time.Time `json:"cleaned_at"`
	Origin         string    `json:"origin"`
	RemovedThrough uint64    `json:"removed_through"`
	Removed        uint64    `json:"removed"`
	BeforeBytes    int64     `json:"before_bytes"`
	AfterBytes     int64     `json:"after_bytes"`
}

const (
	cleanHistoryLimit = 32
	CleanOriginAuto   = "auto"
	CleanOriginManual = "manual"
)

// Compact retains a contiguous tail and the last used sequence. The live data
// descriptor changes only after the replacement has been written and renamed.
func (s *Store) Compact(keep int) (CompactResult, error) {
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
	if keep < 0 || keep > s.options.Recent {
		return result, fmt.Errorf("retention must be between 0 and %d receipts", s.options.Recent)
	}
	tail := s.recent.tail(keep)
	previous := s.last
	if len(tail) > 0 {
		previous = tail[0].Sequence - 1
	}
	if previous == s.previous {
		result.DirectorySynced = true
		return result, nil
	}
	file, err := os.CreateTemp(filepath.Dir(s.path), ".events-compact-")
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
	size, err := writeReplacement(file, previous, tail)
	if err != nil {
		return result, err
	}
	if size > s.options.MaxBytes {
		return result, ErrFull
	}
	if err := os.Rename(file.Name(), s.path); err != nil {
		return result, err
	}
	installed = true
	return result, s.adopt(file, size, previous, tail, CleanOriginManual, &result)
}

// adopt swaps a renamed replacement into the live position. The caller holds
// the lock and has already synced the replacement content.
func (s *Store) adopt(file *os.File, size int64, previous uint64, kept []Receipt, origin string, result *CompactResult) error {
	old := s.file
	removed := previous - s.previous
	s.file = file
	s.size = size
	s.previous = previous
	s.recent = newIndex(s.options.Recent)
	for _, record := range kept {
		s.recent.add(record)
	}
	result.After = size
	result.Bounds = s.recent.bounds(s.last)
	result.FilePrevious = previous
	result.Installed = true
	syncErr := s.dir.Sync()
	if syncErr != nil {
		s.failure = fmt.Errorf("sync journal directory after install: %w", syncErr)
	} else {
		result.DirectorySynced = true
	}
	s.recordClean(origin, result.Before, previous, removed)
	return errors.Join(s.failure, old.Close())
}

func (s *Store) recordClean(origin string, before int64, through uint64, removed uint64) {
	if removed == 0 {
		return
	}
	s.cleans = append(s.cleans, CleanEvent{
		CleanedAt:      time.Now().UTC(),
		Origin:         origin,
		RemovedThrough: through,
		Removed:        removed,
		BeforeBytes:    before,
		AfterBytes:     s.size,
	})
	if len(s.cleans) > cleanHistoryLimit {
		s.cleans = append([]CleanEvent(nil), s.cleans[len(s.cleans)-cleanHistoryLimit:]...)
	}
}

func writeReplacement(file *os.File, previous uint64, tail []Receipt) (int64, error) {
	if err := writeAll(file, makeHeader(previous)); err != nil {
		return 0, err
	}
	size := int64(fileHeaderSize)
	for _, record := range tail {
		raw, err := encode(record)
		if err != nil {
			return 0, err
		}
		if err := writeAll(file, raw); err != nil {
			return 0, err
		}
		size += int64(len(raw))
	}
	if err := file.Sync(); err != nil {
		return 0, err
	}
	return size, nil
}
