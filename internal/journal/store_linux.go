package journal

import (
	"bufio"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"syscall"
)

var (
	ErrFull     = errors.New("journal byte limit reached")
	ErrClosed   = errors.New("journal is closed")
	ErrUnusable = errors.New("journal needs recovery")
	ErrLocked   = errors.New("journal is already open by another process")
)

type Options struct {
	Recent   int
	MaxBytes int64
	Sync     bool
}

type Store struct {
	mu        sync.Mutex
	file      *os.File
	lock      *os.File
	dir       *os.File
	path      string
	options   Options
	previous  uint64
	last      uint64
	size      int64
	recent    index
	cleans    []CleanEvent
	closed    bool
	failure   error
	recovery  Recovery
	cursorKey [32]byte
}

type Recovery struct {
	ReopenedRecords uint64 `json:"reopened_records"`
	TruncatedBytes  int64  `json:"truncated_bytes"`
}

type Status struct {
	Bounds       Bounds   `json:"bounds"`
	Bytes        int64    `json:"bytes"`
	MaxBytes     int64    `json:"max_bytes"`
	FilePrevious uint64   `json:"file_previous"`
	Sync         bool     `json:"sync"`
	Usable       bool     `json:"usable"`
	Recovery     Recovery `json:"recovery"`
}

func Open(directory string, options Options) (*Store, error) {
	if options.Recent < 1 || options.Recent > 32768 || options.MaxBytes < fileHeaderSize {
		return nil, errors.New("invalid journal limits")
	}
	if err := os.MkdirAll(directory, 0700); err != nil {
		return nil, err
	}
	dir, err := os.Open(directory)
	if err != nil {
		return nil, err
	}
	lock, err := os.OpenFile(filepath.Join(directory, "events.lock"), os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		dir.Close()
		return nil, err
	}
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		lock.Close()
		dir.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) {
			return nil, ErrLocked
		}
		return nil, err
	}
	store := &Store{
		lock:    lock,
		dir:     dir,
		path:    filepath.Join(directory, "events.log"),
		options: options,
		recent:  newIndex(options.Recent),
	}
	if _, err := rand.Read(store.cursorKey[:]); err != nil {
		store.Close()
		return nil, err
	}
	if err := store.initialize(); err != nil {
		store.Close()
		return nil, err
	}
	return store, nil
}

func (s *Store) initialize() error {
	file, err := os.OpenFile(s.path, os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return err
	}
	s.file = file
	info, err := file.Stat()
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return errors.New("journal path is not a regular file")
	}
	if info.Size() == 0 {
		if err := writeAll(file, makeHeader(0)); err != nil {
			return err
		}
		if err := file.Sync(); err != nil {
			return err
		}
		if err := s.dir.Sync(); err != nil {
			return err
		}
		s.size = fileHeaderSize
		return nil
	}
	if info.Size() > s.options.MaxBytes {
		return fmt.Errorf("journal has %d bytes, above configured limit %d", info.Size(), s.options.MaxBytes)
	}
	return s.recover(info.Size())
}

func (s *Store) recover(fileSize int64) error {
	reader := bufio.NewReaderSize(s.file, 64<<10)
	previous, err := readHeader(reader)
	if err != nil {
		return err
	}
	s.previous = previous
	s.last = previous
	s.size = fileHeaderSize
	for s.size < fileSize {
		records, length, err := readFrame(reader)
		if err == io.ErrUnexpectedEOF {
			if err := s.truncate(s.size); err != nil {
				return fmt.Errorf("recover torn receipt at %d: %w", s.size, err)
			}
			s.recovery.TruncatedBytes = fileSize - s.size
			break
		}
		if err != nil {
			return fmt.Errorf("read journal at %d: %w", s.size, err)
		}
		for _, record := range records {
			want, err := nextSequence(s.last)
			if err != nil || record.Sequence != want {
				return fmt.Errorf("invalid journal sequence %d after %d at %d", record.Sequence, s.last, s.size)
			}
			s.last = record.Sequence
			s.recent.add(record)
			s.recovery.ReopenedRecords++
		}
		s.size += length
	}
	return nil
}

func (s *Store) truncate(offset int64) error {
	if err := s.file.Truncate(offset); err != nil {
		return err
	}
	return s.file.Sync()
}

func (s *Store) Append(build func(uint64) Receipt) (Receipt, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.canWrite(); err != nil {
		return Receipt{}, err
	}
	sequence, err := nextSequence(s.last)
	if err != nil {
		return Receipt{}, err
	}
	record := build(sequence)
	if record.Sequence != sequence {
		return Receipt{}, errors.New("receipt has incorrect allocated sequence")
	}
	raw, err := encode(record)
	if err != nil {
		return Receipt{}, err
	}
	if err := s.commit(raw); err != nil {
		return Receipt{}, err
	}
	s.last = sequence
	s.recent.add(record)
	return record, nil
}

func (s *Store) commit(raw []byte) error {
	if int64(len(raw)) > s.options.MaxBytes-s.size {
		return ErrFull
	}
	if err := s.appendRaw(raw); err != nil {
		if rollback := s.truncate(s.size); rollback != nil {
			s.failure = errors.Join(err, rollback)
			return errors.Join(ErrUnusable, s.failure)
		}
		return err
	}
	s.size += int64(len(raw))
	return nil
}

func (s *Store) appendRaw(raw []byte) error {
	n, err := s.file.WriteAt(raw, s.size)
	if err != nil {
		return err
	}
	if n < len(raw) {
		return io.ErrShortWrite
	}
	if s.options.Sync {
		return s.file.Sync()
	}
	return nil
}

func (s *Store) canWrite() error {
	switch {
	case s.closed:
		return ErrClosed
	case s.failure != nil:
		return errors.Join(ErrUnusable, s.failure)
	default:
		return nil
	}
}

func (s *Store) Get(sequence uint64) (Receipt, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.recent.get(sequence, s.last)
}

func (s *Store) Page(after uint64, limit int) (Page, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.recent.page(after, limit, s.last)
}

func (s *Store) Status() Status {
	s.mu.Lock()
	defer s.mu.Unlock()
	return Status{
		Bounds:       s.recent.bounds(s.last),
		Bytes:        s.size,
		MaxBytes:     s.options.MaxBytes,
		FilePrevious: s.previous,
		Sync:         s.options.Sync,
		Usable:       !s.closed && s.failure == nil,
		Recovery:     s.recovery,
	}
}

// Cleans reports the most recent compaction and retention trims, oldest first.
func (s *Store) Cleans() []CleanEvent {
	s.mu.Lock()
	defer s.mu.Unlock()
	result := make([]CleanEvent, len(s.cleans))
	copy(result, s.cleans)
	return result
}

func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	var err error
	if s.file != nil {
		err = s.file.Close()
	}
	return errors.Join(err, s.lock.Close(), s.dir.Close())
}
