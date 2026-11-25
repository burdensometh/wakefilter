package journal

import (
	"encoding/json"
	"errors"
	"math"
)

// AppendBatch puts a contiguous sequence range in one checksummed frame.
// Recovery can discard a torn frame without exposing a prefix of the batch.
func (s *Store) AppendBatch(count int, build func(position int, sequence uint64) Receipt) ([]Receipt, error) {
	if count < 1 || count > MaxBatch {
		return nil, errors.New("invalid batch length")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.canWrite(); err != nil {
		return nil, err
	}
	if uint64(count) > math.MaxUint64-s.last {
		return nil, errors.New("receipt sequence space exhausted")
	}
	records := make([]Receipt, count)
	for position := range records {
		sequence := s.last + uint64(position) + 1
		record := build(position, sequence)
		if record.Sequence != sequence {
			return nil, errors.New("receipt has incorrect allocated sequence")
		}
		if err := record.validate(); err != nil {
			return nil, err
		}
		records[position] = record
	}
	data, err := json.Marshal(records)
	if err != nil {
		return nil, err
	}
	if len(data) > maxFrameBytes {
		return nil, errors.New("encoded batch exceeds format limit")
	}
	if err := s.commit(envelope(data)); err != nil {
		return nil, err
	}
	for _, record := range records {
		s.recent.add(record)
	}
	s.last += uint64(count)
	return records, nil
}
