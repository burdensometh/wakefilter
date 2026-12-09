package relay

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"time"

	"wakefilter/internal/journal"
	"wakefilter/internal/policy"
	"wakefilter/internal/routes"
)

type AdmissionError struct {
	BatchIndex  *int            `json:"batch_index,omitempty"`
	Reason      string          `json:"reason"`
	Targets     int             `json:"targets"`
	FanoutLimit int             `json:"fanout_limit,omitempty"`
	Blocked     []routes.Reject `json:"blocked,omitempty"`
}

func (e *AdmissionError) Error() string { return e.Reason }

func (s *Server) Publish(input routes.Input) (journal.Receipt, error) {
	draft, err := routes.Prepare(input)
	if err != nil {
		return journal.Receipt{}, fmt.Errorf("%w: %s", ErrInput, err)
	}
	digest := sha256.Sum256(draft.Payload)

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopping {
		return journal.Receipt{}, ErrClosing
	}
	match := s.routes.Match(draft.Topic, draft.Cost)
	if len(match.Targets) > s.limits.Fanout {
		s.counts.FanoutRefused++
		return journal.Receipt{}, &AdmissionError{
			Reason:      "fanout_limit",
			Targets:     len(match.Targets),
			FanoutLimit: s.limits.Fanout,
		}
	}
	if len(match.Rejects) != 0 {
		s.counts.PressureRefused++
		return journal.Receipt{}, &AdmissionError{
			Reason:  "queue_pressure",
			Targets: len(match.Targets),
			Blocked: match.Rejects,
		}
	}
	now := time.Now().UTC()
	revision := s.policy.Current()
	receipt, err := s.journal.Append(func(sequence uint64) journal.Receipt {
		return journal.Receipt{
			Sequence:       sequence,
			Topic:          draft.Topic.String(),
			Key:            draft.Key,
			PayloadBytes:   len(draft.Payload),
			PayloadSHA256:  hex.EncodeToString(digest[:]),
			Targets:        len(match.Targets),
			PolicyRevision: revision.Number,
			AcceptedAt:     now,
		}
	})
	if err != nil {
		s.counts.LedgerRefused++
		return journal.Receipt{}, err
	}
	s.dispatch(draft, match, receipt, revision.Wait.Mode)
	return receipt, nil
}

func (s *Server) dispatch(draft routes.Draft, match routes.Match, receipt journal.Receipt, mode policy.Mode) {
	event := draft.Stamp(receipt.Sequence, receipt.AcceptedAt)
	event.CacheStreamJSON(marshalEvent(event))
	for _, target := range match.Targets {
		target.Enqueue(event, draft.Cost)
		if target.State() == routes.Active && mode == policy.Adaptive {
			s.bells[target.ID()].Signal()
		}
	}
	s.counts.Accepted++
	s.counts.QueuedCopies += uint64(len(match.Targets))
	if len(match.Targets) == 0 {
		s.counts.NoMatch++
	}
}

// marshalEvent encodes the event exactly as the stream's JSON encoder does
// (HTML escaping off), once per admitted event rather than once per reader.
func marshalEvent(event routes.Event) json.RawMessage {
	var buf bytes.Buffer
	encoder := json.NewEncoder(&buf)
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(event); err != nil {
		return nil
	}
	return bytes.TrimSuffix(buf.Bytes(), []byte("\n"))
}

type Preview struct {
	Topic       string             `json:"topic"`
	FanoutLimit int                `json:"fanout_limit"`
	Targets     []routes.MatchView `json:"targets"`
}

func (s *Server) Preview(topicName string) (Preview, error) {
	topic, err := routes.ParseTopic(topicName)
	if err != nil {
		return Preview{}, fmt.Errorf("%w: %s", ErrInput, err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return Preview{
		Topic:       topicName,
		FanoutLimit: s.limits.Fanout,
		Targets:     s.routes.Preview(topic),
	}, nil
}
