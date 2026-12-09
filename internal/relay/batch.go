package relay

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strings"
	"time"

	"wakefilter/internal/journal"
	"wakefilter/internal/routes"
)

type BatchRequest struct {
	// PreviewID binds the request to a previously issued batch preview. When
	// empty the batch is planned and admitted live, preserving the plain
	// /v1/batches contract.
	PreviewID string         `json:"preview_id,omitempty"`
	Events    []routes.Input `json:"events"`
}

type BatchReceipt struct {
	FirstSequence uint64            `json:"first_sequence"`
	LastSequence  uint64            `json:"last_sequence"`
	Revision      uint64            `json:"policy_revision"`
	Receipts      []journal.Receipt `json:"receipts"`
}

type BatchPlan struct {
	Bindable  bool            `json:"bindable"`
	Revision  uint64          `json:"policy_revision"`
	PreviewID string          `json:"preview_id,omitempty"`
	TicketID  string          `json:"ticket_id,omitempty"`
	Token     string          `json:"token,omitempty"`
	ExpiresAt *time.Time      `json:"expires_at,omitempty"`
	Items     []PlannedItem   `json:"items"`
	Blocked   *AdmissionError `json:"blocked,omitempty"`
}

type PlannedItem struct {
	Index      int             `json:"index"`
	Topic      string          `json:"topic"`
	EventBytes int             `json:"queue_bytes"`
	Targets    int             `json:"targets"`
	Bindings   []PreviewTarget `json:"bindings,omitempty"`
}

func prepareBatch(input BatchRequest) ([]routes.Draft, error) {
	if len(input.Events) == 0 || len(input.Events) > journal.MaxBatch {
		return nil, fmt.Errorf("%w: events must contain 1 to %d items", ErrInput, journal.MaxBatch)
	}
	drafts := make([]routes.Draft, 0, len(input.Events))
	for index, item := range input.Events {
		event, err := routes.Prepare(item)
		if err != nil {
			return nil, fmt.Errorf("%w: item %d: %s", ErrInput, index, err)
		}
		drafts = append(drafts, event)
	}
	return drafts, nil
}

func (s *Server) plan(drafts []routes.Draft) ([]routes.Match, *AdmissionError) {
	plan := s.routes.Plan(drafts, s.limits.Fanout)
	final := plan[len(plan)-1]
	index := len(plan) - 1
	if len(final.Targets) > s.limits.Fanout {
		return plan, &AdmissionError{
			BatchIndex:  &index,
			Reason:      "fanout_limit",
			Targets:     len(final.Targets),
			FanoutLimit: s.limits.Fanout,
		}
	}
	if len(final.Rejects) > 0 {
		return plan, &AdmissionError{
			BatchIndex: &index,
			Reason:     "queue_pressure",
			Targets:    len(final.Targets),
			Blocked:    final.Rejects,
		}
	}
	return plan, nil
}

func (s *Server) PreviewBatch(input BatchRequest) (BatchPlan, error) {
	drafts, err := prepareBatch(input)
	if err != nil {
		return BatchPlan{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopping {
		return BatchPlan{}, ErrClosing
	}
	plan, blocked := s.plan(drafts)
	result := BatchPlan{
		Bindable: blocked == nil,
		Revision: s.policy.Current().Number,
		Items:    make([]PlannedItem, 0, len(plan)),
		Blocked:  blocked,
	}
	for i, match := range plan {
		result.Items = append(result.Items, PlannedItem{
			Index:      i,
			Topic:      drafts[i].Topic.String(),
			EventBytes: drafts[i].Cost,
			Targets:    len(match.Targets),
		})
	}
	if blocked == nil {
		// A bindable plan is the selected preview: freeze its target identities
		// and generations in a ticket the publisher can commit against.
		ticket, err := s.issuePreview(drafts, plan)
		if err != nil {
			return BatchPlan{}, err
		}
		expiresAt := ticket.expiresAt
		result.PreviewID = ticket.id
		result.TicketID = ticket.id
		result.Token = ticket.id
		result.ExpiresAt = &expiresAt
		for i := range result.Items {
			result.Items[i].Bindings = ticket.bindings[i].Targets
		}
	}
	return result, nil
}

func (s *Server) PublishBatch(input BatchRequest) (BatchReceipt, error) {
	if reference := strings.TrimSpace(input.PreviewID); reference != "" {
		return s.CommitBatch(CommitBatchRequest{PreviewID: reference, Events: input.Events})
	}
	drafts, err := prepareBatch(input)
	if err != nil {
		return BatchReceipt{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopping {
		return BatchReceipt{}, ErrClosing
	}
	plan, blocked := s.plan(drafts)
	if blocked != nil {
		if blocked.Reason == "fanout_limit" {
			s.counts.FanoutRefused++
		} else {
			s.counts.PressureRefused++
		}
		return BatchReceipt{}, blocked
	}
	return s.appendBatchReceipts(drafts, plan)
}

// appendBatchReceipts persists the whole batch as one journal frame and then
// enqueues every item in array order. The caller holds s.mu; all admission
// validation has already succeeded, so this is the single commit point and a
// journal failure leaves every queue untouched.
func (s *Server) appendBatchReceipts(drafts []routes.Draft, plan []routes.Match) (BatchReceipt, error) {
	digests := make([][sha256.Size]byte, len(drafts))
	for i, draft := range drafts {
		digests[i] = sha256.Sum256(draft.Payload)
	}
	revision := s.policy.Current()
	now := time.Now().UTC()
	receipts, err := s.journal.AppendBatch(len(drafts), func(index int, sequence uint64) journal.Receipt {
		draft := drafts[index]
		return journal.Receipt{
			Sequence:       sequence,
			Topic:          draft.Topic.String(),
			Key:            draft.Key,
			PayloadBytes:   len(draft.Payload),
			PayloadSHA256:  hex.EncodeToString(digests[index][:]),
			Targets:        len(plan[index].Targets),
			PolicyRevision: revision.Number,
			AcceptedAt:     now,
		}
	})
	if err != nil {
		s.counts.LedgerRefused++
		return BatchReceipt{}, err
	}
	for i, receipt := range receipts {
		s.dispatch(drafts[i], plan[i], receipt, revision.Wait.Mode)
	}
	return BatchReceipt{
		FirstSequence: receipts[0].Sequence,
		LastSequence:  receipts[len(receipts)-1].Sequence,
		Revision:      revision.Number,
		Receipts:      receipts,
	}, nil
}
