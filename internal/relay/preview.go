package relay

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"sort"
	"strings"
	"time"

	"wakefilter/internal/routes"
)

// Bound batch previews let a publisher commit exactly the routing plan it
// inspected. A ticket snapshots, for every item, the subscriptions that matched
// at preview time together with their selector generations. Commit re-derives
// the live routing and refuses the whole batch when anything relevant moved.
const (
	previewTTLDefault = 10 * time.Minute
	previewMaxTickets = 256
	previewIDBytes    = 16
	previewIDPrefix   = "pv_"
)

// Preview rejection codes. The wire layer maps them to HTTP statuses.
const (
	PreviewUnknown         = "preview_unknown"
	PreviewExpired         = "preview_expired"
	PreviewContentMismatch = "preview_content_mismatch"
	PreviewChanged         = "preview_changed"
)

// PreviewTarget is one target bound to a preview item.
type PreviewTarget struct {
	Subscription uint64 `json:"subscription"`
	Generation   uint64 `json:"generation"`
}

// PreviewBinding is the per-item routing snapshot captured by a preview.
type PreviewBinding struct {
	Index   int             `json:"index"`
	Topic   string          `json:"topic"`
	Targets []PreviewTarget `json:"targets"`
}

// TargetChange describes one target whose live state diverges from the preview.
type TargetChange struct {
	Subscription       uint64 `json:"subscription"`
	ExpectedGeneration uint64 `json:"expected_generation"`
	ActualGeneration   uint64 `json:"actual_generation"`
	Change             string `json:"change"`
}

// ItemChange lists every target divergence for one batch item.
type ItemChange struct {
	Index   int            `json:"index"`
	Topic   string         `json:"topic"`
	Changes []TargetChange `json:"changes"`
}

// PreviewError is an explicit whole-batch rejection of a bound commit. No
// journal frame is appended and no queue frame is enqueued.
type PreviewError struct {
	Code    string `json:"code"`
	Message string `json:"message"`
	Details any    `json:"details,omitempty"`
}

func (e *PreviewError) Error() string { return e.Message }

// CommitBatchRequest references the selected preview. Events are optional:
// when omitted the server commits the exact content captured by the ticket;
// when supplied they must fingerprint identically to the previewed batch.
type CommitBatchRequest struct {
	PreviewID string         `json:"preview_id"`
	Events    []routes.Input `json:"events"`
}

// previewTicket is the process-local, single-commit plan stored for a preview.
type previewTicket struct {
	id        string
	createdAt time.Time
	expiresAt time.Time
	drafts    []routes.Draft
	digest    [sha256.Size]byte
	bindings  []PreviewBinding
}

func newPreviewID() (string, error) {
	var raw [previewIDBytes]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", fmt.Errorf("generate preview id: %w", err)
	}
	return previewIDPrefix + hex.EncodeToString(raw[:]), nil
}

// batchContentDigest fingerprints the canonical prepared batch. Draft payloads
// are already JSON-compacted and topics/keys are validated, so equal content
// always yields the same digest regardless of harmless JSON whitespace.
func batchContentDigest(drafts []routes.Draft) [sha256.Size]byte {
	hash := sha256.New()
	var length [8]byte
	writeUint := func(value uint64) {
		binary.BigEndian.PutUint64(length[:], value)
		_, _ = hash.Write(length[:])
	}
	writeBytes := func(value []byte) {
		writeUint(uint64(len(value)))
		_, _ = hash.Write(value)
	}
	writeUint(uint64(len(drafts)))
	for _, draft := range drafts {
		writeBytes([]byte(draft.Topic.String()))
		writeBytes([]byte(draft.Key))
		writeBytes(draft.Payload)
	}
	var digest [sha256.Size]byte
	copy(digest[:], hash.Sum(nil))
	return digest
}

func bindingFromMatch(index int, topic string, match routes.Match) PreviewBinding {
	targets := make([]PreviewTarget, 0, len(match.Targets))
	for _, sub := range match.Targets {
		targets = append(targets, PreviewTarget{
			Subscription: sub.ID(),
			Generation:   sub.Generation(),
		})
	}
	sort.Slice(targets, func(i, j int) bool { return targets[i].Subscription < targets[j].Subscription })
	return PreviewBinding{Index: index, Topic: topic, Targets: targets}
}

// issuePreview stores the immutable plan. Callers must hold s.mu.
func (s *Server) issuePreview(drafts []routes.Draft, plan []routes.Match) (*previewTicket, error) {
	now := time.Now().UTC()
	s.reapPreviews(now)
	id, err := newPreviewID()
	if err != nil {
		return nil, err
	}
	bindings := make([]PreviewBinding, len(drafts))
	for i := range drafts {
		bindings[i] = bindingFromMatch(i, drafts[i].Topic.String(), plan[i])
	}
	ttl := s.previewTTL
	if ttl <= 0 {
		ttl = previewTTLDefault
	}
	ticket := &previewTicket{
		id:        id,
		createdAt: now,
		expiresAt: now.Add(ttl),
		drafts:    drafts,
		digest:    batchContentDigest(drafts),
		bindings:  bindings,
	}
	if len(s.previews) >= previewMaxTickets {
		s.evictOldestPreview()
	}
	s.previews[id] = ticket
	s.counts.PreviewIssued++
	return ticket, nil
}

// reapPreviews drops expired tickets. Callers must hold s.mu.
func (s *Server) reapPreviews(now time.Time) {
	for id, ticket := range s.previews {
		if !now.Before(ticket.expiresAt) {
			delete(s.previews, id)
		}
	}
}

// evictOldestPreview bounds ticket memory under a flood of previews. Callers
// must hold s.mu.
func (s *Server) evictOldestPreview() {
	oldestID := ""
	var oldest time.Time
	for id, ticket := range s.previews {
		if oldestID == "" || ticket.createdAt.Before(oldest) {
			oldestID = id
			oldest = ticket.createdAt
		}
	}
	if oldestID != "" {
		delete(s.previews, oldestID)
	}
}

// diffTargets compares two subscription-id-sorted target lists and reports
// removals, additions, and generation changes.
func diffTargets(wanted, actual []PreviewTarget) []TargetChange {
	changes := make([]TargetChange, 0)
	i, j := 0, 0
	for i < len(wanted) || j < len(actual) {
		switch {
		case j == len(actual) || (i < len(wanted) && wanted[i].Subscription < actual[j].Subscription):
			expected := wanted[i]
			changes = append(changes, TargetChange{
				Subscription:       expected.Subscription,
				ExpectedGeneration: expected.Generation,
				Change:             "removed",
			})
			i++
		case i == len(wanted) || actual[j].Subscription < wanted[i].Subscription:
			actualTarget := actual[j]
			changes = append(changes, TargetChange{
				Subscription:     actualTarget.Subscription,
				ActualGeneration: actualTarget.Generation,
				Change:           "added",
			})
			j++
		default:
			expected, current := wanted[i], actual[j]
			if expected.Generation != current.Generation {
				changes = append(changes, TargetChange{
					Subscription:       expected.Subscription,
					ExpectedGeneration: expected.Generation,
					ActualGeneration:   current.Generation,
					Change:             "generation_changed",
				})
			}
			i++
			j++
		}
	}
	return changes
}

// checkPreviewBindings re-derives the live match for every item and compares
// the exact target identities and generations against the ticket snapshot.
// Changes to subscriptions that no batch item targets are invisible here.
// Callers must hold s.mu.
func (s *Server) checkPreviewBindings(ticket *previewTicket) []ItemChange {
	changes := make([]ItemChange, 0)
	for _, binding := range ticket.bindings {
		live := s.routes.Preview(ticket.drafts[binding.Index].Topic)
		current := make([]PreviewTarget, 0, len(live))
		for _, view := range live {
			current = append(current, PreviewTarget{
				Subscription: view.Subscription,
				Generation:   view.Generation,
			})
		}
		if targetChanges := diffTargets(binding.Targets, current); len(targetChanges) > 0 {
			changes = append(changes, ItemChange{
				Index:   binding.Index,
				Topic:   binding.Topic,
				Changes: targetChanges,
			})
		}
	}
	return changes
}

// CommitBatch validates a selected preview and commits its exact batch. The
// whole batch is rejected before any journal write or queue enqueue when the
// binding drifted or live capacity cannot absorb the batch. A rejected ticket
// stays usable so a transient capacity failure can be retried after drains;
// a successful commit consumes the ticket.
func (s *Server) CommitBatch(request CommitBatchRequest) (BatchReceipt, error) {
	reference := strings.TrimSpace(request.PreviewID)
	if reference == "" {
		return BatchReceipt{}, fmt.Errorf("%w: preview_id is required", ErrInput)
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopping {
		return BatchReceipt{}, ErrClosing
	}

	ticket, ok := s.previews[reference]
	if !ok {
		return BatchReceipt{}, &PreviewError{
			Code:    PreviewUnknown,
			Message: "preview ticket is unknown or has already been consumed",
		}
	}
	now := time.Now().UTC()
	if !now.Before(ticket.expiresAt) {
		delete(s.previews, reference)
		s.counts.PreviewExpired++
		return BatchReceipt{}, &PreviewError{
			Code:    PreviewExpired,
			Message: "preview has expired; create a new batch preview and commit its ticket",
		}
	}

	drafts := ticket.drafts
	if len(request.Events) > 0 {
		prepared, err := prepareBatch(BatchRequest{Events: request.Events})
		if err != nil {
			return BatchReceipt{}, err
		}
		if batchContentDigest(prepared) != ticket.digest {
			s.counts.PreviewStale++
			return BatchReceipt{}, &PreviewError{
				Code:    PreviewContentMismatch,
				Message: "committed events do not match the content of the selected preview",
				Details: map[string]any{"preview_id": reference},
			}
		}
		drafts = prepared
	}

	if itemChanges := s.checkPreviewBindings(ticket); len(itemChanges) > 0 {
		s.counts.PreviewStale++
		return BatchReceipt{}, &PreviewError{
			Code:    PreviewChanged,
			Message: "a preview target or match generation changed; re-preview and submit the new ticket",
			Details: map[string]any{"preview_id": reference, "items": itemChanges},
		}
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

	receipt, err := s.appendBatchReceipts(drafts, plan)
	if err != nil {
		return BatchReceipt{}, err
	}
	delete(s.previews, reference)
	s.counts.PreviewCommits++
	return receipt, nil
}
