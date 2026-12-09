package wire

import (
	"encoding/json"
	"errors"
	"net/http"
	"strings"

	"wakefilter/internal/relay"
	"wakefilter/internal/routes"
)

// batchEnvelope accepts the canonical preview_id as well as the common token
// aliases so clients can reference a selected preview using either the
// preview response field or a dedicated commit request.
type batchEnvelope struct {
	PreviewID    string         `json:"preview_id"`
	ID           string         `json:"id"`
	Token        string         `json:"token"`
	PreviewToken string         `json:"preview_token"`
	PlanID       string         `json:"plan_id"`
	Preview      previewIDValue `json:"preview"`
	Events       []routes.Input `json:"events"`
}

// previewIDValue accepts either a bare ticket string or an object carrying
// the ticket under preview_id/id/token.
type previewIDValue struct {
	value string
}

func (p *previewIDValue) UnmarshalJSON(data []byte) error {
	var text string
	if err := json.Unmarshal(data, &text); err == nil {
		p.value = strings.TrimSpace(text)
		return nil
	}
	var object struct {
		PreviewID string `json:"preview_id"`
		ID        string `json:"id"`
		Token     string `json:"token"`
	}
	if err := json.Unmarshal(data, &object); err != nil {
		return err
	}
	p.value = firstNonEmpty(object.PreviewID, object.ID, object.Token)
	return nil
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if trimmed := strings.TrimSpace(value); trimmed != "" {
			return trimmed
		}
	}
	return ""
}

func (b batchEnvelope) previewReference() string {
	return firstNonEmpty(
		b.PreviewID, b.ID, b.Token, b.PreviewToken, b.PlanID, b.Preview.value,
	)
}

// previewReferenceFromRequest lets a caller pass the ticket on a header when
// the JSON body carries only the batch content.
func previewReferenceFromRequest(req *http.Request, bodyReference string) string {
	if reference := firstNonEmpty(bodyReference); reference != "" {
		return reference
	}
	for _, header := range []string{
		"X-WakeFilter-Preview-Id",
		"X-WakeFilter-Preview",
		"X-Preview-Id",
	} {
		if reference := firstNonEmpty(req.Header.Get(header)); reference != "" {
			return reference
		}
	}
	return ""
}

func (a *API) publishBatch(writer http.ResponseWriter, req *http.Request) {
	var envelope batchEnvelope
	if err := decode(writer, req, a.limits.BodyBytes, &envelope); err != nil {
		a.error(writer, err)
		return
	}
	reference := previewReferenceFromRequest(req, envelope.previewReference())
	if reference != "" {
		result, err := a.relay.CommitBatch(relay.CommitBatchRequest{
			PreviewID: reference,
			Events:    envelope.Events,
		})
		if err != nil {
			a.error(writer, err)
			return
		}
		a.json(writer, http.StatusAccepted, result)
		return
	}
	result, err := a.relay.PublishBatch(relay.BatchRequest{Events: envelope.Events})
	if err != nil {
		a.error(writer, err)
		return
	}
	a.json(writer, http.StatusAccepted, result)
}

func (a *API) commitBatch(writer http.ResponseWriter, req *http.Request) {
	var envelope batchEnvelope
	if err := decode(writer, req, a.limits.BodyBytes, &envelope); err != nil {
		a.error(writer, err)
		return
	}
	reference := previewReferenceFromRequest(req, envelope.previewReference())
	if reference == "" {
		a.error(writer, invalidInput(errors.New("preview_id is required to commit a selected preview")))
		return
	}
	result, err := a.relay.CommitBatch(relay.CommitBatchRequest{
		PreviewID: reference,
		Events:    envelope.Events,
	})
	if err != nil {
		a.error(writer, err)
		return
	}
	a.json(writer, http.StatusAccepted, result)
}

func (a *API) previewBatch(writer http.ResponseWriter, req *http.Request) {
	var envelope batchEnvelope
	if err := decode(writer, req, a.limits.BodyBytes, &envelope); err != nil {
		a.error(writer, err)
		return
	}
	result, err := a.relay.PreviewBatch(relay.BatchRequest{Events: envelope.Events})
	if err != nil {
		a.error(writer, err)
		return
	}
	a.json(writer, http.StatusOK, result)
}
