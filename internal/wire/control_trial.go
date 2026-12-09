package wire

import (
	"fmt"
	"net/http"
	"strconv"
	"strings"

	"wakefilter/internal/policy"
)

// trialCreateInput is the strict control-boundary shape for starting a trial.
// It declares the canonical fields plus accepted spelling aliases; any other
// key is rejected by policy.DecodeObject's unknown-field check.
type trialCreateInput struct {
	ExpectedRevision uint64      `json:"expected_revision"`
	Mode             policy.Mode `json:"mode"`
	IntervalMS       int         `json:"interval_ms"`
	DurationMS       int         `json:"duration_ms"`
	Reason           string      `json:"reason,omitempty"`

	Expected     *uint64      `json:"expected,omitempty"`
	BaseRevision *uint64      `json:"base_revision,omitempty"`
	TTLMS        *int         `json:"ttl_ms,omitempty"`
	TrialMS      *int         `json:"trial_ms,omitempty"`
	TrialDurMS   *int         `json:"trial_duration_ms,omitempty"`
	LifetimeMS   *int         `json:"lifetime_ms,omitempty"`
	WindowMS     *int         `json:"window_ms,omitempty"`
	ExpiresInMS  *int         `json:"expires_in_ms,omitempty"`
	TimeoutMS    *int         `json:"timeout_ms,omitempty"`
	Duration     *int         `json:"duration,omitempty"`
	Wait         *policy.Wait `json:"wait,omitempty"`
}

func (in trialCreateInput) toRequest() policy.TrialRequest {
	request := policy.TrialRequest{
		ExpectedRevision: in.ExpectedRevision,
		Mode:             in.Mode,
		IntervalMS:       in.IntervalMS,
		DurationMS:       in.DurationMS,
		Reason:           in.Reason,
	}
	if request.ExpectedRevision == 0 {
		switch {
		case in.Expected != nil:
			request.ExpectedRevision = *in.Expected
		case in.BaseRevision != nil:
			request.ExpectedRevision = *in.BaseRevision
		}
	}
	if request.DurationMS == 0 {
		for _, alias := range []*int{
			in.TTLMS, in.TrialMS, in.TrialDurMS, in.LifetimeMS,
			in.WindowMS, in.ExpiresInMS, in.TimeoutMS, in.Duration,
		} {
			if alias != nil {
				request.DurationMS = *alias
				break
			}
		}
	}
	if in.Wait != nil {
		if request.Mode == "" {
			request.Mode = in.Wait.Mode
		}
		if request.IntervalMS == 0 {
			request.IntervalMS = in.Wait.IntervalMS
		}
	}
	return request
}

// startTrial handles POST /v1/policy/trials. The trial candidate becomes the
// effective wait immediately in the running process; existing streams are
// neither closed nor reconnected.
func (a *API) startTrial(writer http.ResponseWriter, req *http.Request) {
	var input trialCreateInput
	if err := decode(writer, req, 4096, &input); err != nil {
		a.error(writer, err)
		return
	}
	trial, err := a.relay.StartTrial(input.toRequest())
	if err != nil {
		writer.Header().Set("X-WakeFilter-Policy", strconv.FormatUint(a.relay.Policy().Number, 10))
		a.error(writer, err)
		return
	}
	writer.Header().Set("Location", "/v1/policy/trials/"+strconv.FormatUint(trial.ID, 10))
	a.json(writer, http.StatusCreated, trial)
}

func (a *API) trialList(writer http.ResponseWriter, _ *http.Request) {
	a.json(writer, http.StatusOK, a.relay.TrialList())
}

func (a *API) activeTrial(writer http.ResponseWriter, _ *http.Request) {
	trial, ok := a.relay.ActiveTrial()
	if !ok {
		a.problem(writer, http.StatusNotFound, "not_found", "no active policy trial", nil)
		return
	}
	a.json(writer, http.StatusOK, trial)
}

func (a *API) trialView(writer http.ResponseWriter, req *http.Request) {
	id, err := pathID(req, "trial")
	if err != nil {
		a.error(writer, err)
		return
	}
	trial, err := a.relay.Trial(id)
	if err != nil {
		a.error(writer, err)
		return
	}
	a.json(writer, http.StatusOK, trial)
}

func (a *API) confirmTrial(writer http.ResponseWriter, req *http.Request) {
	id, err := pathID(req, "trial")
	if err != nil {
		a.error(writer, err)
		return
	}
	trial, err := a.relay.ConfirmTrial(id)
	if err != nil {
		writer.Header().Set("X-WakeFilter-Policy", strconv.FormatUint(a.relay.Policy().Number, 10))
		a.error(writer, err)
		return
	}
	a.json(writer, http.StatusOK, trial)
}

func (a *API) cancelTrial(writer http.ResponseWriter, req *http.Request) {
	id, err := pathID(req, "trial")
	if err != nil {
		a.error(writer, err)
		return
	}
	trial, err := a.relay.CancelTrial(id)
	if err != nil {
		writer.Header().Set("X-WakeFilter-Policy", strconv.FormatUint(a.relay.Policy().Number, 10))
		a.error(writer, err)
		return
	}
	a.json(writer, http.StatusOK, trial)
}

// confirmTrialByBody handles the collection-level action shape
// POST /v1/policy/trials/confirm with {"trial_id": 1} (or {"id": 1}).
func (a *API) confirmTrialByBody(writer http.ResponseWriter, req *http.Request) {
	var body struct {
		TrialID uint64 `json:"trial_id"`
		ID      uint64 `json:"id"`
	}
	if err := decode(writer, req, 1024, &body); err != nil {
		a.error(writer, err)
		return
	}
	id := body.TrialID
	if id == 0 {
		id = body.ID
	}
	if id == 0 {
		a.error(writer, invalidInput(fmt.Errorf("trial_id must be a positive integer")))
		return
	}
	trial, err := a.relay.ConfirmTrial(id)
	if err != nil {
		a.error(writer, err)
		return
	}
	a.json(writer, http.StatusOK, trial)
}

// decideTrial handles the generic decision shape
// POST /v1/policy/trials/{id}/decision with {"decision":"confirm|cancel"}
// (the "action" spelling and keep/reject synonyms are accepted too).
func (a *API) decideTrial(writer http.ResponseWriter, req *http.Request) {
	id, err := pathID(req, "trial")
	if err != nil {
		a.error(writer, err)
		return
	}
	var body struct {
		Decision string `json:"decision"`
		Action   string `json:"action"`
	}
	if err := decode(writer, req, 1024, &body); err != nil {
		a.error(writer, err)
		return
	}
	decision := strings.ToLower(strings.TrimSpace(body.Decision))
	if decision == "" {
		decision = strings.ToLower(strings.TrimSpace(body.Action))
	}
	switch decision {
	case "confirm", "keep", "approve":
		trial, err := a.relay.ConfirmTrial(id)
		if err != nil {
			a.error(writer, err)
			return
		}
		a.json(writer, http.StatusOK, trial)
	case "cancel", "reject", "drop":
		trial, err := a.relay.CancelTrial(id)
		if err != nil {
			a.error(writer, err)
			return
		}
		a.json(writer, http.StatusOK, trial)
	default:
		a.error(writer, invalidInput(fmt.Errorf("decision must be confirm or cancel")))
	}
}
