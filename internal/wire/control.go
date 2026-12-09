package wire

import (
	"fmt"
	"net/http"
	"os"
	"strconv"

	"wakefilter/internal/journal"
	"wakefilter/internal/policy"
	"wakefilter/internal/relay"
)

func (a *API) controlHealth(writer http.ResponseWriter, _ *http.Request) {
	status := a.relay.Status()
	code := http.StatusOK
	if !status.Running {
		code = http.StatusServiceUnavailable
	}
	a.json(writer, code, struct {
		Ready    bool   `json:"ready"`
		PID      int    `json:"pid"`
		Revision uint64 `json:"revision"`
	}{Ready: status.Running, PID: os.Getpid(), Revision: status.Policy.Number})
}

func (a *API) status(writer http.ResponseWriter, _ *http.Request) {
	a.json(writer, http.StatusOK, a.relay.Status())
}

func (a *API) currentPolicy(writer http.ResponseWriter, _ *http.Request) {
	a.json(writer, http.StatusOK, a.relay.Policy())
}

func (a *API) policyHistory(writer http.ResponseWriter, _ *http.Request) {
	a.json(writer, http.StatusOK, a.relay.History())
}

func (a *API) changePolicy(writer http.ResponseWriter, req *http.Request) {
	var change policy.Change
	if err := decode(writer, req, 4096, &change); err != nil {
		a.error(writer, err)
		return
	}
	revision, err := a.relay.Update(change)
	if err != nil {
		writer.Header().Set("X-WakeFilter-Policy", strconv.FormatUint(revision.Number, 10))
		a.error(writer, err)
		return
	}
	a.json(writer, http.StatusOK, revision)
}

func (a *API) restorePolicy(writer http.ResponseWriter, req *http.Request) {
	var change policy.Restore
	if err := decode(writer, req, 4096, &change); err != nil {
		a.error(writer, err)
		return
	}
	revision, err := a.relay.Restore(change)
	if err != nil {
		writer.Header().Set("X-WakeFilter-Policy", strconv.FormatUint(revision.Number, 10))
		a.error(writer, err)
		return
	}
	a.json(writer, http.StatusOK, revision)
}

func (a *API) subscriptions(writer http.ResponseWriter, req *http.Request) {
	values, err := query(req, "retired")
	if err != nil {
		a.error(writer, err)
		return
	}
	wantRetired := false
	if values.Has("retired") {
		switch values.Get("retired") {
		case "true":
			wantRetired = true
		case "false":
		default:
			a.error(writer, invalidInput(fmt.Errorf("retired must be true or false")))
			return
		}
	}
	a.json(writer, http.StatusOK, a.relay.List(wantRetired))
}

func (a *API) preview(writer http.ResponseWriter, req *http.Request) {
	values, err := query(req, "topic")
	if err != nil {
		a.error(writer, err)
		return
	}
	result, err := a.relay.Preview(values.Get("topic"))
	if err != nil {
		a.error(writer, err)
		return
	}
	a.json(writer, http.StatusOK, result)
}

func (a *API) journalStatus(writer http.ResponseWriter, _ *http.Request) {
	a.json(writer, http.StatusOK, a.relay.Journal().Status())
}

func (a *API) receipt(writer http.ResponseWriter, req *http.Request) {
	sequence, err := pathID(req, "sequence")
	if err != nil {
		a.error(writer, err)
		return
	}
	event, err := a.relay.Journal().Get(sequence)
	if err != nil {
		a.error(writer, err)
		return
	}
	a.json(writer, http.StatusOK, event)
}

func (a *API) receipts(writer http.ResponseWriter, req *http.Request) {
	values, err := query(req, "after", "limit")
	if err != nil {
		a.error(writer, err)
		return
	}
	after, err := queryUint(values, "after", 0)
	if err != nil {
		a.error(writer, err)
		return
	}
	limit, err := queryUint(values, "limit", 100)
	if err != nil {
		a.error(writer, err)
		return
	}
	if limit == 0 || limit > 512 {
		a.error(writer, invalidInput(fmt.Errorf("limit must be between 1 and 512")))
		return
	}
	page, err := a.relay.Journal().Page(after, int(limit))
	if err != nil {
		writer.Header().Set("X-WakeFilter-Oldest", strconv.FormatUint(page.Bounds.Oldest, 10))
		writer.Header().Set("X-WakeFilter-Newest", strconv.FormatUint(page.Bounds.Newest, 10))
		a.error(writer, err)
		return
	}
	a.json(writer, http.StatusOK, page)
}

type compactRequest struct {
	Keep *int `json:"keep"`
}

func (a *API) compact(writer http.ResponseWriter, req *http.Request) {
	var input compactRequest
	if err := decode(writer, req, 1024, &input); err != nil {
		a.error(writer, err)
		return
	}
	if input.Keep == nil || *input.Keep < 0 || *input.Keep > 32768 {
		a.error(writer, invalidInput(fmt.Errorf("keep must specify a retention between 0 and 32768")))
		return
	}
	result, err := a.relay.Compact(*input.Keep)
	if err != nil {
		a.logger.Printf("compact journal: %v", err)
		a.problem(writer, http.StatusConflict, "compact_incomplete", err.Error(), result)
		return
	}
	a.json(writer, http.StatusOK, result)
}

func (a *API) retention(writer http.ResponseWriter, _ *http.Request) {
	a.json(writer, http.StatusOK, a.relay.Retention())
}

func (a *API) changeRetention(writer http.ResponseWriter, req *http.Request) {
	var change relay.RetentionChange
	if err := decode(writer, req, 1024, &change); err != nil {
		a.error(writer, err)
		return
	}
	state, err := a.relay.UpdateRetention(change)
	if err != nil {
		writer.Header().Set("X-WakeFilter-Retention", strconv.FormatUint(state.Revision, 10))
		a.error(writer, err)
		return
	}
	a.json(writer, http.StatusOK, state)
}

func (a *API) cleans(writer http.ResponseWriter, _ *http.Request) {
	a.json(writer, http.StatusOK, struct {
		Cleans []journal.CleanEvent `json:"cleans"`
	}{Cleans: a.relay.Journal().Cleans()})
}
