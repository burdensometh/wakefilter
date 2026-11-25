package wire

import (
	"errors"
	"fmt"
	"net/http"

	"wakefilter/internal/journal"
)

func (a *API) checkJournal(writer http.ResponseWriter, req *http.Request) {
	values, err := query(req, "bytes")
	if err != nil {
		a.error(writer, err)
		return
	}
	budget, err := queryUint(values, "bytes", 1<<20)
	if err != nil {
		a.error(writer, err)
		return
	}
	if budget < 32 || budget > journal.MaxCheckBytes {
		a.error(writer, invalidInput(fmt.Errorf("bytes must be between 32 and %d", journal.MaxCheckBytes)))
		return
	}
	select {
	case a.checkSlot <- struct{}{}:
		defer func() { <-a.checkSlot }()
	default:
		a.problem(writer, http.StatusConflict, "check_in_progress", "a journal check is already running", nil)
		return
	}
	result, err := a.relay.Journal().Check(req.Context(), int64(budget))
	if err != nil {
		var corrupt *journal.CheckError
		if errors.As(err, &corrupt) {
			a.problem(writer, http.StatusConflict, "check_failed", err.Error(), result)
		} else {
			a.error(writer, err)
		}
		return
	}
	a.json(writer, http.StatusOK, result)
}
