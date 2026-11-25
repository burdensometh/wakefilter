package wire

import (
	"errors"
	"fmt"
	"net/http"

	"wakefilter/internal/journal"
)

func (a *API) exportJournal(writer http.ResponseWriter, req *http.Request) {
	values, err := query(req, "cursor", "limit", "bytes")
	if err != nil {
		a.error(writer, err)
		return
	}
	limit, err := queryUint(values, "limit", 100)
	if err != nil {
		a.error(writer, err)
		return
	}
	budget, err := queryUint(values, "bytes", 1<<20)
	if err != nil {
		a.error(writer, err)
		return
	}
	if limit < 1 || limit > 512 || budget < 256<<10 || budget > journal.MaxCheckBytes {
		a.error(writer, invalidInput(fmt.Errorf("export limits are 1 to 512 rows and 256 KiB to 16 MiB scanned")))
		return
	}
	select {
	case a.checkSlot <- struct{}{}:
		defer func() { <-a.checkSlot }()
	default:
		a.problem(writer, http.StatusConflict, "check_in_progress", "another journal read is running", nil)
		return
	}
	result, err := a.relay.Journal().Export(req.Context(), values.Get("cursor"), int(limit), int64(budget))
	if err != nil {
		var corrupt *journal.CheckError
		switch {
		case errors.Is(err, journal.ErrCursor):
			a.error(writer, invalidInput(err))
		case errors.As(err, &corrupt):
			a.problem(writer, http.StatusConflict, "read_failed", err.Error(), nil)
		default:
			a.error(writer, err)
		}
		return
	}
	a.json(writer, http.StatusOK, result)
}
