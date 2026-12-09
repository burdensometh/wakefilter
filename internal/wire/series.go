package wire

import (
	"net/http"
	"time"

	"wakefilter/internal/observe"
)

func (a *API) measureActivity() observe.Activity {
	core := a.relay.Activity()
	return observe.Activity{
		At:             time.Now(),
		Policy:         core.Revision,
		LastSequence:   core.LastSequence,
		Accepted:       core.Counters.Accepted,
		Queued:         core.Counters.QueuedCopies,
		Flushed:        core.Counters.Flushed,
		WriteFailed:    core.Counters.WriteFailed,
		StreamsOpened:  core.Counters.StreamsOpened,
		StreamsClosed:  core.Counters.StreamsClosed,
		DataReadBytes:  a.connections.dataRead.Load(),
		DataWriteBytes: a.connections.dataWritten.Load(),
	}
}

func (a *API) series(writer http.ResponseWriter, req *http.Request) {
	values, err := query(req, "from", "to", "step", "interval", "interval_id")
	if err != nil {
		a.error(writer, err)
		return
	}
	if intervalID, err := optionalIntervalID(values); err != nil {
		a.error(writer, err)
		return
	} else if intervalID != 0 {
		step, err := queryUint(values, "step", 1)
		if err != nil {
			a.error(writer, err)
			return
		}
		result, err := a.intervals.Series(intervalID, step)
		if err != nil {
			a.error(writer, err)
			return
		}
		a.json(writer, http.StatusOK, result)
		return
	}
	from, err := queryUint(values, "from", 0)
	if err != nil {
		a.error(writer, err)
		return
	}
	to, err := queryUint(values, "to", 0)
	if err != nil {
		a.error(writer, err)
		return
	}
	step, err := queryUint(values, "step", 1)
	if err != nil {
		a.error(writer, err)
		return
	}
	result, err := a.samples.Series(from, to, step)
	if err != nil {
		a.error(writer, err)
		return
	}
	a.json(writer, http.StatusOK, result)
}
