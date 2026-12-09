package wire

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"time"

	"wakefilter/internal/relay"
	"wakefilter/internal/routes"
)

const defaultHandoffTimeout = 5 * time.Second

var (
	errHandoffFlag    = errors.New("handoff must be true or false")
	errHandoffTimeout = errors.New("timeout_ms must be between 250 and 15000")
)

type openFrame struct {
	Type       string             `json:"type"`
	Connection uint64             `json:"connection,omitempty"`
	Handoff    *relay.HandoffInfo `json:"handoff,omitempty"`
	relay.StreamInfo
}

type eventFrame struct {
	Type string `json:"type"`
	routes.Frame
}

type endFrame struct {
	Type    string             `json:"type"`
	Reason  string             `json:"reason"`
	Handoff *relay.HandoffInfo `json:"handoff,omitempty"`
}

type streamWriter struct {
	encoder    *json.Encoder
	controller *http.ResponseController
	writeLimit time.Duration
}

func (a *API) stream(writer http.ResponseWriter, req *http.Request) {
	if req.Method != http.MethodGet {
		writer.Header().Set("Allow", "GET")
		a.problem(writer, http.StatusMethodNotAllowed, "method", "stream requires GET", nil)
		return
	}
	id, err := pathID(req, "id")
	if err != nil {
		a.error(writer, err)
		return
	}
	handoff, timeout, err := streamHandoff(req)
	if err != nil {
		a.error(writer, err)
		return
	}
	// A handoff attachment may block until the incumbent leaves or the timeout
	// fires; nothing is written before it returns, so failures stay clean.
	var stream *relay.Stream
	if handoff {
		stream, err = a.relay.AttachHandoff(req.Context(), id, timeout)
	} else {
		stream, err = a.relay.Attach(id)
	}
	if err != nil {
		if errors.Is(err, context.Canceled) {
			return
		}
		a.error(writer, err)
		return
	}
	defer stream.Close()
	var connectionID uint64
	if conn, ok := req.Context().Value(connKey{}).(*connection); ok {
		connectionID = conn.id
		conn.book.stream(conn, id, stream.Info().Reader, true)
		defer conn.book.stream(conn, id, stream.Info().Reader, false)
	}
	control := http.NewResponseController(writer)
	if err := control.SetWriteDeadline(time.Time{}); err != nil && !errors.Is(err, http.ErrNotSupported) {
		a.error(writer, err)
		return
	}
	encoder := json.NewEncoder(writer)
	encoder.SetEscapeHTML(false)
	output := streamWriter{
		encoder:    encoder,
		controller: control,
		writeLimit: a.limits.WriteTimeout(),
	}
	writer.Header().Set("Content-Type", "application/x-ndjson")
	writer.Header().Set("X-WakeFilter-Reader", strconv.FormatUint(stream.Info().Reader, 10))
	writer.Header().Set("X-Accel-Buffering", "no")
	if err := output.frame(openFrame{
		Type:       "open",
		Connection: connectionID,
		Handoff:    stream.Handoff(),
		StreamInfo: stream.Info(),
	}); err != nil {
		return
	}
	for {
		frame, err := stream.Next(req.Context())
		if err != nil {
			switch {
			case errors.Is(err, routes.ErrHandoff):
				if info, ok := stream.CommitHandoff(); ok {
					_ = output.frame(endFrame{Type: "end", Reason: "handoff", Handoff: &info})
				}
				return
			case errors.Is(err, routes.ErrRetired) && req.Context().Err() == nil:
				_ = output.frame(endFrame{Type: "end", Reason: "retired"})
			}
			return
		}
		err = output.frame(eventFrame{Type: "event", Frame: frame})
		stream.Result(frame.Event.Sequence, err == nil)
		if err != nil {
			return
		}
	}
}

func streamHandoff(req *http.Request) (bool, time.Duration, error) {
	values, err := query(req, "handoff", "timeout_ms")
	if err != nil {
		return false, 0, err
	}
	handoff := false
	if values.Has("handoff") {
		switch values.Get("handoff") {
		case "true":
			handoff = true
		case "false", "":
		default:
			return false, 0, invalidInput(errHandoffFlag)
		}
	}
	timeout := defaultHandoffTimeout
	if values.Has("timeout_ms") {
		ms, err := queryUint(values, "timeout_ms", 0)
		if err != nil {
			return false, 0, err
		}
		if ms < 250 || ms > 15000 {
			return false, 0, invalidInput(errHandoffTimeout)
		}
		timeout = time.Duration(ms) * time.Millisecond
	}
	return handoff, timeout, nil
}

func (out *streamWriter) frame(item any) error {
	err := out.controller.SetWriteDeadline(time.Now().Add(out.writeLimit))
	if err == nil {
		defer out.controller.SetWriteDeadline(time.Time{})
	} else if !errors.Is(err, http.ErrNotSupported) {
		return err
	}
	if err := out.encoder.Encode(item); err != nil {
		return err
	}
	return out.controller.Flush()
}
