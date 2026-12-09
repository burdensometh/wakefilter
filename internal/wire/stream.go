package wire

import (
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"os"
	"strconv"
	"time"

	"wakefilter/internal/relay"
	"wakefilter/internal/routes"
)

type openFrame struct {
	Type       string `json:"type"`
	Connection uint64 `json:"connection,omitempty"`
	relay.StreamInfo
}

type eventFrame struct {
	Type string `json:"type"`
	routes.Frame
}

type endFrame struct {
	Type     string `json:"type"`
	Reason   string `json:"reason"`
	Reader   uint64 `json:"reader"`
	Settled  bool   `json:"settled"`
	Inflight uint64 `json:"inflight,omitempty"`
}

type streamWriter struct {
	encoder    *json.Encoder
	controller *http.ResponseController
	writeLimit time.Duration
	reader     uint64
	attempted  bool
}

// frame writes one NDJSON record. It records whether any bytes were handed to
// the encoder so the caller can classify a failure as refused (nothing
// attempted) or unconfirmed (bytes may have reached the client).
func (out *streamWriter) frame(item any) error {
	out.attempted = false
	err := out.controller.SetWriteDeadline(time.Now().Add(out.writeLimit))
	if err == nil {
		defer out.controller.SetWriteDeadline(time.Time{})
	} else if !errors.Is(err, http.ErrNotSupported) {
		return err
	}
	out.attempted = true
	if err := out.encoder.Encode(item); err != nil {
		return err
	}
	return out.controller.Flush()
}

func (out *streamWriter) outcome(err error) routes.Outcome {
	if err == nil {
		return routes.WriteFlushed
	}
	if out.attempted {
		return routes.WriteUnconfirmed
	}
	return routes.WriteRefused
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
	stream, err := a.relay.Attach(id)
	if err != nil {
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
		reader:     stream.Info().Reader,
	}
	writer.Header().Set("Content-Type", "application/x-ndjson")
	writer.Header().Set("X-WakeFilter-Reader", strconv.FormatUint(stream.Info().Reader, 10))
	writer.Header().Set("X-Accel-Buffering", "no")
	if err := output.frame(openFrame{Type: "open", Connection: connectionID, StreamInfo: stream.Info()}); err != nil {
		return
	}
	for {
		frame, err := stream.Next(req.Context())
		if err != nil {
			if errors.Is(err, routes.ErrRetired) && req.Context().Err() == nil {
				// Normal end: retirement was requested while this reader had
				// no pending write. Report whether every copy had settled by
				// then so the operator can reconcile without guessing.
				settled, inflight := stream.Settlement()
				_ = output.end("retired", settled, inflight)
			}
			return
		}
		err = output.frame(eventFrame{Type: "event", Frame: frame})
		stream.Result(frame.Event.Sequence, output.outcome(err))
		if err != nil {
			if isWriteTimeout(err) {
				// The slow reader missed the per-frame write deadline. That
				// only ends this reader; the subscription stays live and a
				// neighbour subscription's stream is untouched. The attempted
				// frame is booked as unconfirmed above so it is not lost.
				settled, inflight := stream.Settlement()
				_ = output.end("write_timeout", settled, inflight)
			}
			return
		}
	}
}

// isWriteTimeout reports whether the failure is the per-frame write deadline
// rather than a client disconnect. Only deadlines carry the timeout reason;
// a broken pipe or closed socket means no client could receive the end frame
// anyway.
func isWriteTimeout(err error) bool {
	if errors.Is(err, os.ErrDeadlineExceeded) {
		return true
	}
	var timeout net.Error
	return errors.As(err, &timeout) && timeout.Timeout()
}

func (out *streamWriter) end(reason string, settled bool, inflight uint64) error {
	// Give the closing frame a fresh deadline: the previous frame may have
	// consumed the old one.
	return out.frame(endFrame{Type: "end", Reason: reason, Reader: out.reader, Settled: settled, Inflight: inflight})
}
