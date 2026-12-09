package wire

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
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
	Type   string `json:"type"`
	Reason string `json:"reason"`
}

type streamWriter struct {
	encoder    *json.Encoder
	writer     io.Writer
	controller *http.ResponseController
	writeLimit time.Duration
	scratch    []byte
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
		writer:     writer,
		controller: control,
		writeLimit: a.limits.WriteTimeout(),
	}
	writer.Header().Set("Content-Type", "application/x-ndjson")
	writer.Header().Set("X-WakeFilter-Reader", strconv.FormatUint(stream.Info().Reader, 10))
	writer.Header().Set("X-Accel-Buffering", "no")
	if err := output.frame(openFrame{Type: "open", Connection: connectionID, StreamInfo: stream.Info()}); err != nil {
		return
	}
	for {
		frames, err := stream.NextBatch(req.Context())
		if err != nil {
			if errors.Is(err, routes.ErrRetired) && req.Context().Err() == nil {
				_ = output.frame(endFrame{Type: "end", Reason: "retired"})
			}
			return
		}
		err = output.eventFrames(frames)
		for i := range frames {
			stream.Result(frames[i].Event.Sequence, err == nil)
		}
		if err != nil {
			return
		}
	}
}

func (out *streamWriter) eventFrames(frames []routes.Frame) error {
	if err := out.controller.SetWriteDeadline(time.Now().Add(out.writeLimit)); err == nil {
		defer out.controller.SetWriteDeadline(time.Time{})
	} else if !errors.Is(err, http.ErrNotSupported) {
		return err
	}
	for i := range frames {
		if err := out.eventFrame(&frames[i]); err != nil {
			return err
		}
	}
	return out.controller.Flush()
}

// eventFrame writes one event frame, reusing the encoding computed at
// dispatch. The byte layout matches the reflection encoder exactly:
// {"type":"event","generation":N,"event":{...}}.
func (out *streamWriter) eventFrame(frame *routes.Frame) error {
	raw := frame.Event.StreamJSON()
	if raw == nil {
		return out.encoder.Encode(eventFrame{Type: "event", Frame: *frame})
	}
	buf := out.scratch[:0]
	buf = append(buf, `{"type":"event","generation":`...)
	buf = strconv.AppendUint(buf, frame.Generation, 10)
	buf = append(buf, `,"event":`...)
	buf = append(buf, raw...)
	buf = append(buf, '}', '\n')
	out.scratch = buf
	_, err := out.writer.Write(buf)
	return err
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
