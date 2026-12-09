package wire

import (
	"errors"
	"io"
	"mime"
	"net/http"
	"strconv"

	"wakefilter/internal/relay"
	"wakefilter/internal/routes"
)

type health struct {
	Ready bool `json:"ready"`
}

func (a *API) dataHealth(writer http.ResponseWriter, _ *http.Request) {
	status := a.relay.Status()
	ready := status.Running && status.Journal.Usable && status.Journal.Bytes < status.Journal.MaxBytes
	code := http.StatusOK
	if !ready {
		code = http.StatusServiceUnavailable
	}
	a.json(writer, code, health{Ready: ready})
}

func (a *API) publish(writer http.ResponseWriter, req *http.Request) {
	var input routes.Input
	if err := decode(writer, req, a.limits.BodyBytes, &input); err != nil {
		a.error(writer, err)
		return
	}
	result, err := a.relay.Publish(input)
	if err != nil {
		a.error(writer, err)
		return
	}
	a.json(writer, http.StatusAccepted, result)
}

func (a *API) create(writer http.ResponseWriter, req *http.Request) {
	var input relay.Create
	if err := decode(writer, req, 8192, &input); err != nil {
		a.error(writer, err)
		return
	}
	sub, err := a.relay.Create(input)
	if err != nil {
		a.error(writer, err)
		return
	}
	writer.Header().Set("Location", "/v1/subscriptions/"+strconv.FormatUint(sub.ID, 10))
	a.json(writer, http.StatusCreated, sub)
}

func (a *API) subscription(writer http.ResponseWriter, req *http.Request) {
	id, err := pathID(req, "id")
	if err != nil {
		a.error(writer, err)
		return
	}
	sub, err := a.relay.View(id)
	if err != nil {
		a.error(writer, err)
		return
	}
	a.json(writer, http.StatusOK, sub)
}

func (a *API) state(writer http.ResponseWriter, req *http.Request) {
	id, err := pathID(req, "id")
	if err != nil {
		a.error(writer, err)
		return
	}
	var input relay.SetState
	if err := decode(writer, req, 1024, &input); err != nil {
		a.error(writer, err)
		return
	}
	sub, err := a.relay.SetState(id, input)
	if err != nil {
		a.error(writer, err)
		return
	}
	a.json(writer, http.StatusOK, sub)
}

func (a *API) selector(writer http.ResponseWriter, req *http.Request) {
	id, err := pathID(req, "id")
	if err != nil {
		a.error(writer, err)
		return
	}
	var input relay.Replace
	if err := decode(writer, req, 8192, &input); err != nil {
		a.error(writer, err)
		return
	}
	sub, err := a.relay.Replace(id, input)
	if err != nil {
		a.error(writer, err)
		return
	}
	a.json(writer, http.StatusOK, sub)
}

func (a *API) remove(writer http.ResponseWriter, req *http.Request) {
	id, err := pathID(req, "id")
	if err != nil {
		a.error(writer, err)
		return
	}
	var input relay.Retire
	if req.Body != nil {
		body := http.MaxBytesReader(writer, req.Body, 1024)
		defer body.Close()
		raw, readErr := io.ReadAll(body)
		if readErr != nil {
			a.error(writer, invalidInput(readErr))
			return
		}
		if len(raw) > 0 {
			media, _, mediaErr := mime.ParseMediaType(req.Header.Get("Content-Type"))
			if mediaErr != nil || media != "application/json" {
				a.error(writer, &inputError{
					status: http.StatusUnsupportedMediaType,
					code:   "content_type",
					cause:  errors.New("Content-Type must be application/json"),
				})
				return
			}
			if err := decodeRaw(raw, &input); err != nil {
				a.error(writer, invalidInput(err))
				return
			}
		}
	}
	sub, err := a.relay.Delete(id, input)
	if err != nil {
		a.error(writer, err)
		return
	}
	a.json(writer, http.StatusOK, sub)
}
