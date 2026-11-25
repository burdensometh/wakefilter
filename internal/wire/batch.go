package wire

import (
	"net/http"

	"wakefilter/internal/relay"
)

func (a *API) publishBatch(writer http.ResponseWriter, req *http.Request) {
	var input relay.BatchRequest
	if err := decode(writer, req, a.limits.BodyBytes, &input); err != nil {
		a.error(writer, err)
		return
	}
	result, err := a.relay.PublishBatch(input)
	if err != nil {
		a.error(writer, err)
		return
	}
	a.json(writer, http.StatusAccepted, result)
}

func (a *API) previewBatch(writer http.ResponseWriter, req *http.Request) {
	var input relay.BatchRequest
	if err := decode(writer, req, a.limits.BodyBytes, &input); err != nil {
		a.error(writer, err)
		return
	}
	result, err := a.relay.PreviewBatch(input)
	if err != nil {
		a.error(writer, err)
		return
	}
	a.json(writer, http.StatusOK, result)
}
