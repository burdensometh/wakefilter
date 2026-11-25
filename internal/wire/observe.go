package wire

import (
	"fmt"
	"net/http"
)

func (a *API) capacity(writer http.ResponseWriter, _ *http.Request) {
	result, err := a.samples.Capacity()
	if err != nil {
		a.error(writer, err)
		return
	}
	a.json(writer, http.StatusOK, result)
}

func (a *API) samplesIndex(writer http.ResponseWriter, _ *http.Request) {
	a.json(writer, http.StatusOK, a.samples.Index())
}

func (a *API) sample(writer http.ResponseWriter, req *http.Request) {
	id, err := pathID(req, "sample")
	if err != nil {
		a.error(writer, err)
		return
	}
	record, err := a.samples.Get(id)
	if err != nil {
		a.error(writer, err)
		return
	}
	a.json(writer, http.StatusOK, record)
}

func (a *API) capture(writer http.ResponseWriter, req *http.Request) {
	if req.ContentLength != 0 {
		a.error(writer, invalidInput(fmt.Errorf("sampling request has no body")))
		return
	}
	sample, err := a.samples.Capture()
	if err != nil {
		a.error(writer, err)
		return
	}
	a.json(writer, http.StatusCreated, sample)
}

func (a *API) window(writer http.ResponseWriter, req *http.Request) {
	values, err := query(req, "from", "to")
	if err != nil {
		a.error(writer, err)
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
	if from == 0 || to <= from {
		a.error(writer, invalidInput(fmt.Errorf("window requires 0 < from < to")))
		return
	}
	window, err := a.samples.Compare(from, to)
	if err != nil {
		a.error(writer, err)
		return
	}
	a.json(writer, http.StatusOK, window)
}
