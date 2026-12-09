package wire

import (
	"fmt"
	"net/http"
	"net/url"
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
	values, err := query(req, "from", "to", "interval", "interval_id", "from_seq", "to_seq")
	if err != nil {
		a.error(writer, err)
		return
	}
	if intervalID, err := optionalIntervalID(values); err != nil {
		a.error(writer, err)
		return
	} else if intervalID != 0 {
		from, err := queryUint(values, "from_seq", 0)
		if err != nil {
			a.error(writer, err)
			return
		}
		to, err := queryUint(values, "to_seq", 0)
		if err != nil {
			a.error(writer, err)
			return
		}
		window, err := a.intervals.Window(intervalID, from, to)
		if err != nil {
			a.error(writer, err)
			return
		}
		a.json(writer, http.StatusOK, window)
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

// optionalIntervalID reads the interval bridge parameter from either accepted
// name; zero means the legacy global sample window was requested.
func optionalIntervalID(values url.Values) (uint64, error) {
	for _, name := range []string{"interval", "interval_id"} {
		if values.Has(name) {
			id, err := queryUint(values, name, 0)
			if err != nil {
				return 0, err
			}
			if id == 0 {
				return 0, invalidInput(fmt.Errorf("%s must be a positive integer", name))
			}
			return id, nil
		}
	}
	return 0, nil
}
