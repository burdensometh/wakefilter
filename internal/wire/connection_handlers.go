package wire

import (
	"fmt"
	"net/http"
)

func (a *API) connectionList(writer http.ResponseWriter, req *http.Request) {
	values, err := query(req, "role", "active", "after", "limit")
	if err != nil {
		a.error(writer, err)
		return
	}
	after, err := queryUint(values, "after", 0)
	if err != nil {
		a.error(writer, err)
		return
	}
	limit, err := queryUint(values, "limit", 100)
	if err != nil {
		a.error(writer, err)
		return
	}
	if limit < 1 || limit > 256 {
		a.error(writer, invalidInput(fmt.Errorf("limit must be between 1 and 256")))
		return
	}
	role := Role(values.Get("role"))
	switch role {
	case "", DataRole, ControlRole:
	default:
		a.error(writer, invalidInput(fmt.Errorf("role must be data or control")))
		return
	}
	activeOnly := false
	switch values.Get("active") {
	case "", "false":
	case "true":
		activeOnly = true
	default:
		a.error(writer, invalidInput(fmt.Errorf("active must be true or false")))
		return
	}
	a.json(writer, http.StatusOK, a.connections.list(connectionQuery{
		after:      after,
		role:       role,
		limit:      int(limit),
		activeOnly: activeOnly,
	}))
}

func (a *API) connectionView(writer http.ResponseWriter, req *http.Request) {
	id, err := pathID(req, "connection")
	if err != nil {
		a.error(writer, err)
		return
	}
	result, err := a.connections.get(id)
	if err != nil {
		a.error(writer, err)
		return
	}
	a.json(writer, http.StatusOK, result)
}
