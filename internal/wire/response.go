package wire

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"net/url"
	"strconv"

	"wakefilter/internal/journal"
	"wakefilter/internal/observe"
	"wakefilter/internal/policy"
	"wakefilter/internal/relay"
	"wakefilter/internal/routes"
)

type Problem struct {
	Code    string `json:"code"`
	Message string `json:"message"`
	Details any    `json:"details,omitempty"`
}

type inputError struct {
	code   string
	status int
	cause  error
}

func (e *inputError) Error() string { return e.cause.Error() }

func (a *API) json(writer http.ResponseWriter, status int, item any) {
	data, err := json.Marshal(item)
	if err != nil {
		a.logger.Printf("encode response: %v", err)
		http.Error(writer, "cannot encode response", http.StatusInternalServerError)
		return
	}
	writer.Header().Set("Content-Type", "application/json; charset=utf-8")
	writer.WriteHeader(status)
	if _, err := writer.Write(append(data, '\n')); err != nil {
		a.logger.Printf("write response: %v", err)
	}
}

func (a *API) problem(writer http.ResponseWriter, status int, code, message string, details any) {
	a.json(writer, status, Problem{Code: code, Message: message, Details: details})
}

func (a *API) error(writer http.ResponseWriter, err error) {
	var request *inputError
	var admission *relay.AdmissionError
	var validation *policy.Invalid
	switch {
	case errors.As(err, &request):
		a.problem(writer, request.status, request.code, err.Error(), nil)
	case errors.As(err, &admission):
		a.problem(writer, http.StatusTooManyRequests, admission.Reason, err.Error(), admission)
	case errors.As(err, &validation), errors.Is(err, relay.ErrInput), errors.Is(err, routes.ErrName),
		errors.Is(err, observe.ErrIntervalSpec):
		a.problem(writer, http.StatusBadRequest, "invalid", err.Error(), nil)
	case errors.Is(err, routes.ErrUnknown), errors.Is(err, journal.ErrMissing), errors.Is(err, observe.ErrUnknown),
		errors.Is(err, observe.ErrIntervalUnknown), errors.Is(err, observe.ErrIntervalPoint),
		errors.Is(err, errMissingConnection):
		a.problem(writer, http.StatusNotFound, "not_found", err.Error(), nil)
	case errors.Is(err, journal.ErrGone), errors.Is(err, observe.ErrExpired), errors.Is(err, policy.ErrExpired),
		errors.Is(err, observe.ErrIntervalExpired), errors.Is(err, errExpiredConnection):
		a.problem(writer, http.StatusGone, "expired", err.Error(), nil)
	case errors.Is(err, observe.ErrIncomparable), errors.Is(err, observe.ErrSeriesSize):
		a.problem(writer, http.StatusUnprocessableEntity, "incomparable", err.Error(), nil)
	case errors.Is(err, observe.ErrIntervalQuota):
		writer.Header().Set("Retry-After", "1")
		a.problem(writer, http.StatusTooManyRequests, "interval_quota", err.Error(), nil)
	case errors.Is(err, observe.ErrIntervalFull):
		a.problem(writer, http.StatusConflict, "interval_sample_capacity", err.Error(), nil)
	case errors.Is(err, observe.ErrIntervalClosed):
		a.problem(writer, http.StatusConflict, "interval_closed", err.Error(), nil)
	case errors.Is(err, routes.ErrGeneration), errors.Is(err, routes.ErrOccupied), errors.Is(err, policy.ErrConflict):
		a.problem(writer, http.StatusConflict, "conflict", err.Error(), nil)
	case errors.Is(err, relay.ErrClosing), errors.Is(err, relay.ErrStreams), errors.Is(err, routes.ErrLimit):
		a.problem(writer, http.StatusServiceUnavailable, "unavailable", err.Error(), nil)
	case errors.Is(err, journal.ErrFull):
		a.problem(writer, http.StatusInsufficientStorage, "journal_full", err.Error(), nil)
	default:
		a.logger.Printf("request error: %v", err)
		a.problem(writer, http.StatusInternalServerError, "internal", "request could not be completed", nil)
	}
}

func invalidInput(err error) error {
	return &inputError{code: "invalid", status: http.StatusBadRequest, cause: err}
}

func decode(writer http.ResponseWriter, req *http.Request, maxBytes int, target any) error {
	media, _, err := mime.ParseMediaType(req.Header.Get("Content-Type"))
	if err != nil || media != "application/json" {
		return &inputError{
			status: http.StatusUnsupportedMediaType,
			code:   "content_type",
			cause:  errors.New("Content-Type must be application/json"),
		}
	}
	body := http.MaxBytesReader(writer, req.Body, int64(maxBytes))
	defer body.Close()
	data, err := io.ReadAll(body)
	if err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			return &inputError{
				status: http.StatusRequestEntityTooLarge,
				code:   "too_large",
				cause:  fmt.Errorf("JSON body exceeds %d bytes", maxBytes),
			}
		}
		return invalidInput(err)
	}
	if err := policy.DecodeObject(data, target); err != nil {
		return invalidInput(err)
	}
	return nil
}

func pathID(req *http.Request, name string) (uint64, error) {
	value, err := strconv.ParseUint(req.PathValue(name), 10, 64)
	if err != nil || value == 0 {
		return 0, invalidInput(fmt.Errorf("%s must be a positive integer", name))
	}
	return value, nil
}

func query(req *http.Request, allowed ...string) (url.Values, error) {
	values, err := url.ParseQuery(req.URL.RawQuery)
	if err != nil {
		return nil, invalidInput(err)
	}
	for key, items := range values {
		if len(items) != 1 {
			return nil, invalidInput(fmt.Errorf("query parameter %s may occur only once", key))
		}
		known := false
		for _, name := range allowed {
			if name == key {
				known = true
				break
			}
		}
		if !known {
			return nil, invalidInput(fmt.Errorf("unknown query parameter %s", key))
		}
	}
	return values, nil
}

func queryUint(values url.Values, name string, absent uint64) (uint64, error) {
	if !values.Has(name) {
		return absent, nil
	}
	value, err := strconv.ParseUint(values.Get(name), 10, 64)
	if err != nil {
		return 0, invalidInput(fmt.Errorf("%s must be an unsigned integer", name))
	}
	return value, nil
}
