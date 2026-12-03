package gateway

import "net/http"

type messagesWriter struct{ http.ResponseWriter }

func (w *messagesWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }
func errorEnvelope(w http.ResponseWriter, status int, code, message string) any {
	if d, ok := w.(*downstream); ok {
		w = d.ResponseWriter
	}
	if _, ok := w.(*messagesWriter); ok {
		return messagesError(status, code, message)
	}
	return map[string]any{"error": map[string]string{"type": code, "code": code, "message": message}}
}
func messagesError(status int, code, message string) any {
	kind := "api_error"
	switch status {
	case 400, 405, 408, 415:
		kind = "invalid_request_error"
	case 401:
		kind = "authentication_error"
	case 403:
		kind = "permission_error"
	case 404:
		kind = "not_found_error"
	case 413:
		kind = "request_too_large"
	case 429:
		kind = "rate_limit_error"
	case 503:
		kind = "overloaded_error"
	}
	return map[string]any{"type": "error", "error": map[string]string{"type": kind, "message": message, "code": code}}
}
