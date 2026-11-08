package core

import (
	"context"
	"net/http"
)

// Error describes an error response.
type Error struct {
	// Status is the HTTP status.
	Status int
	// Message is the plain-text message Kurbisio writes without an ErrorWriter.
	Message string
	// Current is the stored resource, as JSON, when Status is 409 because the
	// request carried a stale revision. It is nil for any other error.
	Current []byte
}

// ErrorWriter writes error responses. Install one with WithErrorWriter to
// replace Kurbisio's plain-text errors; package problem provides one that
// writes RFC 9457 problem documents.
type ErrorWriter func(w http.ResponseWriter, r *http.Request, e Error)

type errorWriterKey struct{}

// WithErrorWriter returns a middleware that makes ew write the errors of every
// request it handles. Install it before any middleware whose errors it should
// write. With an ErrorWriter, a caller who is authenticated but lacks
// permission gets 403 rather than 401; see access.WriteNotAuthorized.
func WithErrorWriter(ew ErrorWriter) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), errorWriterKey{}, ew)))
		})
	}
}

// ErrorWriterFromContext returns the ErrorWriter installed for the request, if any.
func ErrorWriterFromContext(ctx context.Context) (ErrorWriter, bool) {
	ew, ok := ctx.Value(errorWriterKey{}).(ErrorWriter)
	return ew, ok && ew != nil
}

// WriteError writes an error with the request's ErrorWriter, or as plain text
// like http.Error without one.
func WriteError(w http.ResponseWriter, r *http.Request, message string, status int) {
	writeError(w, r, Error{Status: status, Message: message})
}

// WriteRevisionConflict writes a 409 for a stale revision, with current, the
// stored resource as JSON. Without an ErrorWriter the body is current itself.
func WriteRevisionConflict(w http.ResponseWriter, r *http.Request, current []byte) {
	writeError(w, r, Error{Status: http.StatusConflict, Message: "revision conflict", Current: current})
}

func writeError(w http.ResponseWriter, r *http.Request, e Error) {
	if ew, ok := ErrorWriterFromContext(r.Context()); ok {
		ew(w, r, e)
		return
	}
	if e.Current != nil {
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.WriteHeader(e.Status)
		w.Write(e.Current)
		return
	}
	http.Error(w, e.Message, e.Status)
}
