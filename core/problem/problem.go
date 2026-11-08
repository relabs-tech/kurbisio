// Package problem writes errors as RFC 9457 problem documents
// (application/problem+json), for applications that prefer them to
// Kurbisio's default plain-text errors.
//
// Install Writer.KurbisioError with core.WithErrorWriter to have Kurbisio
// write its own errors as problems, and use Writer.Write for an
// application's handlers so that both look the same:
//
//	problems := problem.Writer{TypePrefix: "urn:example:problem:", Realm: "example"}
//	router.Use(core.WithErrorWriter(problems.KurbisioError))
package problem

import (
	"bytes"
	"encoding/json"
	"mime"
	"net/http"
	"strings"

	"github.com/relabs-tech/kurbisio/core"
)

// ContentType is the media type of a problem document.
const ContentType = "application/problem+json"

// Code values used by Kurbisio. Applications may define more; clients should
// treat unknown codes by their status.
const (
	CodeRevisionConflict = "revision_conflict"
	CodeInternalError    = "internal_error"
)

// Problem is an RFC 9457 problem document. Type and Code are stable; Detail
// is written for the caller and never carries internal diagnostics.
type Problem struct {
	Type   string `json:"type"`
	Title  string `json:"title"`
	Status int    `json:"status"`
	Code   string `json:"code"`
	Detail string `json:"detail,omitempty"`
	// Current is the stored resource, for a revision conflict.
	Current json.RawMessage `json:"current,omitempty"`
}

var known = map[int][2]string{
	http.StatusBadRequest:            {"invalid_request", "Invalid request"},
	http.StatusUnauthorized:          {"unauthenticated", "Authentication required"},
	http.StatusForbidden:             {"forbidden", "Permission denied"},
	http.StatusNotFound:              {"not_found", "Resource not found"},
	http.StatusConflict:              {"conflict", "Conflict"},
	http.StatusRequestEntityTooLarge: {"request_too_large", "Request too large"},
	http.StatusTooManyRequests:       {"rate_limited", "Rate limit exceeded"},
	http.StatusServiceUnavailable:    {"service_unavailable", "Service unavailable"},
}

// Known reports whether status has a code of its own rather than one derived
// from its standard text.
func Known(status int) bool {
	_, ok := known[status]
	return ok
}

// For returns the problem for status. A client error without a code of its
// own keeps its status, with a code and title derived from its standard text
// (422 is unprocessable_entity). Any other status becomes 500 internal_error.
func For(status int, detail string) Problem {
	if entry, ok := known[status]; ok {
		return Problem{Status: status, Code: entry[0], Title: entry[1], Detail: detail}
	}
	if text := http.StatusText(status); status >= 400 && status < 500 && text != "" {
		code := strings.ToLower(strings.NewReplacer(" ", "_", "-", "_", "'", "").Replace(text))
		return Problem{Status: status, Code: code, Title: text, Detail: detail}
	}
	return Problem{Status: http.StatusInternalServerError, Code: CodeInternalError, Title: "Internal server error", Detail: detail}
}

// Writer writes problems. Its zero value is usable.
type Writer struct {
	// TypePrefix is prepended to a problem's code to form its type, for
	// example "urn:example:problem:". Empty leaves the type "about:blank".
	TypePrefix string
	// Realm is the realm of the WWW-Authenticate challenge sent with a 401.
	// Empty sends no challenge.
	Realm string
}

// Write writes p, replacing headers that describe another body.
// Content-Encoding is kept: it belongs to w, which may compress what is
// written to it.
func (pw Writer) Write(w http.ResponseWriter, p Problem) {
	h := w.Header()
	for _, key := range []string{"Content-Length", "ETag", "X-Content-Type-Options"} {
		h.Del(key)
	}
	h.Set("Content-Type", ContentType)
	if p.Status == http.StatusUnauthorized && pw.Realm != "" {
		h.Set("WWW-Authenticate", `Bearer realm="`+pw.Realm+`"`)
	}
	p.Type = "about:blank"
	if pw.TypePrefix != "" {
		p.Type = pw.TypePrefix + p.Code
	}
	var data bytes.Buffer
	encoder := json.NewEncoder(&data)
	encoder.SetEscapeHTML(false)
	_ = encoder.Encode(p)
	w.WriteHeader(p.Status)
	_, _ = w.Write(bytes.TrimRight(data.Bytes(), "\n"))
}

// Error writes message, which is written for the caller, as the problem for
// status, like http.Error. A server error's message is internal and is not
// exposed.
func (pw Writer) Error(w http.ResponseWriter, message string, status int) {
	if status >= http.StatusInternalServerError {
		message = ""
	}
	pw.Write(w, For(status, message))
}

// KurbisioError writes Kurbisio's errors as problems; install it with
// core.WithErrorWriter. A stale revision is a revision_conflict that carries
// the stored resource as Current.
func (pw Writer) KurbisioError(w http.ResponseWriter, _ *http.Request, e core.Error) {
	if e.Current == nil {
		pw.Error(w, e.Message, e.Status)
		return
	}
	p := For(e.Status, "Read current, reconcile your changes, and retry with its revision.")
	p.Code, p.Title, p.Current = CodeRevisionConflict, "Revision conflict", e.Current
	pw.Write(w, p)
}

// Current returns the stored resource of a revision_conflict problem with
// the given Content-Type, or nil for any other body.
func Current(contentType string, body []byte) []byte {
	if media, _, err := mime.ParseMediaType(contentType); err != nil || media != ContentType {
		return nil
	}
	var p Problem
	if json.Unmarshal(body, &p) != nil || p.Code != CodeRevisionConflict || len(bytes.TrimSpace(p.Current)) == 0 {
		return nil
	}
	return p.Current
}
