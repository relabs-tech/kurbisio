package problem_test

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/relabs-tech/kurbisio/core"
	"github.com/relabs-tech/kurbisio/core/problem"
)

func TestFor(t *testing.T) {
	for _, tc := range []struct {
		status     int
		wantStatus int
		code       string
	}{
		{http.StatusNotFound, http.StatusNotFound, "not_found"},
		{http.StatusUnprocessableEntity, http.StatusUnprocessableEntity, "unprocessable_entity"},
		{http.StatusTeapot, http.StatusTeapot, "im_a_teapot"},
		{http.StatusServiceUnavailable, http.StatusServiceUnavailable, "service_unavailable"},
		{http.StatusBadGateway, http.StatusInternalServerError, "internal_error"},
		{299, http.StatusInternalServerError, "internal_error"},
	} {
		if p := problem.For(tc.status, ""); p.Status != tc.wantStatus || p.Code != tc.code {
			t.Errorf("For(%d): %+v", tc.status, p)
		}
	}
}

func TestWrite(t *testing.T) {
	// A problem replaces headers that described another body, but not the writer's own encoding.
	w := httptest.NewRecorder()
	for key, value := range map[string]string{"Content-Length": "12", "Content-Encoding": "gzip", "ETag": `"1"`, "X-Content-Type-Options": "nosniff"} {
		w.Header().Set(key, value)
	}
	problem.Writer{TypePrefix: "urn:example:problem:", Realm: "example"}.Write(w, problem.For(http.StatusUnauthorized, "<sign in>"))
	if w.Code != http.StatusUnauthorized || w.Header().Get("Content-Type") != problem.ContentType || w.Header().Get("Content-Encoding") != "gzip" {
		t.Fatalf("%d %v", w.Code, w.Header())
	}
	if w.Header().Get("WWW-Authenticate") != `Bearer realm="example"` || w.Header().Get("ETag") != "" || w.Header().Get("Content-Length") != "" {
		t.Fatalf("headers: %v", w.Header())
	}
	if body := w.Body.String(); body != `{"type":"urn:example:problem:unauthenticated","title":"Authentication required","status":401,"code":"unauthenticated","detail":"<sign in>"}` {
		t.Fatalf("body: %s", body)
	}

	// The zero Writer sends no challenge and an about:blank type.
	w = httptest.NewRecorder()
	problem.Writer{}.Write(w, problem.For(http.StatusUnauthorized, ""))
	var got problem.Problem
	if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil || got.Type != "about:blank" || w.Header().Get("WWW-Authenticate") != "" {
		t.Fatalf("zero writer: %v %+v %v", err, got, w.Header())
	}
}

func TestKurbisioError(t *testing.T) {
	pw := problem.Writer{TypePrefix: "urn:example:problem:"}
	read := func(e core.Error) (problem.Problem, *httptest.ResponseRecorder) {
		t.Helper()
		w := httptest.NewRecorder()
		pw.KurbisioError(w, httptest.NewRequest(http.MethodGet, "/", nil), e)
		var p problem.Problem
		if err := json.Unmarshal(w.Body.Bytes(), &p); err != nil {
			t.Fatal(err)
		}
		return p, w
	}

	// A client error keeps its message; a server error's message is not exposed.
	if p, _ := read(core.Error{Status: http.StatusNotFound, Message: "no such fruit"}); p.Detail != "no such fruit" || p.Code != "not_found" {
		t.Fatalf("client error: %+v", p)
	}
	if p, _ := read(core.Error{Status: http.StatusInternalServerError, Message: "Error 4734"}); p.Detail != "" || p.Code != problem.CodeInternalError {
		t.Fatalf("server error: %+v", p)
	}

	// A revision conflict carries the stored resource, which Current reads back.
	p, w := read(core.Error{Status: http.StatusConflict, Message: "revision conflict", Current: []byte(`{"revision":2}`)})
	if p.Code != problem.CodeRevisionConflict || p.Type != "urn:example:problem:revision_conflict" || string(p.Current) != `{"revision":2}` {
		t.Fatalf("revision conflict: %+v", p)
	}
	if current := problem.Current(w.Header().Get("Content-Type"), w.Body.Bytes()); string(current) != `{"revision":2}` {
		t.Fatalf("Current: %s", current)
	}
	if current := problem.Current("application/json", w.Body.Bytes()); current != nil {
		t.Fatalf("Current of another media type: %s", current)
	}
	_, other := read(core.Error{Status: http.StatusConflict, Message: "constraint violation"})
	if current := problem.Current(other.Header().Get("Content-Type"), other.Body.Bytes()); current != nil {
		t.Fatalf("Current of a plain conflict: %s", current)
	}
}
