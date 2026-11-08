package backend_test

import (
	"net/http"
	"testing"

	"github.com/goccy/go-json"
	"github.com/google/uuid"

	"github.com/relabs-tech/kurbisio/core"
	"github.com/relabs-tech/kurbisio/core/access"
	"github.com/relabs-tech/kurbisio/core/client"
	"github.com/relabs-tech/kurbisio/core/problem"
)

type errorWriterFruit struct {
	FruitID  uuid.UUID `json:"fruit_id"`
	Name     string    `json:"name"`
	Revision int       `json:"revision,omitempty"`
}

func TestErrorWriter(t *testing.T) {
	s := CreateTestService(`{"collections": [{"resource": "fruit", "permits": [{"role": "user", "operations": ["read", "list"]}]}]}`, t.Name())
	defer s.Db.Close()
	admin := client.NewWithRouter(s.Router).WithAdminAuthorization()
	guest := client.NewWithRouter(s.Router).WithAuthorization(&access.Authorization{Roles: []string{"guest"}})
	anonymous := client.NewWithRouter(s.Router)
	var fruit errorWriterFruit
	if _, err := admin.RawPost("/fruits", &errorWriterFruit{Name: "apple"}, &fruit); err != nil {
		t.Fatal(err)
	}
	stale, _ := json.Marshal(errorWriterFruit{FruitID: fruit.FruitID, Name: "pear", Revision: fruit.Revision + 1})

	// Without an ErrorWriter, Kurbisio answers as it always has.
	if status, _ := guest.RawGet("/fruits", nil); status != http.StatusUnauthorized {
		t.Fatalf("guest without writer: %d", status)
	}
	var current errorWriterFruit
	if status, _ := admin.RawPut("/fruits/"+fruit.FruitID.String(), stale, &current); status != http.StatusConflict || current.FruitID != fruit.FruitID {
		t.Fatalf("stale revision without writer: %d %+v", status, current)
	}

	var written []core.Error
	s.Router.Use(core.WithErrorWriter(func(w http.ResponseWriter, r *http.Request, e core.Error) {
		written = append(written, e)
		w.WriteHeader(e.Status)
	}))
	expect := func(name string, status int, check func(core.Error) bool) {
		t.Helper()
		if len(written) == 0 {
			t.Fatalf("%s: no error written", name)
		}
		e := written[len(written)-1]
		written = nil
		if e.Status != status || (check != nil && !check(e)) {
			t.Fatalf("%s: %+v", name, e)
		}
	}

	// An authenticated caller without permission is forbidden; an anonymous one is unauthenticated.
	if status, _ := guest.RawGet("/fruits", nil); status != http.StatusForbidden {
		t.Fatalf("guest: %d", status)
	}
	expect("guest", http.StatusForbidden, func(e core.Error) bool { return e.Message == "not authorized" })
	if status, _ := anonymous.RawGet("/fruits", nil); status != http.StatusUnauthorized {
		t.Fatalf("anonymous: %d", status)
	}
	expect("anonymous", http.StatusUnauthorized, nil)

	// A stale revision carries the stored resource; other errors carry none.
	admin.RawPut("/fruits/"+fruit.FruitID.String(), stale, nil)
	expect("stale revision", http.StatusConflict, func(e core.Error) bool {
		var stored errorWriterFruit
		return json.Unmarshal(e.Current, &stored) == nil && stored.FruitID == fruit.FruitID && stored.Name == "apple"
	})
	admin.RawGet("/fruits/"+uuid.NewString(), nil)
	expect("missing fruit", http.StatusNotFound, func(e core.Error) bool { return e.Current == nil })
}

// TestProblemWriter checks that with problem documents, the client still
// returns the conflicting object of a stale revision as its result.
func TestProblemWriter(t *testing.T) {
	s := CreateTestService(`{"collections": [{"resource": "fruit"}]}`, t.Name())
	defer s.Db.Close()
	s.Router.Use(core.WithErrorWriter(problem.Writer{TypePrefix: "urn:test:problem:"}.KurbisioError))
	admin := client.NewWithRouter(s.Router).WithAdminAuthorization()
	var fruit errorWriterFruit
	if _, err := admin.RawPost("/fruits", &errorWriterFruit{Name: "apple"}, &fruit); err != nil {
		t.Fatal(err)
	}
	var current errorWriterFruit
	status, err := admin.Collection("fruit").Item(fruit.FruitID).Upsert(errorWriterFruit{FruitID: fruit.FruitID, Name: "pear", Revision: fruit.Revision + 1}, &current)
	if status != http.StatusConflict || err == nil || current.FruitID != fruit.FruitID || current.Name != "apple" {
		t.Fatalf("stale revision: %d %v %+v", status, err, current)
	}
}
