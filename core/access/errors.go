package access

import (
	"net/http"

	"github.com/relabs-tech/kurbisio/core"
)

// WriteNotAuthorized rejects a request that lacks permission. With an
// ErrorWriter installed (see core.WithErrorWriter), an authenticated caller
// gets 403 and an anonymous one 401. Without one, every caller gets 401, as
// Kurbisio always answered.
func WriteNotAuthorized(w http.ResponseWriter, r *http.Request) {
	status := http.StatusUnauthorized
	if _, ok := core.ErrorWriterFromContext(r.Context()); ok &&
		(AuthorizationFromContext(r.Context()) != nil || IdentityFromContext(r.Context()) != "") {
		status = http.StatusForbidden
	}
	core.WriteError(w, r, "not authorized", status)
}
