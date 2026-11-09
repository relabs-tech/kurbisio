package access

import "strings"

// legacyAuthTokenPrefix is the Authorization prefix access tokens used before
// they were accepted as bearer tokens. It remains accepted.
const legacyAuthTokenPrefix = "AuthToken: "

// AccessToken returns the opaque access token of the AuthToken extension
// carried by an Authorization header value, and whether there is one. Access
// tokens are sent as "Bearer <token>" or as the legacy "AuthToken: <token>".
//
// A bearer value is an access token when it contains exactly one dot: an access
// token is "<id>.<secret>", whereas a JWT always has two dots or more. The JWT
// middlewares leave access tokens to the AuthToken extension.
func AccessToken(authorization string) (string, bool) {
	if token, ok := strings.CutPrefix(authorization, legacyAuthTokenPrefix); ok {
		return token, true
	}
	if len(authorization) < len("Bearer ") || !strings.EqualFold(authorization[:len("Bearer ")], "Bearer ") {
		return "", false
	}
	token := authorization[len("Bearer "):]
	if strings.Count(token, ".") != 1 {
		return "", false
	}
	return token, true
}
