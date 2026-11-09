package extensions_test

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/relabs-tech/kurbisio/core/access"
	"github.com/relabs-tech/kurbisio/core/extensions"
)

// TestAuthTokenInvalid verifies that the extension panics when the account collection is not present
func TestAuthTokenNoAccountCollection(t *testing.T) {
	defer func() {
		if r := recover(); r == nil {
			t.Errorf("Should have panicked because there is no account collection")
		}
	}()

	testService := createTestService(`{}`, t.Name(), extensions.AuthToken{})
	defer testService.close()
}

// TestAuthTokenInvalid verifies that the extension panics when the account collection is not present
func TestAuthTokenNoShortCut(t *testing.T) {
	defer func() {
		if r := recover(); r == nil {
			t.Errorf("Should have panicked because there is no account shortcut")
		}
	}()

	testService := createTestService(`{"collections": [{"resource": "account"}]}`,
		t.Name(), extensions.AuthToken{})
	defer testService.close()
}

func TestAuthToken(t *testing.T) {
	testService := createTestService(`
	{
		"collections": [
			{"resource": "account"},
			{"resource": "user",
			 "permits": [
				{
					"role": "user",
					"operations": [
						"read",
						"update"
					],
					"selectors": [
						"user"
					]
				}
			]
			},
			{"resource": "user/data",
						 "permits": [
				{
					"role": "user",
					"operations": [
						"read",
						"update",
						"create"
					],
					"selectors": [
						"user"
					]
				}
			]
		}
		],
		"shortcuts": [
			{"shortcut": "account", "target": "account", "roles": ["everybody"]},
			{"shortcut": "user", "target": "user", "roles": ["user"]}
		]
	}
	`, t.Name(), extensions.AuthToken{})
	defer testService.close()

	adminCl := testService.client.WithAdminAuthorization()
	tokens := []any{}
	_, err := adminCl.Collection("account/token_metadata").List(&tokens)
	if err != nil {
		t.Fatalf("Should have been able to list tokens: %v", err)
	}

	_, err = adminCl.Collection("account/token_metadata/token").List(&tokens)
	if err != nil {
		t.Fatalf("Should have been able to list tokens: %v", err)
	}

	_, userCl, err := testService.createAccount()
	if err != nil {
		t.Fatalf("Should have been able to create account: %v", err)
	}

	tok := extensions.TokenMetadataModel{
		Description: "test",
	}
	res := map[string]string{}
	_, err = userCl.RawPost("/_account/create_token", &tok, &res)
	if err != nil {
		t.Fatalf("Should have been able to create token: %v", err)
	}
	if res["token"] == "" {
		t.Fatalf("Should have been able to create token: %v", err)
	}

	_, err = userCl.RawGet("/account/token_metadatas", &tokens)
	if err != nil {
		t.Fatalf("Should have been able to list tokens: %v", err)
	}
	if len(tokens) != 1 {
		t.Fatalf("Should have been able to list tokens: %v", err)
	}
	if res["token_id"] == "" || tokens[0].(map[string]any)["token_id"] != res["token_id"] {
		t.Fatalf("create_token should return the stored token_id, got %q, stored %v", res["token_id"], tokens[0])
	}
	if tokens[0].(map[string]any)["token"] != nil {
		t.Fatalf("Should not have been able to list tokens: %v", err)
	}

	status, _ := userCl.RawGet("/account/token_metadatas/all/token", &tokens)
	if status != 401 {
		t.Fatalf("Should not have been able to list tokens: %d", status)
	}

	user := map[string]any{}
	status, _, err = testService.client.RawGetWithHeader("/user",
		map[string]string{"Authorization": "AuthToken: " + res["token"]}, &user)
	if err != nil {
		t.Fatalf("Should have been able to read user: %v, status: %d", err, status)
	}

	data := map[string]any{}
	status, err = testService.client.RawPostWithHeader("/user/datas",
		map[string]string{"Authorization": "AuthToken: " + res["token"]}, &data, &data)
	if err != nil {
		t.Fatalf("Should have been able to create user/data: %v, status: %d", err, status)
	}

	status, _ = testService.client.RawPostWithHeader("/user/datas",
		map[string]string{"Authorization": "AuthToken: " + res["token"] + "invalid"}, &data, &data)
	if status != 401 {
		t.Fatalf("Should have not been able to create user/data: status: %d", status)
	}

}

func TestAuthTokenExtend(t *testing.T) {
	config := `{
		"collections": [{"resource": "account"}, {"resource": "user"}],
		"shortcuts": [{"shortcut": "account", "target": "account", "roles": ["everybody"]}]
	}`
	testService := createTestService(config, t.Name(), extensions.AuthToken{ExtendBy: 36 * time.Hour})
	defer testService.close()

	_, userCl, err := testService.createAccount()
	if err != nil {
		t.Fatal(err)
	}
	created := map[string]string{}
	if status, err := userCl.RawPost("/me/access_tokens", extensions.TokenMetadataModel{Description: "extend"}, &created); err != nil || status != http.StatusCreated {
		t.Fatalf("create: %d %v", status, err)
	}
	withToken := func(token string) map[string]string {
		return map[string]string{"Authorization": "AuthToken: " + token}
	}

	extended := map[string]time.Time{}
	status, err := testService.client.RawPostWithHeader("/me/access_tokens/current/extend", withToken(created["token"]), nil, &extended)
	if err != nil || status != http.StatusOK {
		t.Fatalf("extend: %d %v", status, err)
	}
	if until := time.Until(extended["expires_at"]); until < 35*time.Hour || until > 36*time.Hour {
		t.Fatalf("expires_at %v is not 36 hours from now", extended["expires_at"])
	}
	var stored extensions.TokenMetadataModel
	if _, err := testService.client.WithAdminAuthorization().Collection("account/token_metadata").Item(uuid.MustParse(created["token_id"])).Read(&stored); err != nil {
		t.Fatal(err)
	}
	if !stored.ExpireAt.Equal(extended["expires_at"]) {
		t.Fatalf("stored expiry %v, returned %v", stored.ExpireAt, extended["expires_at"])
	}

	// Only the token itself can extend it.
	if status, _ := userCl.RawPost("/me/access_tokens/current/extend", nil, nil); status != http.StatusForbidden {
		t.Fatalf("extend without a token: %d", status)
	}
	if status, _ := testService.client.RawPostWithHeader("/me/access_tokens/current/extend", withToken(created["token"]+"x"), nil, nil); status != http.StatusUnauthorized {
		t.Fatalf("extend with an invalid token: %d", status)
	}
	if status, _ := testService.client.RawPostWithHeader("/me/access_tokens/current/extend", nil, nil, nil); status != http.StatusUnauthorized {
		t.Fatalf("extend unauthenticated: %d", status)
	}

	// Without ExtendBy there is no extend route.
	plain := createTestService(config, t.Name()+"Disabled", extensions.AuthToken{})
	defer plain.close()
	if status, _ := plain.client.RawPostWithHeader("/me/access_tokens/current/extend", withToken(created["token"]), nil, nil); status != http.StatusNotFound && status != http.StatusMethodNotAllowed {
		t.Fatalf("extend while disabled: %d", status)
	}
}

// TestAuthTokenAsBearer checks that an access token is accepted as a bearer
// token behind the JWT middleware, and in its legacy form.
func TestAuthTokenAsBearer(t *testing.T) {
	config := `{
		"collections": [{"resource": "account"}, {"resource": "user"}],
		"shortcuts": [{"shortcut": "account", "target": "account", "roles": ["everybody"]}]
	}`
	// Extending succeeds only for a request the token itself authenticated.
	testService := createTestService(config, t.Name(), extensions.AuthToken{ExtendBy: time.Hour})
	defer testService.close()
	_, userCl, err := testService.createAccount()
	if err != nil {
		t.Fatal(err)
	}
	created := map[string]string{}
	if status, err := userCl.RawPost("/me/access_tokens", extensions.TokenMetadataModel{Description: "bearer"}, &created); err != nil || status != http.StatusCreated {
		t.Fatalf("create: %d %v", status, err)
	}

	handler := access.NewJwtMiddelware2(&access.JwtMiddlewareBuilder{DB: testService.db})(testService.backend.Router())
	for _, tc := range []struct {
		authorization string
		status        int
	}{
		{"Bearer " + created["token"], http.StatusOK},
		{"AuthToken: " + created["token"], http.StatusOK},
		{"Bearer " + created["token"] + "x", http.StatusUnauthorized},
		{"Bearer not-a-token", http.StatusUnauthorized},
	} {
		r := httptest.NewRequest(http.MethodPost, "/me/access_tokens/current/extend", nil)
		r.Header.Set("Authorization", tc.authorization)
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, r)
		if w.Code != tc.status {
			t.Errorf("%.20s…: %d %s", tc.authorization, w.Code, w.Body)
		}
	}
}
