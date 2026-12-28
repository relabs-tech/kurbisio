// Copyright 2026 Dalarub & Ettrich GmbH - All Rights Reserved
// Unauthorized copying of this file, via any medium is strictly prohibited
// Proprietary and confidential
// info@dalarub.com
//

package client_test

import (
	"net/http/httptest"
	"testing"

	"github.com/relabs-tech/kurbisio/core/client"
)

// If there is no connection, there is no response either. All methods have to return the error and status 0.
func TestNoConnection(t *testing.T) {
	server := httptest.NewServer(nil)
	cl := client.NewWithURL(server.URL)
	server.Close()

	body := map[string]string{}
	var result map[string]string
	var blob []byte

	for name, request := range map[string]func() (int, error){
		"RawGet": func() (int, error) { return cl.RawGet("/path", &result) },
		"RawGetWithHeader": func() (int, error) {
			status, _, err := cl.RawGetWithHeader("/path", nil, &result)
			return status, err
		},
		"RawGetBlobWithHeader": func() (int, error) {
			status, _, err := cl.RawGetBlobWithHeader("/path", nil, &blob)
			return status, err
		},
		"RawPost":           func() (int, error) { return cl.RawPost("/path", body, &result) },
		"RawPostWithHeader": func() (int, error) { return cl.RawPostWithHeader("/path", nil, body, &result) },
		"RawPostBlob":       func() (int, error) { return cl.RawPostBlob("/path", nil, blob, &result) },
		"RawPut":            func() (int, error) { return cl.RawPut("/path", body, &result) },
		"RawPutBlob":        func() (int, error) { return cl.RawPutBlob("/path", nil, blob, &result) },
		"RawPatch":          func() (int, error) { return cl.RawPatch("/path", body, &result) },
		"RawDelete":         func() (int, error) { return cl.RawDelete("/path") },
		"PostMultipart":     func() (int, error) { return cl.PostMultipart("/path", nil) },
	} {
		t.Run(name, func(t *testing.T) {
			defer func() {
				if r := recover(); r != nil {
					t.Fatalf("panic: %v", r)
				}
			}()
			status, err := request()
			if err == nil || status != 0 {
				t.Fatalf("expected status 0 and an error, got %d and %v", status, err)
			}
		})
	}
}
