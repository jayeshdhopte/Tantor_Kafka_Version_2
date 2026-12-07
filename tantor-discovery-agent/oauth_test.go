package main

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestOAuthRetriesUnauthorizedOnce(t *testing.T) {
	secret := filepath.Join(t.TempDir(), "secret")
	if err := os.WriteFile(secret, []byte("credential"), 0600); err != nil {
		t.Fatal(err)
	}
	tokens, requests := 0, 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/token" {
			tokens++
			fmt.Fprintf(w, `{"access_token":"token-%d","token_type":"Bearer","expires_in":3600}`, tokens)
			return
		}
		requests++
		if r.Header.Get("Authorization") != "Bearer token-2" {
			w.WriteHeader(401)
			return
		}
		w.Write([]byte(`{}`))
	}))
	defer server.Close()
	c := &APIClient{http: server.Client(), authType: "oauth2", oauthURL: server.URL + "/token", oauthID: "agent", oauthSecretFile: secret}
	status, err := c.DoJSON(context.Background(), http.MethodPost, server.URL+"/resource", nil, map[string]string{"task": "claim"}, nil)
	if err != nil || status != 200 || requests != 2 || tokens != 2 {
		t.Fatalf("renewal: status=%d requests=%d tokens=%d err=%v", status, requests, tokens, err)
	}
	// A second unauthorized response must terminate, never loop forever.
	c.oauthToken = "invalid"
	c.oauthExpiry = time.Now().Add(time.Hour)
	status, err = c.DoJSON(context.Background(), http.MethodGet, server.URL+"/resource", nil, nil, nil)
	if err == nil || status != 401 || requests != 4 {
		t.Fatalf("unauthorized retry was not bounded: %d %d %v", status, requests, err)
	}
}

func TestServiceAccountRenewalAndFailure(t *testing.T) {
	path := filepath.Join(t.TempDir(), "secret")
	if err := os.WriteFile(path, []byte("private-secret"), 0600); err != nil {
		t.Fatal(err)
	}
	calls := 0
	reject := false
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		if r.ParseForm() != nil || r.Form.Get("grant_type") != "client_credentials" || r.Form.Get("client_id") != "agent" || r.Form.Get("client_secret") != "private-secret" {
			t.Error("incorrect OAuth request")
		}
		if reject {
			w.WriteHeader(401)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"access_token":"renewed","token_type":"Bearer","expires_in":300}`))
	}))
	defer server.Close()
	c := &APIClient{http: server.Client(), oauthURL: server.URL, oauthID: "agent", oauthSecretFile: path}
	for i := 0; i < 2; i++ {
		token, err := c.serviceAccountToken(context.Background())
		if err != nil || token != "renewed" {
			t.Fatalf("token: %v", err)
		}
	}
	if calls != 1 {
		t.Fatal("token was not cached")
	}
	c.oauthExpiry = time.Now().Add(-time.Second)
	if _, err := c.serviceAccountToken(context.Background()); err != nil || calls != 2 {
		t.Fatal("renewal failed", err)
	}
	c.oauthExpiry = time.Now().Add(-time.Second)
	reject = true
	if _, err := c.serviceAccountToken(context.Background()); err == nil {
		t.Fatal("rejected renewal returned stale token")
	}
}
