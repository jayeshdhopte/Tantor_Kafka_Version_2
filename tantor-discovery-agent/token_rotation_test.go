package main

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
)

func TestBearerFileRotationWithoutRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "token")
	c := &APIClient{authType: "bearer", token: "cached", tokenFile: path}
	for _, token := range []string{"first", "renewed"} {
		if err := os.WriteFile(path, []byte(token), 0600); err != nil {
			t.Fatal(err)
		}
		req, _ := http.NewRequest("GET", "http://localhost", nil)
		if err := c.applyAuth(req); err != nil {
			t.Fatal(err)
		}
		if req.Header.Get("Authorization") != "Bearer "+token {
			t.Fatal("stale credential used")
		}
	}
	os.Remove(path)
	req, _ := http.NewRequest("GET", "http://localhost", nil)
	if err := c.applyAuth(req); err == nil {
		t.Fatal("missing file fell back to cached credential")
	}
	if req.Header.Get("Authorization") != "" {
		t.Fatal("credential sent after read failure")
	}
	c.tokenFile = ""
	if err := c.applyAuth(req); err != nil || req.Header.Get("Authorization") != "Bearer cached" {
		t.Fatal("inline token compatibility broken")
	}
}

func TestTaskClaimUsesRenewedCredentialWithoutRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(path, []byte("expired"), 0600); err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer renewed" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, "{}")
	}))
	defer server.Close()
	c := &APIClient{http: server.Client(), authType: "bearer", tokenFile: path, logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
	status, err := c.DoJSON(context.Background(), http.MethodPost, server.URL+"/claim", nil, nil, nil)
	if status != 401 || err == nil {
		t.Fatalf("expected expired credential rejection: %d %v", status, err)
	}
	if err := os.WriteFile(path, []byte("renewed"), 0600); err != nil {
		t.Fatal(err)
	}
	status, err = c.DoJSON(context.Background(), http.MethodPost, server.URL+"/claim", nil, nil, nil)
	if status != 200 || err != nil {
		t.Fatalf("renewed credential not picked up: %d %v", status, err)
	}
}
