package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// Credentials remain in the configured secret file. Renew before expiration,
// serialize concurrent callers, and never log token-endpoint bodies or secrets.
func (c *APIClient) serviceAccountToken(ctx context.Context) (string, error) {
	c.oauthMu.Lock()
	defer c.oauthMu.Unlock()
	if c.oauthToken != "" && time.Now().Before(c.oauthExpiry) {
		return c.oauthToken, nil
	}
	secret, err := readSecretFile(c.oauthSecretFile)
	if err != nil {
		return "", errors.New("cannot read OAuth service-account secret")
	}
	body := url.Values{"grant_type": {"client_credentials"}, "client_id": {c.oauthID}, "client_secret": {secret}}
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.oauthURL, strings.NewReader(body.Encode()))
	if err != nil {
		return "", errors.New("invalid OAuth token endpoint")
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	client := *c.http
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return errors.New("OAuth redirects are not allowed") }
	response, err := client.Do(req)
	if err != nil {
		return "", errors.New("OAuth token request failed; check endpoint connectivity and TLS")
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return "", errors.New("OAuth token request rejected; check service-account credentials and permissions")
	}
	var token struct {
		AccessToken string `json:"access_token"`
		TokenType   string `json:"token_type"`
		ExpiresIn   int64  `json:"expires_in"`
	}
	if json.NewDecoder(io.LimitReader(response.Body, 1<<20)).Decode(&token) != nil || token.AccessToken == "" || !strings.EqualFold(token.TokenType, "Bearer") || token.ExpiresIn <= 0 || token.ExpiresIn > 86400 {
		return "", errors.New("invalid OAuth token response")
	}
	lifetime := time.Duration(token.ExpiresIn) * time.Second
	margin := 30 * time.Second
	if lifetime/2 < margin {
		margin = lifetime / 2
	}
	c.oauthToken = token.AccessToken
	c.oauthExpiry = time.Now().Add(lifetime - margin)
	return c.oauthToken, nil
}
