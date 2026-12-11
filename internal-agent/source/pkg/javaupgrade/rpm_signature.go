package javaupgrade

import (
	"context"
	"fmt"
	"strings"
)

func queryInstalledRPMKeys(ctx context.Context, run func(context.Context, string, ...string) (string, error)) ([]string, error) {
	out, err := run(ctx, "rpm", "-q", "gpg-pubkey", "--queryformat", "%{VERSION}\t%{SUMMARY}\n")
	if err != nil {
		lower := strings.ToLower(err.Error() + "\n" + out)
		if strings.Contains(lower, "is not installed") {
			return nil, fmt.Errorf("no trusted RPM GPG signing keys (gpg-pubkey) are installed in host rpmdb")
		}
		return nil, fmt.Errorf("inspect installed RPM GPG keys: %w", err)
	}
	seen := map[string]bool{}
	var keys []string
	for _, line := range strings.Split(strings.TrimSpace(out), "\n") {
		trimmed := strings.TrimSpace(line)
		if trimmed == "" {
			continue
		}
		fields := strings.Fields(trimmed)
		keyID := strings.ToLower(strings.TrimPrefix(fields[0], "0x"))
		if !rpmHexKeyIDPattern.MatchString(keyID) {
			continue
		}
		if !seen[keyID] {
			seen[keyID] = true
			keys = append(keys, keyID)
		}
	}
	if len(keys) == 0 {
		return nil, fmt.Errorf("no valid RPM GPG signing keys (gpg-pubkey) found in host rpmdb")
	}
	return keys, nil
}

func parseTrustedRPMKeyIDs(raw string) ([]string, error) {
	seen := map[string]bool{}
	var keys []string
	for _, line := range strings.Split(raw, "\n") {
		if idx := strings.IndexByte(line, '#'); idx >= 0 {
			line = line[:idx]
		}
		for _, part := range strings.FieldsFunc(line, func(r rune) bool {
			return r == ',' || r == ';' || r == ' ' || r == '\t' || r == '\r'
		}) {
			token := strings.ToLower(strings.TrimPrefix(strings.TrimSpace(part), "0x"))
			if token == "" {
				continue
			}
			if !rpmHexKeyIDPattern.MatchString(token) {
				return nil, fmt.Errorf("invalid trusted RPM GPG key ID %q", part)
			}
			if !seen[token] {
				seen[token] = true
				keys = append(keys, token)
			}
		}
	}
	return keys, nil
}

func rpmKeyIDMatches(a, b string) bool {
	la := strings.ToLower(strings.TrimPrefix(strings.TrimSpace(a), "0x"))
	lb := strings.ToLower(strings.TrimPrefix(strings.TrimSpace(b), "0x"))
	if la == "" || lb == "" {
		return false
	}
	if la == lb {
		return true
	}
	if len(la) >= 8 && len(lb) >= 8 {
		return strings.HasSuffix(la, lb) || strings.HasSuffix(lb, la)
	}
	return false
}

func verifyRPMSignature(ctx context.Context, run func(context.Context, string, ...string) (string, error), rpmPath string, approvedKeys, installedKeys []string) (string, error) {
	out, err := run(ctx, "rpm", "--checksig", "--verbose", "--", rpmPath)
	combined := strings.TrimSpace(out)
	if err != nil {
		return "", fmt.Errorf("rpm --checksig failed: %w (%s)", err, combined)
	}
	if combined == "" {
		return "", fmt.Errorf("rpm --checksig returned empty verification output")
	}

	digestOK := 0
	var verifiedKeyID string
	for _, rawLine := range strings.Split(combined, "\n") {
		line := strings.TrimSpace(rawLine)
		if line == "" {
			continue
		}
		if strings.HasSuffix(line, ":") && !strings.Contains(line, " ") {
			continue
		}
		lowerLine := strings.ToLower(line)
		if strings.Contains(lowerLine, ": bad") ||
			strings.Contains(lowerLine, ": nokey") ||
			strings.Contains(lowerLine, ": notfound") ||
			strings.Contains(lowerLine, ": not ok") ||
			strings.Contains(lowerLine, ": err") ||
			strings.Contains(lowerLine, "missing keys") {
			return "", fmt.Errorf("signature or digest rejected (%s)", line)
		}

		if sigMatch := rpmSignatureAnyPattern.FindStringSubmatch(line); len(sigMatch) == 3 {
			keyID := strings.ToLower(sigMatch[1])
			status := strings.TrimSpace(sigMatch[2])
			if !strings.EqualFold(status, "ok") {
				return "", fmt.Errorf("invalid RPM signature status for key %s (%s)", keyID, line)
			}
			inRpmdb := false
			for _, k := range installedKeys {
				if rpmKeyIDMatches(k, keyID) {
					inRpmdb = true
					break
				}
			}
			if !inRpmdb {
				return "", fmt.Errorf("RPM signature key ID %s is not present in host rpmdb", keyID)
			}
			approved := false
			for _, k := range approvedKeys {
				if rpmKeyIDMatches(k, keyID) {
					approved = true
					break
				}
			}
			if !approved {
				return "", fmt.Errorf("RPM is signed by untrusted key ID %s", keyID)
			}
			verifiedKeyID = keyID
			continue
		}

		if strings.Contains(lowerLine, "digest:") {
			if !strings.HasSuffix(lowerLine, ": ok") {
				return "", fmt.Errorf("RPM digest check failed (%s)", line)
			}
			digestOK++
		}
	}

	if digestOK == 0 {
		return "", fmt.Errorf("RPM digest checks were not confirmed by rpm --checksig")
	}
	if verifiedKeyID == "" {
		return "", fmt.Errorf("RPM package is unsigned; signed RPM from an approved trusted key is required")
	}
	return verifiedKeyID, nil
}

func verifyFileSHA256(ctx context.Context, run func(context.Context, string, ...string) (string, error), filePath, expectedChecksum string) error {
	shaOut, err := run(ctx, "sha256sum", "--", filePath)
	if err != nil {
		return err
	}
	fields := strings.Fields(shaOut)
	if len(fields) == 0 || !strings.EqualFold(fields[0], expectedChecksum) {
		return fmt.Errorf("SHA-256 digest mismatch (got %q)", strings.TrimSpace(shaOut))
	}
	return nil
}
