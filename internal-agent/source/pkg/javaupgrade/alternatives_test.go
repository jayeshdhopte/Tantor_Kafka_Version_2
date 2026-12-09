package javaupgrade

import (
	"context"
	"fmt"
	"strings"
	"testing"
)

func TestJavaAlternativesFormats(t *testing.T) {
	for _, tc := range []struct{ query, text, mode string }{
		{"--query", "Name: java\nLink: /usr/bin/java\nStatus: auto\nValue: /srv/java/current/bin/java\n\nAlternative: /srv/java/current/bin/java\nPriority: 10\n", "auto"},
		{"--query", "Name: java\nLink: /usr/bin/java\nStatus: manual\nValue: /srv/java/current/bin/java\n", "manual"},
		{"--display", "java - status is auto.\n link currently points to /srv/java/current/bin/java\n/srv/java/current/bin/java - family java priority 10\n", "auto"},
		{"--display", "java - status is manual.\n link currently points to /srv/java/current/bin/java\n", "manual"},
	} {
		a, err := parseJavaAlternatives("fixture", tc.query, tc.text)
		if err != nil || a.Mode != tc.mode || a.Value != "/srv/java/current/bin/java" {
			t.Fatalf("%+v: %+v %v", tc, a, err)
		}
	}
	for _, text := range []string{"", "Status: auto\nValue: /x/bin/java", "Name: java\nLink: /elsewhere\nStatus: manual\nValue: /x/bin/java", "Name: java\nLink: /usr/bin/java\nStatus: unknown\nValue: /x/bin/java"} {
		if _, err := parseJavaAlternatives("fixture", "--query", text); err == nil {
			t.Fatalf("accepted incomplete state: %s", text)
		}
	}
}

func TestJavaAlternativesCaptureAndRecovery(t *testing.T) {
	for _, originalMode := range []string{"auto", "manual"} {
		for _, fault := range []string{"none", "drift", "command failure", "auto selects different JDK"} {
			t.Run(originalMode+"/"+fault, func(t *testing.T) {
				ctx := context.Background()
				const link = "/etc/alternatives/java"
				const original = "/srv/java/current/bin/java"
				mode, selected, mutations := originalMode, original, 0
				run := javaRunner(func(_ context.Context, cmd string, args ...string) (string, error) {
					if cmd == "readlink" {
						if len(args) == 2 {
							return link, nil
						}
						return selected, nil
					}
					if cmd != "env" || args[0] != "LC_ALL=C" {
						t.Fatalf("unexpected command: %s %v", cmd, args)
					}
					if args[2] == "--query" {
						return fmt.Sprintf("Name: java\nLink: /usr/bin/java\nStatus: %s\nValue: %s\n", mode, selected), nil
					}
					mutations++
					if fault == "command failure" {
						return "", fmt.Errorf("injected alternatives failure")
					}
					if args[2] == "--auto" {
						mode, selected = "auto", original
						if fault == "auto selects different JDK" {
							selected = "/other/bin/java"
						}
					} else if args[2] == "--set" {
						mode, selected = "manual", args[4]
					} else {
						t.Fatalf("unexpected mutation: %v", args)
					}
					return "", nil
				})
				a, err := captureJavaAlternatives(ctx, run, link, original)
				if err != nil || a == nil {
					t.Fatalf("capture: %v", err)
				}
				if fault != "none" {
					mode, selected = "manual", "/other/bin/java"
				}
				err = a.restore(ctx, run, link, original)
				wantFailure := fault == "command failure" || fault == "auto selects different JDK" && originalMode == "auto"
				if (err != nil) != wantFailure {
					t.Fatalf("restore error: %v", err)
				}
				if fault == "none" && mutations != 0 {
					t.Fatal("unchanged selection must not be rewritten")
				}
				if !wantFailure && (mode != originalMode || selected != original) {
					t.Fatal("original mode and path not restored")
				}
			})
		}
	}
}

func TestJavaAlternativesUnmanagedAndUnavailable(t *testing.T) {
	calls := 0
	run := javaRunner(func(context.Context, string, ...string) (string, error) {
		calls++
		return "", fmt.Errorf("unavailable")
	})
	a, err := captureJavaAlternatives(context.Background(), run, "/srv/java/current/bin/java", "/srv/java/current/bin/java")
	if a != nil || err != nil || calls != 0 {
		t.Fatal("unmanaged Java must remain unmanaged")
	}
	_, err = captureJavaAlternatives(context.Background(), run, "/etc/alternatives/java", "/srv/java/current/bin/java")
	if err == nil || !strings.Contains(err.Error(), "cannot inspect") {
		t.Fatal("unreadable alternatives must fail closed")
	}
}

func TestJavaAlternativesRHELCaptureAndMismatchedSelection(t *testing.T) {
	for _, mismatch := range []bool{false, true} {
		run := javaRunner(func(_ context.Context, cmd string, args ...string) (string, error) {
			if cmd == "readlink" {
				if mismatch {
					return "/different/bin/java", nil
				}
				return "/srv/java/current/bin/java", nil
			}
			if args[1] == "update-alternatives" {
				return "", fmt.Errorf("query unsupported or tool unavailable")
			}
			return "java - status is manual.\n link currently points to /srv/java/current/bin/java\n/srv/java/current/bin/java - priority 10\n", nil
		})
		a, err := captureJavaAlternatives(context.Background(), run, "/etc/alternatives/java", "/srv/java/current/bin/java")
		if mismatch {
			if err == nil {
				t.Fatal("alternatives registry must match actual system executable")
			}
		} else if err != nil || a.Command != "alternatives" || a.Mode != "manual" {
			t.Fatalf("RHEL capture: %+v %v", a, err)
		}
	}
}
