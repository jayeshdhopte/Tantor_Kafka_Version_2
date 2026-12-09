package javaupgrade

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
)

// Stable-path upgrades retain the existing registration, priorities and slave
// links. Never replace an alternatives-managed /usr/bin/java with a direct link.
type javaAlternatives struct {
	Command  string `json:"command"`
	Mode     string `json:"mode"`
	Value    string `json:"value"`
	Query    string `json:"query"`
	Snapshot string `json:"snapshot"`
}

type javaRunner func(context.Context, string, ...string) (string, error)

func parseJavaAlternatives(command, query, output string) (javaAlternatives, error) {
	a := javaAlternatives{Command: command, Query: query, Snapshot: output}
	if query == "--query" {
		// Only the first stanza describes the current selection.
		for _, line := range strings.Split(strings.SplitN(output, "\n\n", 2)[0], "\n") {
			key, value, _ := strings.Cut(line, ":")
			switch key {
			case "Link":
				if strings.TrimSpace(value) != "/usr/bin/java" {
					return a, fmt.Errorf("unexpected Java alternatives master link")
				}
			case "Status":
				a.Mode = strings.TrimSpace(value)
			case "Value":
				a.Value = strings.TrimSpace(value)
			}
		}
		if !strings.Contains(output, "\nLink: /usr/bin/java\n") {
			return a, fmt.Errorf("missing Java alternatives master link")
		}
	} else {
		for _, line := range strings.Split(output, "\n") {
			line = strings.TrimSpace(line)
			switch line {
			case "java - status is auto.":
				a.Mode = "auto"
			case "java - status is manual.":
				a.Mode = "manual"
			}
			if strings.HasPrefix(line, "link currently points to ") {
				a.Value = strings.TrimPrefix(line, "link currently points to ")
			}
		}
	}
	if (a.Mode != "auto" && a.Mode != "manual") || !filepath.IsAbs(a.Value) || strings.ContainsAny(a.Value, "\r\n\x00") {
		return a, fmt.Errorf("cannot establish Java alternatives mode and selection")
	}
	return a, nil
}

func captureJavaAlternatives(ctx context.Context, run javaRunner, link, real string) (*javaAlternatives, error) {
	if !strings.Contains(link, "/alternatives/") {
		return nil, nil
	}
	for _, candidate := range []struct{ command, query string }{{"update-alternatives", "--query"}, {"alternatives", "--display"}} {
		out, err := run(ctx, "env", "LC_ALL=C", candidate.command, candidate.query, "java")
		if err != nil {
			continue
		}
		a, err := parseJavaAlternatives(candidate.command, candidate.query, out)
		if err != nil {
			return nil, err
		}
		resolved, err := run(ctx, "readlink", "-f", "--", a.Value)
		if err != nil || resolved != real {
			return nil, fmt.Errorf("Java alternatives selection disagrees with system Java")
		}
		return &a, nil
	}
	return nil, fmt.Errorf("cannot inspect alternatives-managed Java; no changes made")
}

func (a *javaAlternatives) verify(ctx context.Context, run javaRunner, link, real string) error {
	if a == nil {
		return nil
	}
	currentLink, err := run(ctx, "readlink", "--", "/usr/bin/java")
	if err != nil || currentLink != link {
		return fmt.Errorf("Java alternatives master link changed")
	}
	out, err := run(ctx, "env", "LC_ALL=C", a.Command, a.Query, "java")
	if err != nil {
		return fmt.Errorf("verify Java alternatives: %w", err)
	}
	current, err := parseJavaAlternatives(a.Command, a.Query, out)
	if err != nil {
		return err
	}
	if current.Mode != a.Mode || current.Value != a.Value {
		return fmt.Errorf("Java alternatives mode/selection changed: expected %s %s; got %s %s", a.Mode, a.Value, current.Mode, current.Value)
	}
	resolved, err := run(ctx, "readlink", "-f", "--", "/usr/bin/java")
	if err != nil || resolved != real {
		return fmt.Errorf("Java alternatives resolved executable mismatch")
	}
	return nil
}

func (a *javaAlternatives) restore(ctx context.Context, run javaRunner, link, real string) error {
	if a == nil {
		return nil
	}
	// Avoid gratuitous --set (which changes auto to manual) and slave-link churn.
	if a.verify(ctx, run, link, real) == nil {
		return nil
	}
	args := []string{"LC_ALL=C", a.Command, "--auto", "java"}
	if a.Mode == "manual" {
		args = []string{"LC_ALL=C", a.Command, "--set", "java", a.Value}
	}
	if _, err := run(ctx, "env", args...); err != nil {
		return fmt.Errorf("restore Java alternatives: %w", err)
	}
	// --auto may choose a different path after concurrent priority changes.
	// Report recovery failure rather than silently changing the original mode.
	return a.verify(ctx, run, link, real)
}
