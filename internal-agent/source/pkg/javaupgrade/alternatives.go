package javaupgrade

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
)

// Preserve existing registrations and never replace an alternatives-managed
// /usr/bin/java with a direct link.
type javaAlternatives struct {
	Command     string `json:"command"`
	Mode        string `json:"mode"`
	Value       string `json:"value"`
	Query       string `json:"query"`
	Snapshot    string `json:"snapshot"`
	AddedTarget string `json:"added_target,omitempty"`
	// Bootstrap records an originally unmanaged master link. Rollback removes
	// only this task's new group and restores that exact direct link.
	Bootstrap  bool   `json:"bootstrap,omitempty"`
	MasterLink string `json:"master_link,omitempty"`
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
	if a.Bootstrap && a.Mode == "unmanaged" {
		actual, err := run(ctx, "readlink", "--", "/usr/bin/java")
		resolved, re := run(ctx, "readlink", "-f", "--", "/usr/bin/java")
		if err != nil || re != nil || actual != link || resolved != real {
			return fmt.Errorf("unmanaged Java default changed")
		}
		_, err = run(ctx, "sh", "-c", `test ! -e /var/lib/dpkg/alternatives/java && test ! -e /var/lib/alternatives/java`, "tantor-java-registry-absent")
		return err
	}
	if a.MasterLink != "" {
		link = a.MasterLink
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
	if a.AddedTarget != "" {
		if _, err := run(ctx, "env", "LC_ALL=C", a.Command, "--remove", "java", a.AddedTarget); err != nil {
			// Registration can fail before any mutation. Treat that case as
			// recovered only when the exact original link and absent registry agree.
			if a.Bootstrap && a.Mode == "unmanaged" && a.verify(ctx, run, link, real) == nil {
				return nil
			}
			return fmt.Errorf("remove target Java registration: %w", err)
		}
	}
	if a.Bootstrap && a.Mode == "unmanaged" {
		if _, err := run(ctx, "sh", "-c", `test ! -e /var/lib/dpkg/alternatives/java && test ! -e /var/lib/alternatives/java`, "tantor-java-registry-absent"); err != nil {
			return fmt.Errorf("Java alternatives registry remains after removing this task's target; preserve it for review")
		}
		if err := switchJavaLink(ctx, run, link); err != nil {
			return err
		}
		return a.verify(ctx, run, link, real)
	}
	// Avoid gratuitous --set (which changes auto to manual) and slave-link churn.
	if a.AddedTarget == "" && a.verify(ctx, run, link, real) == nil {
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

// selectTarget changes selection without modifying either installation. A nil
// receiver denotes a plain system Java link, not an alternatives registry.
func (a *javaAlternatives) selectTarget(ctx context.Context, run javaRunner, binary string) (*javaAlternatives, error) {
	if a == nil {
		return nil, switchJavaLink(ctx, run, binary)
	}
	// A new install has a unique path, so this registration belongs to this task.
	a.AddedTarget = binary // Record before mutation so partial installation can roll back.
	if _, err := run(ctx, "env", "LC_ALL=C", a.Command, "--install", "/usr/bin/java", "java", binary, "1"); err != nil {
		return nil, err
	}
	if _, err := run(ctx, "env", "LC_ALL=C", a.Command, "--set", "java", binary); err != nil {
		return nil, err
	}
	selected := *a
	selected.Value, selected.Mode, selected.AddedTarget = binary, "manual", ""
	if a.Bootstrap {
		master, err := run(ctx, "readlink", "--", "/usr/bin/java")
		if err != nil || !strings.HasSuffix(master, "/alternatives/java") {
			return nil, fmt.Errorf("new alternatives master link was not established")
		}
		selected.MasterLink = master
	}
	return &selected, nil
}

func prepareSystemAlternatives(ctx context.Context, run javaRunner, link, real string, captured *javaAlternatives) (*javaAlternatives, error) {
	if captured != nil {
		return captured, nil
	}
	// Never take over a registry that is detached from /usr/bin/java. It may
	// contain administrator/package registrations requiring explicit repair.
	tool, err := run(ctx, "sh", "-c", `test ! -e /var/lib/dpkg/alternatives/java && test ! -e /var/lib/alternatives/java || exit 1; if command -v update-alternatives >/dev/null 2>&1; then printf update-alternatives; elif command -v alternatives >/dev/null 2>&1; then printf alternatives; else exit 1; fi`, "tantor-java-manager-probe")
	if err != nil || (tool != "update-alternatives" && tool != "alternatives") {
		return nil, fmt.Errorf("system-level Java requires an available OS alternatives manager with no detached Java registry; no changes made")
	}
	query := "--query"
	if tool == "alternatives" {
		query = "--display"
	}
	return &javaAlternatives{Command: tool, Query: query, Mode: "unmanaged", Value: real, Bootstrap: true}, nil
}
