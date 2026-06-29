package engine

import (
	"fmt"
	"regexp"
	"strconv"
	"strings"

	"github.com/rsmart-06/taskforge/internal/model"
)

var refPattern = regexp.MustCompile(`\$\{([^}]+)\}`)

// ResolveString replaces ${...} references in s using state and task outputs.
// Unresolved references are left unchanged and listed in missing.
func ResolveString(s string, state map[string]any, outputs map[string]map[string]any) (string, []string) {
	var missing []string
	out := refPattern.ReplaceAllStringFunc(s, func(match string) string {
		path := strings.TrimSpace(match[2 : len(match)-1])
		val, ok := lookup(path, state, outputs)
		if !ok {
			missing = append(missing, path)
			return match
		}
		return fmt.Sprint(val)
	})
	return out, missing
}

// ResolveValue walks maps/slices and resolves string references.
func ResolveValue(v any, state map[string]any, outputs map[string]map[string]any) (any, []string) {
	switch x := v.(type) {
	case string:
		s, missing := ResolveString(x, state, outputs)
		return s, missing
	case map[string]any:
		m := make(map[string]any, len(x))
		var allMissing []string
		for k, val := range x {
			r, missing := ResolveValue(val, state, outputs)
			m[k] = r
			allMissing = append(allMissing, missing...)
		}
		return m, allMissing
	case []any:
		sl := make([]any, len(x))
		var allMissing []string
		for i, val := range x {
			r, missing := ResolveValue(val, state, outputs)
			sl[i] = r
			allMissing = append(allMissing, missing...)
		}
		return sl, allMissing
	default:
		return v, nil
	}
}

func lookup(path string, state map[string]any, outputs map[string]map[string]any) (any, bool) {
	parts := strings.Split(path, ".")
	if len(parts) == 0 {
		return nil, false
	}
	switch parts[0] {
	case "state":
		return walk(state, parts[1:])
	case "tasks":
		if len(parts) < 3 || parts[2] != "output" {
			return nil, false
		}
		taskID := parts[1]
		out, ok := outputs[taskID]
		if !ok {
			return nil, false
		}
		return walk(out, parts[3:])
	default:
		return nil, false
	}
}

func walk(cur map[string]any, parts []string) (any, bool) {
	if cur == nil {
		return nil, false
	}
	if len(parts) == 0 {
		return cur, true
	}
	val, ok := cur[parts[0]]
	if !ok {
		return nil, false
	}
	if len(parts) == 1 {
		return val, true
	}
	nested, ok := val.(map[string]any)
	if !ok {
		return nil, false
	}
	return walk(nested, parts[1:])
}

// EvalCondition evaluates a simple boolean expression used in task.when.
// Supports: ==, !=, and, or, not, literals, ${path} references.
func EvalCondition(expr string, state map[string]any, outputs map[string]map[string]any, taskStatuses map[string]model.TaskStatus) (bool, error) {
	expr = strings.TrimSpace(expr)
	if expr == "" {
		return true, nil
	}
	resolved, missing := ResolveString(expr, state, outputs)
	if len(missing) > 0 {
		return false, fmt.Errorf("condition references unresolved paths: %v", missing)
	}
	return evalBool(resolved, taskStatuses)
}

func evalBool(expr string, taskStatuses map[string]model.TaskStatus) (bool, error) {
	expr = strings.TrimSpace(expr)
	if strings.HasPrefix(expr, "not ") {
		v, err := evalBool(strings.TrimSpace(expr[4:]), taskStatuses)
		return !v, err
	}
	if i := findTopLevel(expr, " or "); i >= 0 {
		l, _ := evalBool(expr[:i], taskStatuses)
		if l {
			return true, nil
		}
		return evalBool(expr[i+4:], taskStatuses)
	}
	if i := findTopLevel(expr, " and "); i >= 0 {
		l, err := evalBool(expr[:i], taskStatuses)
		if err != nil || !l {
			return false, err
		}
		return evalBool(expr[i+5:], taskStatuses)
	}
	if strings.Contains(expr, "==") {
		parts := strings.SplitN(expr, "==", 2)
		return compare(strings.TrimSpace(parts[0]), strings.TrimSpace(parts[1]), taskStatuses, true)
	}
	if strings.Contains(expr, "!=") {
		parts := strings.SplitN(expr, "!=", 2)
		eq, err := compare(strings.TrimSpace(parts[0]), strings.TrimSpace(parts[1]), taskStatuses, true)
		return !eq, err
	}
	switch strings.ToLower(expr) {
	case "true":
		return true, nil
	case "false":
		return false, nil
	default:
		return false, fmt.Errorf("invalid condition expression: %q", expr)
	}
}

func compare(left, right string, taskStatuses map[string]model.TaskStatus, stripQuotes bool) (bool, error) {
	if stripQuotes {
		left = unquote(left)
		right = unquote(right)
	}
	if strings.HasPrefix(left, "tasks.") && strings.HasSuffix(left, ".status") {
		id := strings.TrimSuffix(strings.TrimPrefix(left, "tasks."), ".status")
		st, ok := taskStatuses[id]
		if !ok {
			return false, fmt.Errorf("unknown task in condition: %s", id)
		}
		return string(st) == right, nil
	}
	return left == right, nil
}

func unquote(s string) string {
	if len(s) >= 2 {
		if (s[0] == '\'' && s[len(s)-1] == '\'') || (s[0] == '"' && s[len(s)-1] == '"') {
			return s[1 : len(s)-1]
		}
	}
	return s
}

func findTopLevel(expr, sep string) int {
	depth := 0
	for i := 0; i+len(sep) <= len(expr); i++ {
		switch expr[i] {
		case '(':
			depth++
		case ')':
			depth--
		}
		if depth == 0 && strings.HasPrefix(expr[i:], sep) {
			return i
		}
	}
	return -1
}

func parseDuration(s string, defaultSec int) (int, error) {
	if s == "" {
		return defaultSec, nil
	}
	if strings.HasSuffix(s, "ms") {
		n, err := strconv.Atoi(strings.TrimSuffix(s, "ms"))
		return n / 1000, err
	}
	if strings.HasSuffix(s, "s") {
		n, err := strconv.Atoi(strings.TrimSuffix(s, "s"))
		return n, err
	}
	if strings.HasSuffix(s, "m") {
		n, err := strconv.Atoi(strings.TrimSuffix(s, "m"))
		return n * 60, err
	}
	if strings.HasSuffix(s, "h") {
		n, err := strconv.Atoi(strings.TrimSuffix(s, "h"))
		return n * 3600, err
	}
	return strconv.Atoi(s)
}
