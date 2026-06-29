package engine

import (
	"fmt"
	"sort"

	"github.com/rsmart-06/taskforge/internal/model"
	"github.com/rsmart-06/taskforge/internal/tasks"
)

func ValidateWorkflow(wf *model.Workflow, reg *tasks.Registry) []model.ValidationError {
	var errs []model.ValidationError

	if wf.ID == "" {
		errs = append(errs, model.ValidationError{Field: "id", Message: "workflow id is required"})
	}
	if wf.Name == "" {
		errs = append(errs, model.ValidationError{Field: "name", Message: "workflow name is required"})
	}
	if len(wf.Tasks) == 0 {
		errs = append(errs, model.ValidationError{Field: "tasks", Message: "at least one task is required"})
		return errs
	}

	ids := make(map[string]struct{}, len(wf.Tasks))
	for _, t := range wf.Tasks {
		if t.ID == "" {
			errs = append(errs, model.ValidationError{Field: "tasks[].id", Message: "task id is required"})
			continue
		}
		if _, dup := ids[t.ID]; dup {
			errs = append(errs, model.ValidationError{
				Field:   fmt.Sprintf("tasks[%s].id", t.ID),
				Message: "duplicate task id",
			})
		}
		ids[t.ID] = struct{}{}
	}

	for _, t := range wf.Tasks {
		for _, dep := range t.DependsOn {
			if _, ok := ids[dep]; !ok {
				errs = append(errs, model.ValidationError{
					Field:   fmt.Sprintf("tasks[%s].dependsOn", t.ID),
					Message: fmt.Sprintf("references unknown task %q", dep),
				})
			}
			if dep == t.ID {
				errs = append(errs, model.ValidationError{
					Field:   fmt.Sprintf("tasks[%s].dependsOn", t.ID),
					Message: "task cannot depend on itself",
				})
			}
		}
		errs = append(errs, reg.ValidateTask(t)...)
	}

	if cycle := detectCycle(wf.Tasks); cycle != nil {
		errs = append(errs, model.ValidationError{
			Field:   "tasks",
			Message: fmt.Sprintf("cycle detected: %s", formatCycle(cycle)),
		})
	}

	return errs
}

func detectCycle(tasks []model.TaskSpec) []string {
	adj := make(map[string][]string)
	inDegree := make(map[string]int)
	ids := make([]string, 0, len(tasks))

	for _, t := range tasks {
		adj[t.ID] = append([]string(nil), t.DependsOn...)
		inDegree[t.ID] = len(t.DependsOn)
		ids = append(ids, t.ID)
	}
	sort.Strings(ids)

	var queue []string
	for _, id := range ids {
		if inDegree[id] == 0 {
			queue = append(queue, id)
		}
	}

	visited := 0
	for len(queue) > 0 {
		n := queue[0]
		queue = queue[1:]
		visited++
		for _, id := range ids {
			for _, dep := range adj[id] {
				if dep == n {
					inDegree[id]--
					if inDegree[id] == 0 {
						queue = append(queue, id)
					}
				}
			}
		}
	}

	if visited == len(tasks) {
		return nil
	}

	// find cycle path via DFS
	visitedSet := make(map[string]bool)
	stack := make(map[string]bool)
	path := make([]string, 0)

	var dfs func(string) []string
	dfs = func(node string) []string {
		visitedSet[node] = true
		stack[node] = true
		path = append(path, node)
		for _, dep := range adj[node] {
			if !visitedSet[dep] {
				if c := dfs(dep); c != nil {
					return c
				}
			} else if stack[dep] {
				start := 0
				for i, p := range path {
					if p == dep {
						start = i
						break
					}
				}
				return append(path[start:], dep)
			}
		}
		path = path[:len(path)-1]
		stack[node] = false
		return nil
	}

	for _, id := range ids {
		if !visitedSet[id] {
			if c := dfs(id); c != nil {
				return c
			}
		}
	}
	return []string{"unknown cycle"}
}

func formatCycle(cycle []string) string {
	if len(cycle) == 0 {
		return ""
	}
	s := cycle[0]
	for i := 1; i < len(cycle); i++ {
		s += " -> " + cycle[i]
	}
	return s
}
