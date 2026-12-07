package main

import (
	"context"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"unicode"
)

type diagramNode struct {
	ID       string           `json:"id"`
	Ref      string           `json:"ref"`
	Type     string           `json:"type"`
	Status   string           `json:"status,omitempty"`
	Children int              `json:"children,omitempty"`
	Loop     *workflowDiagram `json:"loop,omitempty"`
}

type diagramEdge struct {
	From  string `json:"from"`
	To    string `json:"to"`
	Join  string `json:"join"`
	Label string `json:"label,omitempty"`
}

type workflowDiagram struct {
	Nodes []diagramNode `json:"nodes"`
	Edges []diagramEdge `json:"edges"`
}

func switchEdge(source Step, target Step) string {
	if source.Type != "SWITCH" || source.Selector == nil {
		return ""
	}
	path := source.ID + ".output.branch"
	indices := map[int]bool{}
	conditions := append([]Condition(nil), target.Require...)
	if target.When != nil {
		conditions = append(conditions, *target.When)
	}
	for _, condition := range conditions {
		if condition.Path != path && condition.Path != "tasks."+path {
			continue
		}
		switch value := condition.Equals.(type) {
		case int:
			indices[value] = true
		case float64:
			if value >= -1 && value < float64(len(source.Selector.Cases)) && value == float64(int(value)) {
				indices[int(value)] = true
			}
		}
	}
	if len(indices) == 1 {
		for index := range indices {
			if index == -1 {
				return "Padrão"
			}
			if index >= 0 && index < len(source.Selector.Cases) {
				if source.Selector.Cases[index] == "" {
					return "Texto vazio"
				}
				return source.Selector.Cases[index]
			}
		}
	}
	return "Continuação"
}

func buildDiagram(steps []Step, tasks map[string][]*Task, prefix string) workflowDiagram {
	graph := workflowDiagram{Nodes: make([]diagramNode, 0, len(steps)), Edges: []diagramEdge{}}
	ids := make(map[string]string, len(steps))
	byRef := make(map[string]Step, len(steps))
	for i, step := range steps {
		id := prefix + "n" + strconv.Itoa(i)
		ids[step.ID], byRef[step.ID] = id, step
		node := diagramNode{ID: id, Ref: step.ID, Type: step.Type}
		if tasks != nil {
			node.Status = "PENDING"
			if attempts := tasks[step.ID]; len(attempts) > 0 {
				task := attempts[len(attempts)-1]
				node.Status = task.Status
				node.Children = len(task.Children)
				if task.Child != "" {
					node.Children++
				}
			}
		}
		if step.Loop != nil {
			body := buildDiagram(step.Loop.Body, nil, id+"_")
			node.Loop = &body
		}
		graph.Nodes = append(graph.Nodes, node)
	}
	for _, step := range steps {
		for _, dependency := range []struct {
			refs []string
			join string
		}{{step.After, "all"}, {step.AfterAny, "any"}} {
			for _, from := range dependency.refs {
				if id, ok := ids[from]; ok {
					graph.Edges = append(graph.Edges, diagramEdge{id, ids[step.ID], dependency.join, switchEdge(byRef[from], step)})
				}
			}
		}
	}
	return graph
}

// Encode all syntax punctuation as Mermaid entities. Labels are data and may
// contain authored branch values, including newlines or Mermaid directives.
func mermaidLabel(label string) string {
	var out strings.Builder
	for _, c := range label {
		switch {
		case unicode.IsLetter(c), unicode.IsNumber(c), c == ' ', c == '-', c == '_':
			out.WriteRune(c)
		case unicode.IsControl(c):
			out.WriteByte(' ')
		default:
			fmt.Fprintf(&out, "#%d;", c)
		}
	}
	return out.String()
}

func writeMermaidGraph(out *strings.Builder, graph workflowDiagram) {
	for _, node := range graph.Nodes {
		label := node.Ref + " · " + node.Type
		if node.Status != "" {
			label += " · " + node.Status
		}
		if node.Children > 0 {
			label += fmt.Sprintf(" · %d execuções filhas", node.Children)
		}
		shape := "[\"%s\"]"
		if node.Type == "SWITCH" {
			shape = "{\"%s\"}"
		}
		out.WriteString("  " + node.ID)
		fmt.Fprintf(out, shape, mermaidLabel(label))
		out.WriteByte('\n')
		if node.Loop != nil && len(node.Loop.Nodes) > 0 {
			fmt.Fprintf(out, "  subgraph %s_loop[\"Corpo do loop\"]\n", node.ID)
			writeMermaidGraph(out, *node.Loop)
			out.WriteString("  end\n")
			fmt.Fprintf(out, "  %s -.-> %s_loop\n", node.ID, node.ID)
		}
	}
	for _, edge := range graph.Edges {
		line := "-->"
		if edge.Join == "any" {
			line = "-.->"
		}
		if edge.Label != "" {
			line += "|\"" + mermaidLabel(edge.Label) + "\"|"
		}
		fmt.Fprintf(out, "  %s %s %s\n", edge.From, line, edge.To)
	}
}

func respondMermaid(w http.ResponseWriter, r *http.Request, graph workflowDiagram) error {
	direction := r.URL.Query().Get("direction")
	if direction == "" {
		direction = "TD"
	}
	if direction != "TD" && direction != "LR" {
		return problem(400, "direction precisa ser TD ou LR")
	}
	var out strings.Builder
	out.WriteString("flowchart " + direction + "\n")
	writeMermaidGraph(&out, graph)
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("Cache-Control", "private, no-store")
	_, err := w.Write([]byte(out.String()))
	return err
}

func (a *api) diagramRun(ctx context.Context, id string, actor principal) (*Run, error) {
	var run *Run
	var err error
	if a.store.pg != nil {
		run, err = a.store.postgresRun(ctx, id)
	} else {
		a.store.mu.Lock()
		if value := a.store.state.Runs[id]; value != nil {
			run = runForConsole(value)
		}
		a.store.mu.Unlock()
	}
	if err != nil {
		return nil, err
	}
	if run == nil || !actor.allowsWorkflow(run.Definition.Name) {
		return nil, problem(404, "execução não encontrada")
	}
	return run, nil
}

func (a *api) definitionMermaid(w http.ResponseWriter, r *http.Request) error {
	v, err := version(r)
	if err != nil {
		return err
	}
	name := r.PathValue("name")
	var def Definition
	var found bool
	_, err = a.store.readActive(func(s *State) any {
		def, found = s.definition(name, v, true)
		return nil
	})
	if err != nil {
		return err
	}
	if !found || !authenticatedPrincipal(r).allowsWorkflow(name) {
		return problem(404, "definição não encontrada")
	}
	return respondMermaid(w, r, buildDiagram(def.Steps, nil, ""))
}

func (a *api) diagram(w http.ResponseWriter, r *http.Request) error {
	run, err := a.diagramRun(r.Context(), r.PathValue("id"), authenticatedPrincipal(r))
	if err != nil {
		return err
	}
	graph := buildDiagram(run.Definition.Steps, run.Tasks, "")
	if strings.HasSuffix(r.URL.Path, "/mermaid") {
		return respondMermaid(w, r, graph)
	}
	respond(w, 200, graph)
	return nil
}
