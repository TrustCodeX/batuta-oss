package main

import (
	"context"
	"encoding/json"
	"net/http"
	"sort"
	"strings"
)

// The catalog is a read model. It never changes the environment or the
// version selected by a versionless start.
type catalogQuery struct {
	project, env, text string
	archived           bool
	offset, limit      int
}

type catalogRow struct {
	Name    string `json:"name"`
	Project string `json:"project"`
	// Active rows include the latest version in every environment, including
	// unclassified versions that can coexist with explicitly promoted ones.
	Versions map[string]int `json:"versions,omitempty"`
	// The archive is paged by version so bulk selection is always bounded.
	Version     int    `json:"version,omitempty"`
	Environment string `json:"environment,omitempty"`
}

func (a *api) workflowCatalog(w http.ResponseWriter, r *http.Request) error {
	offset, limit, err := readViewPage(r)
	if err != nil {
		return err
	}
	params := r.URL.Query()
	q := catalogQuery{project: params.Get("project"), env: params.Get("environment"), text: strings.TrimSpace(params.Get("q")), offset: offset, limit: limit}
	if q.project != "" && q.project != "-" && !validName.MatchString(q.project) ||
		q.env != "legacy" && !validEnvironment(q.env) || len(q.text) > 512 || strings.ContainsRune(q.text, 0) {
		return problem(400, "filtro de catálogo inválido")
	}
	switch params.Get("archived") {
	case "", "false":
	case "true":
		q.archived = true
	default:
		return problem(400, "archived deve ser true ou false")
	}
	if pg := a.store.pg; pg != nil {
		ctx, cancel := context.WithTimeout(r.Context(), storageTimeout)
		defer cancel()
		var result json.RawMessage
		err := pg.db.QueryRowContext(ctx, q.sql(), q.project, q.env, q.text, q.archived, q.limit, q.offset).Scan(&result)
		return showState(w, result, err)
	}
	return a.showActive(w, func(s *State) any { return q.page(s) })
}

func (q catalogQuery) page(s *State) Object {
	items := []catalogRow{}
	needle := strings.ToLower(q.text)
	contains := func(v string) bool { return strings.Contains(strings.ToLower(v), needle) }
	for name, defs := range s.Definitions {
		project := s.WorkflowProjects[name]
		if q.project == "-" && project != "" || q.project != "" && q.project != "-" && project != q.project {
			continue
		}
		common := contains(name) || contains(project) || contains(s.Projects[project].Name)
		row := catalogRow{Name: name, Project: project}
		matched := false
		for _, d := range defs {
			if q.archived != d.Archived {
				continue
			}
			env := d.Environment
			if env == "" {
				env = "legacy"
			}
			match := (q.env == "" || q.env == env) && (common || contains(d.Description))
			if q.archived {
				if match {
					items = append(items, catalogRow{Name: name, Project: project, Version: d.Version, Environment: env})
				}
				continue
			}
			matched = matched || match
			if row.Versions == nil {
				row.Versions = map[string]int{}
			}
			row.Versions[env] = max(row.Versions[env], d.Version)
		}
		if matched {
			items = append(items, row)
		}
	}
	sort.Slice(items, func(i, j int) bool {
		if items[i].Name == items[j].Name {
			return items[i].Version > items[j].Version
		}
		return items[i].Name < items[j].Name
	})
	return viewPage(items, q.offset, q.limit)
}

// Filter and count in one snapshot. Only a page of names and version
// numbers crosses the database boundary. Never load the scheduler state.
func (q catalogQuery) sql() string {
	const defs = `WITH candidates AS (
 SELECT d.record_key COLLATE "C" AS name,coalesce(m.payload#>>'{}','') AS project,d.payload,
  ($3='' OR strpos(lower(d.record_key),lower($3))>0
   OR strpos(lower(m.payload#>>'{}'),lower($3))>0
   OR m.payload#>>'{}' IN (SELECT record_key FROM batuta_record WHERE bucket='projects' AND strpos(lower(payload->>'name'),lower($3))>0)) AS found
 FROM batuta_record d LEFT JOIN batuta_record m ON m.bucket='workflowProjects' AND m.record_key=d.record_key
 WHERE d.bucket='definitions' AND ($1='' OR ($1='-' AND m.record_key IS NULL) OR m.payload#>>'{}'=$1)
 ), matched AS MATERIALIZED (`
	const env = `coalesce(nullif(v.value->>'environment',''),'legacy')`
	const filter = `coalesce((v.value->>'archived')::boolean,false)=$4
 AND ($2='' OR ` + env + `=$2) AND (found OR strpos(lower(v.value->>'description'),lower($3))>0)`
	// Find only matching keys before expanding the latest versions for this page.
	matches := `SELECT name,project FROM candidates WHERE EXISTS (
  SELECT 1 FROM jsonb_each(payload) v WHERE ` + filter + `)`
	page := `SELECT name,project,(SELECT json_object_agg(environment,latest) FROM (
   SELECT ` + env + ` AS environment,max(v.key::int) AS latest
   FROM batuta_record d CROSS JOIN LATERAL jsonb_each(d.payload) v
   WHERE d.bucket='definitions' AND d.record_key=keys.name COLLATE "default"
    AND NOT coalesce((v.value->>'archived')::boolean,false) GROUP BY 1
  ) grouped) AS versions FROM (SELECT name,project FROM matched ORDER BY name LIMIT $5 OFFSET $6) keys`
	if q.archived {
		matches = `SELECT name,project,` + env + ` AS environment,v.key::int AS version
   FROM candidates CROSS JOIN LATERAL jsonb_each(payload) v WHERE ` + filter
		page = `SELECT * FROM matched ORDER BY name,version DESC LIMIT $5 OFFSET $6`
	}
	return defs + matches + `)
 SELECT json_build_object('total',(SELECT count(*) FROM matched),'offset',$6::bigint,'limit',$5::integer,
 'items',coalesce((SELECT json_agg(page) FROM (` + page + `) page),'[]'))`
}

type projectSummary struct {
	Project
	Count    int  `json:"count"`
	Selected bool `json:"selected,omitempty"`
}

// Project pickers need counts and optionally one association, never the
// complete list of workflow names for each project.
func (a *api) projectSummaries(w http.ResponseWriter, r *http.Request) error {
	name := r.URL.Query().Get("workflow")
	if name != "" && !validName.MatchString(name) {
		return problem(400, "workflow inválido")
	}
	items := []projectSummary{}
	if pg := a.store.pg; pg != nil {
		ctx, cancel := context.WithTimeout(r.Context(), storageTimeout)
		defer cancel()
		rows, err := pg.db.QueryContext(ctx, `SELECT p.payload,coalesce(m.n,0),coalesce(m.selected,false)
  FROM batuta_record p LEFT JOIN (
   SELECT payload#>>'{}' AS id,count(*) AS n,bool_or(record_key=$1) AS selected
   FROM batuta_record WHERE bucket='workflowProjects' GROUP BY 1
  ) m ON m.id=p.record_key WHERE p.bucket='projects' ORDER BY p.record_key COLLATE "C"`, name)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var raw []byte
			var item projectSummary
			if err := rows.Scan(&raw, &item.Count, &item.Selected); err != nil {
				return err
			}
			if err := json.Unmarshal(raw, &item.Project); err != nil {
				return err
			}
			items = append(items, item)
		}
		if err := rows.Err(); err != nil {
			return err
		}
	} else {
		return a.showActive(w, func(s *State) any {
			counts := map[string]int{}
			for _, id := range s.WorkflowProjects {
				counts[id]++
			}
			for _, p := range s.Projects {
				items = append(items, projectSummary{p, counts[p.ID], s.WorkflowProjects[name] == p.ID})
			}
			sort.Slice(items, func(i, j int) bool { return items[i].ID < items[j].ID })
			return items
		})
	}
	respond(w, 200, items)
	return nil
}
