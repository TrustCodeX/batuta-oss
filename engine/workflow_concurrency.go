package main

import (
	"net/http"
	"sort"
	"time"
)

const maxWorkflowConcurrency = 10000
const maxAdmissionsPerTick = 100

type workflowConcurrency struct {
	Limit    int    `json:"limit"`
	Sequence uint64 `json:"sequence"`
}

type concurrencyView struct {
	Workflow string `json:"workflow"`
	Limit    int    `json:"limit"`
	Active   int    `json:"active"`
	Queued   int    `json:"queued"`
}

func (r *Run) timedOut(now time.Time) bool {
	started := r.Created
	if r.Admitted != nil {
		started = *r.Admitted
	}
	return r.Definition.Timeout > 0 && !now.Before(started.Add(time.Duration(r.Definition.Timeout)*time.Second))
}

func (r *Run) admit(now time.Time) {
	r.Status, r.Admitted = "RUNNING", &now
	r.note(now, "Execução iniciada")
}

func (r *Run) concurrencyKey() string {
	if env := integrationEnvironment(r.Definition.Environment); env != production {
		return r.Definition.Name + "@" + env
	}
	return r.Definition.Name
}

func occupiesWorkflowSlot(run *Run) bool {
	return run.Parent == "" && (run.Status == "RUNNING" || run.Status == "PAUSED")
}

// admitRun keeps direct starts responsive without letting a new request
// overtake an older run already waiting for the same workflow.
func (s *State) admitRun(run *Run, now time.Time) {
	name := run.Definition.Name
	limit := s.WorkflowConcurrency[name].Limit
	active := 0
	for _, other := range s.Runs {
		if other.concurrencyKey() != run.concurrencyKey() {
			continue
		}
		if other.Status == "QUEUED" && other.AdmissionOrder < run.AdmissionOrder {
			return
		}
		if limit > 0 && occupiesWorkflowSlot(other) {
			active++
			if active >= limit {
				return
			}
		}
	}
	run.admit(now)
}

func (s *State) admissionQueue() ([]*Run, map[string]int) {
	if len(s.WorkflowConcurrency) == 0 {
		return nil, nil
	}
	active := make(map[string]int, len(s.WorkflowConcurrency))
	var queued []*Run
	for _, run := range s.Runs {
		if occupiesWorkflowSlot(run) {
			if s.WorkflowConcurrency[run.Definition.Name].Limit > 0 {
				active[run.concurrencyKey()]++
			}
		} else if run.Status == "QUEUED" {
			queued = append(queued, run)
		}
	}
	return queued, active
}

func (s *State) hasAdmissionCapacity() bool {
	queued, active := s.admissionQueue()
	for _, run := range queued {
		name := run.Definition.Name
		if limit := s.WorkflowConcurrency[name].Limit; limit == 0 || active[run.concurrencyKey()] < limit {
			return true
		}
	}
	return false
}

func (s *State) queuedAdmissions() []*Run {
	queued, active := s.admissionQueue()
	sort.Slice(queued, func(i, j int) bool {
		a, b := queued[i], queued[j]
		if a.Definition.Name != b.Definition.Name {
			return a.Definition.Name < b.Definition.Name
		}
		return a.AdmissionOrder < b.AdmissionOrder
	})
	// Select only the admissible prefix of each workflow, then admit globally
	// by enqueue time so a single backlog cannot monopolize the scheduler.
	ready := queued[:0]
	for _, run := range queued {
		name := run.Definition.Name
		if limit := s.WorkflowConcurrency[name].Limit; limit == 0 || active[run.concurrencyKey()] < limit {
			ready = append(ready, run)
			active[run.concurrencyKey()]++
		}
	}
	sort.SliceStable(ready, func(i, j int) bool {
		return ready[i].Created.Before(ready[j].Created)
	})
	return ready[:min(len(ready), maxAdmissionsPerTick)]
}

func (s *State) workflowConcurrencyView(name string) concurrencyView {
	view := concurrencyView{Workflow: name, Limit: s.WorkflowConcurrency[name].Limit}
	for _, run := range s.Runs {
		if run.Definition.Name != name {
			continue
		}
		if occupiesWorkflowSlot(run) {
			view.Active++
		} else if run.Status == "QUEUED" {
			view.Queued++
		}
	}
	return view
}

func (a *api) getWorkflowConcurrency(w http.ResponseWriter, r *http.Request) error {
	name := r.PathValue("name")
	if pg := a.store.pg; pg != nil {
		value, err := pg.catalogConcurrency(r.Context(), name)
		if err != nil {
			return err
		}
		respond(w, 200, value)
		return nil
	}
	return a.showActive(w, func(s *State) any {
		if len(s.Definitions[name]) == 0 {
			return nil
		}
		return s.workflowConcurrencyView(name)
	})
}

func (a *api) putWorkflowConcurrency(w http.ResponseWriter, r *http.Request) error {
	var request struct {
		ConfirmProductionVersion int  `json:"confirmProductionVersion,omitempty"`
		Limit                    *int `json:"limit"`
	}
	if err := decode(w, r, &request); err != nil {
		return err
	}
	if request.Limit == nil || *request.Limit < 0 || *request.Limit > maxWorkflowConcurrency {
		return problem(400, "informe limit entre 0 e 10000")
	}
	name := r.PathValue("name")
	var view concurrencyView
	err := a.store.updateActive(func(s *State) error {
		if len(s.Definitions[name]) == 0 {
			return problem(404, "workflow não encontrado")
		}
		if s.productionVersion(name) != request.ConfirmProductionVersion {
			return problem(409, "confirme a versão atual de produção para alterar a concorrência")
		}
		policy := s.WorkflowConcurrency[name]
		if policy.Limit != *request.Limit {
			if s.WorkflowConcurrency == nil {
				s.WorkflowConcurrency = map[string]workflowConcurrency{}
			}
			policy.Limit = *request.Limit
			s.WorkflowConcurrency[name] = policy
			s.audit(authenticatedPrincipal(r), "workflow.concurrency.update", "workflow", name, "")
		}
		view = s.workflowConcurrencyView(name)
		return nil
	})
	if err != nil {
		return err
	}
	respond(w, 200, view)
	return nil
}
