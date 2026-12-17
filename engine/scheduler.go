package main

import (
	"sort"
	"time"
)

const enginePassBudget = 250 * time.Millisecond
const schedulerTickBudget = 750 * time.Millisecond

func (s *State) nextActiveRun(run *Run, now time.Time) bool {
	if run.Status != "RUNNING" {
		return false
	}
	if !run.InputChecked || run.timedOut(now) {
		return true
	}
	pending := false
	for i := range run.Definition.Steps {
		step := &run.Definition.Steps[i]
		task := last(run, step.ID)
		if task == nil {
			pending = true
			if readyToStart(run, step) {
				return true
			}
			continue
		}
		if final(task.Status) {
			if ((task.Status == "FAILED" || task.Status == "TIMED_OUT") && !step.Optional) ||
				(step.Type == "TERMINATE" && task.Status == "COMPLETED") {
				return true
			}
			continue
		}
		pending = true
		if step.totalExpired(run, now) || (task.Deadline != nil && !now.Before(*task.Deadline)) ||
			(task.LeaseUntil != nil && !now.Before(*task.LeaseUntil)) {
			return true
		}
		if task.Status == "QUEUED" {
			if task.Ready.After(now) {
				continue
			}
			if step.Type == "DYNAMIC" && !validName.MatchString(task.Queue) {
				return true
			}
			if externalWorkerTask(task.Type) {
				if task.Started == nil && step.PollTimeout > 0 && !now.Before(task.Ready.Add(time.Duration(step.PollTimeout)*time.Second)) {
					return true
				}
				continue
			}
			if !internalWorkerTask(task.Type) {
				return true
			}
		}
		if task.Status != "WAITING" {
			continue
		}
		switch step.Type {
		case "WAIT":
			if task.Started != nil && !now.Before(waitReady(task, *step)) {
				return true
			}
		case "SUB_WORKFLOW":
			if child := s.Runs[task.Child]; child == nil || final(child.Status) {
				return true
			}
		case "DO_WHILE":
			if len(task.Children) == 0 {
				return true
			}
			if child := s.Runs[task.Children[len(task.Children)-1]]; child == nil || final(child.Status) {
				return true
			}
		case "FORK_JOIN_DYNAMIC":
			settled := true
			for _, id := range task.Children {
				child := s.Runs[id]
				if child == nil || child.Status == "FAILED" || child.Status == "TIMED_OUT" || child.Status == "CANCELED" {
					return true
				}
				if !final(child.Status) {
					settled = false
				}
			}
			if settled {
				return true
			}
		case "EVENT":
			if s.matchingEvent(run, task, *step).ID != "" {
				return true
			}
		}
	}
	return !pending
}

func (s *State) matchingEvent(run *Run, task *Task, step Step) Event {
	var match Event
	for _, event := range s.Events {
		if event.Name != step.Event || event.Correlation != run.Correlation || event.Created.Before(task.Created) {
			continue
		}
		if match.ID == "" || event.Created.Before(match.Created) || (event.Created.Equal(match.Created) && event.ID < match.ID) {
			match = event
		}
	}
	return match
}

func (s *State) tick(now time.Time) {
	end := time.Now().Add(schedulerTickBudget)
	s.tickSchedules(now)
	eligible := s.queuedAdmissions()
	for _, run := range s.Runs {
		if s.nextActiveRun(run, now) {
			eligible = append(eligible, run)
		}
	}
	sort.Slice(eligible, func(i, j int) bool {
		a, b := eligible[i], eligible[j]
		aAt, bAt := a.Updated, b.Updated
		if a.Status == "QUEUED" {
			aAt = a.Created
		}
		if b.Status == "QUEUED" {
			bAt = b.Created
		}
		if !aAt.Equal(bAt) {
			return aAt.Before(bAt)
		}
		if a.Status == "QUEUED" && b.Status == "QUEUED" {
			if a.Definition.Name != b.Definition.Name {
				return a.Definition.Name < b.Definition.Name
			}
			return a.AdmissionOrder < b.AdmissionOrder
		}
		if a.Status != b.Status {
			return a.Status < b.Status
		}
		return a.ID < b.ID
	})
	for i, run := range eligible {
		if i > 0 && time.Now().After(end) {
			break
		}
		s.advance(run, now)
	}
}

func (s *State) schedulerDue(now time.Time) bool {
	for _, schedule := range s.Schedules {
		if schedule.Enabled && schedule.Next != nil && !schedule.Next.After(now) {
			return true
		}
	}
	for _, run := range s.Runs {
		if s.nextActiveRun(run, now) {
			return true
		}
	}
	return s.hasAdmissionCapacity()
}

func (store *Store) tickIfDue(now time.Time) error {
	runnable, err := store.readExecution(func(s *State) any { return s.schedulerDue(now) })
	if err != nil || string(runnable) != "true" {
		return err
	}
	// A tick appends new schedule slots, but never reads past slots or worker presence.
	return store.updateExecution(func(s *State) error { s.tick(now); return nil })
}
