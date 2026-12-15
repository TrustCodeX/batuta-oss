package main

type queueWatch struct {
	signal   chan struct{}
	users    int
	claimers int
}

func (s *Store) watchQueue(key string) *queueWatch {
	s.watchMu.Lock()
	defer s.watchMu.Unlock()
	if s.queueWatches == nil {
		s.queueWatches = map[string]*queueWatch{}
	}
	watch := s.queueWatches[key]
	if watch == nil {
		watch = &queueWatch{signal: make(chan struct{})}
		s.queueWatches[key] = watch
	}
	watch.users++
	return watch
}

func (s *Store) releaseQueueWatch(key string, watch *queueWatch) {
	s.watchMu.Lock()
	defer s.watchMu.Unlock()
	watch.users--
	if watch.users == 0 {
		delete(s.queueWatches, key)
	}
}

func (s *Store) queueChange(watch *queueWatch) <-chan struct{} {
	if watch == nil {
		return nil
	}
	s.watchMu.Lock()
	defer s.watchMu.Unlock()
	return watch.signal
}

// Limit competing transactions when one queue wakes many pending requests.
// Polls without a wait window still go directly to the row locks.
func (s *Store) permitQueueClaim(watch *queueWatch) bool {
	if watch == nil {
		return true
	}
	s.watchMu.Lock()
	defer s.watchMu.Unlock()
	if watch.claimers == 1 {
		return false
	}
	watch.claimers++
	return true
}

func (s *Store) releaseQueueClaim(watch *queueWatch) {
	if watch == nil {
		return
	}
	s.watchMu.Lock()
	defer s.watchMu.Unlock()
	watch.claimers--
}

// notifyQueues runs after the state commit with Store.mu held. A poller's
// presence update does not wake other pollers. Newly eligible work and released
// worker slots wake only the queues that might now return a task.
func (s *Store) notifyQueues(previous, next State) {
	s.watchMu.Lock()
	defer s.watchMu.Unlock()
	if len(s.queueWatches) == 0 {
		return
	}
	changed := map[*queueWatch]bool{}
	for key, watch := range s.queueWatches {
		if _, pausedBefore := previous.PausedQueues[key]; pausedBefore {
			if _, pausedNow := next.PausedQueues[key]; !pausedNow {
				changed[watch] = true
			}
		}
	}
	add := func(task *Task) {
		if !externalWorkerTask(task.Type) {
			return
		}
		key := queueKey(task.Queue, task.Domain)
		if _, paused := next.PausedQueues[key]; paused {
			return
		}
		if watch := s.queueWatches[key]; watch != nil {
			changed[watch] = true
		}
	}
	for id, run := range next.Runs {
		before := previous.Runs[id]
		if before != nil && before.Updated.Equal(run.Updated) {
			continue
		}
		activated := before == nil || before.Status != "RUNNING"
		for ref, attempts := range run.Tasks {
			if len(attempts) == 0 {
				continue
			}
			after := attempts[len(attempts)-1]
			var prior *Task
			if before != nil {
				prior = last(before, ref)
			}
			if run.Status == "RUNNING" && after.Status == "QUEUED" &&
				(activated || prior == nil || prior.ID != after.ID || prior.Status != "QUEUED" || !prior.Ready.Equal(after.Ready)) {
				add(after)
			}
			if prior != nil && prior.Status == "RUNNING" && (after.ID != prior.ID || after.Status != "RUNNING") {
				add(prior)
			}
		}
	}
	// Closed runs leave the active PostgreSQL snapshot. Their running attempts
	// can have occupied a queue slot, just like an explicit terminal transition.
	for id, before := range previous.Runs {
		if next.Runs[id] != nil {
			continue
		}
		for ref := range before.Tasks {
			if task := last(before, ref); task != nil && task.Status == "RUNNING" {
				add(task)
			}
		}
	}
	for watch := range changed {
		close(watch.signal)
		watch.signal = make(chan struct{})
	}
}
