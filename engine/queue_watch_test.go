package main

import (
	"context"
	"testing"
	"time"
)

func TestQueueWatchesNotifyOnlyEligibleQueuesAndReleasedSlots(t *testing.T) {
	store, err := openStore("")
	if err != nil {
		t.Fatal(err)
	}
	h := &api{store, testAdmin, testWorker}
	stock, mail := store.watchQueue("stock@west"), store.watchQueue("mail")
	defer store.releaseQueueWatch("stock@west", stock)
	defer store.releaseQueueWatch("mail", mail)
	stockSignal, mailSignal := store.queueChange(stock), store.queueChange(mail)
	assertWake := func(signal <-chan struct{}, want bool) {
		t.Helper()
		select {
		case <-signal:
			if !want {
				t.Fatal("an unrelated state change woke the queue")
			}
		default:
			if want {
				t.Fatal("eligible work did not wake the queue")
			}
		}
	}
	if _, err := h.waitForClaims(context.Background(), "mail", "", "registration", 1, false, 0); err != nil {
		t.Fatal(err)
	}
	assertWake(stockSignal, false)
	assertWake(mailSignal, false)
	if err := store.update(func(s *State) error {
		now := time.Now().UTC()
		run := s.start(Definition{Name: "warehouse", Version: 1, Steps: []Step{{ID: "reserve", Type: "WORKER", Queue: "stock", Domain: "west"}}}, nil, "", "", "", now)
		s.advance(run, now)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	assertWake(stockSignal, true)
	assertWake(mailSignal, false)
	stockSignal = store.queueChange(stock)
	claims, err := h.waitForClaims(context.Background(), "stock", "west", "processor", 1, false, 0)
	if err != nil || len(claims) != 1 {
		t.Fatalf("queued task could not be claimed: %v", err)
	}
	assertWake(stockSignal, false)
	if err := h.settleTask(context.Background(), claims[0].Task.ID, "complete", taskUpdate{Lease: claims[0].Task.Lease}); err != nil {
		t.Fatal(err)
	}
	assertWake(stockSignal, true)
	assertWake(mailSignal, false)

	now := time.Now().UTC()
	s := emptyState()
	run := s.start(Definition{Name: "delayed", Version: 1, Steps: []Step{{ID: "wait", Type: "WORKER", Queue: "stock", StartDelay: 5}}}, nil, "", "", "", now)
	s.advance(run, now)
	work, wake := s.pollBatch("stock", "", "worker", 1, false, false, now)
	if len(work) != 0 || !wake.Equal(now.Add(5*time.Second)) {
		t.Fatalf("delayed work reported wrong readiness %v", wake)
	}
}
