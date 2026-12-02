package main

import (
	"context"
	"testing"
	"testing/synctest"
	"time"
)

func TestPublicProxyCapacityQueues1000RequestsAndReleasesCanceledWaiters(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		capacity := newPublicProxyCapacity()
		const remote = "203.0.113.8:0"
		var active []func()
		for i := 0; i < 16; i++ {
			release := capacity.acquireUpload(t.Context(), remote, 1, true)
			if release == nil {
				t.Fatalf("reservation %d failed below capacity", i)
			}
			active = append(active, release)
		}

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		canceled := make(chan func(), 1)
		go func() { canceled <- capacity.acquireUpload(ctx, remote, 1, true) }()
		synctest.Wait()
		if len(capacity.waiting) != 1 {
			t.Fatal("request did not wait at capacity")
		}
		cancel()
		if release := <-canceled; release != nil {
			release()
			t.Fatal("canceled request received a reservation")
		}
		if len(capacity.waiting) != 0 {
			t.Fatal("canceled request retained a wait slot")
		}

		const requests = 1000
		done := make(chan bool, requests)
		for i := 0; i < requests; i++ {
			go func() {
				release := capacity.acquireUpload(t.Context(), remote, 1, true)
				if release != nil {
					release()
				}
				done <- release != nil
			}()
		}
		synctest.Wait()
		if len(capacity.waiting) != requests || len(done) != 0 {
			t.Errorf("expected %d waiting, got %d waiting and %d completed", requests, len(capacity.waiting), len(done))
		}
		if release := capacity.acquireUpload(t.Context(), remote, 1, true); release != nil {
			release()
			t.Error("request was accepted beyond the waiting limit")
		}
		for _, release := range active {
			release()
		}
		for i := 0; i < requests; i++ {
			if !<-done {
				t.Errorf("queued request %d failed after capacity opened", i)
			}
		}
		if capacity.active != 0 || len(capacity.waiting) != 0 {
			t.Fatal("completed requests retained capacity")
		}
	})
}

func TestPublicProxyCapacityRespectsDeadlinesAndActiveLimits(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		capacity := newPublicProxyCapacity()
		const remote = "203.0.113.8:0"
		var active []func()
		for i := 0; i < 128; i++ {
			release, _ := capacity.tryAcquire("", 0, false)
			if release == nil {
				t.Fatalf("metadata slot %d failed below capacity", i)
			}
			active = append(active, release)
		}
		if release := capacity.acquireUpload(t.Context(), remote, 1, false); release != nil {
			release()
			t.Fatal("nonwaiting request exceeded the active limit")
		}

		result := make(chan func(), 1)
		go func() { result <- capacity.acquireUpload(t.Context(), remote, 1, true) }()
		synctest.Wait()
		if len(capacity.waiting) != 1 {
			t.Fatal("request did not wait for an active slot")
		}
		time.Sleep(publicProxyReadTimeout)
		if release := <-result; release != nil {
			release()
			t.Fatal("expired request received a reservation")
		}
		if len(capacity.waiting) != 0 {
			t.Fatal("expired request retained a wait slot")
		}
		for _, release := range active {
			release()
		}
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		if release := capacity.acquireUpload(ctx, remote, 1, true); release != nil {
			release()
			t.Fatal("canceled request received a free reservation")
		}
	})
}
