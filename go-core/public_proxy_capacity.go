package main

import (
	"context"
	"sync"
	"time"

	"github.com/newnoa/newnoa-maas/go-server/network/admission"
)

const publicProxyReadTimeout = 5 * time.Minute

type publicProxyCapacity struct {
	mu      sync.Mutex
	active  int
	changed chan struct{}
	waiting chan struct{}
	uploads admission.Budget
}

func newPublicProxyCapacity() *publicProxyCapacity {
	return &publicProxyCapacity{changed: make(chan struct{}), waiting: make(chan struct{}, 1000)}
}

// Keep upload and retained-body bounds while waiting on capacity without reading the body.
func (c *publicProxyCapacity) acquireUpload(ctx context.Context, remote string, bytes int64, wait bool) func() {
	if ctx.Err() != nil {
		return nil
	}
	release, changed := c.tryAcquire(remote, bytes, true)
	if release != nil || !wait {
		return release
	}
	select {
	case c.waiting <- struct{}{}:
		defer func() { <-c.waiting }()
	default:
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, publicProxyReadTimeout-5*time.Second)
	defer cancel()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-changed:
		}
		if ctx.Err() != nil {
			return nil
		}
		release, changed = c.tryAcquire(remote, bytes, true)
		if release != nil {
			return release
		}
	}
}

func (c *publicProxyCapacity) tryAcquire(remote string, bytes int64, upload bool) (func(), <-chan struct{}) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.active >= 128 {
		return nil, c.changed
	}
	var releaseUpload func()
	if upload {
		releaseUpload = c.uploads.Reserve(remote, bytes)
		if releaseUpload == nil {
			return nil, c.changed
		}
	}
	c.active++
	return func() {
		c.mu.Lock()
		defer c.mu.Unlock()
		if releaseUpload != nil {
			releaseUpload()
		}
		c.active--
		close(c.changed)
		c.changed = make(chan struct{})
	}, nil
}
