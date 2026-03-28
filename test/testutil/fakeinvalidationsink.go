package testutil

import (
	"sync"

	"github.com/hjames9/kubemount/internal/cache"
)

// FakeInvalidationSink captures cache.InvalidationCallback calls. Register
// its Handle method as an invalidation callback and then inspect Keys to
// assert which resources triggered invalidation.
type FakeInvalidationSink struct {
	mu   sync.Mutex
	Keys []cache.ResourceKey
}

// Handle implements cache.InvalidationCallback.
func (s *FakeInvalidationSink) Handle(key cache.ResourceKey) {
	s.mu.Lock()
	s.Keys = append(s.Keys, key)
	s.mu.Unlock()
}

// Count returns the number of invalidation calls received.
func (s *FakeInvalidationSink) Count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.Keys)
}

// Reset clears all recorded keys.
func (s *FakeInvalidationSink) Reset() {
	s.mu.Lock()
	s.Keys = s.Keys[:0]
	s.mu.Unlock()
}
