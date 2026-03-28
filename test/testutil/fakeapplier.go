// Package testutil provides fake implementations of internal interfaces for
// use in unit tests.
package testutil

import (
	"context"
	"sync"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/hjames9/kubemount/internal/k8s"
)

// ApplyCall records a single call to FakeApplier.Apply.
type ApplyCall struct {
	GVR       schema.GroupVersionResource
	Namespace string
	Obj       *unstructured.Unstructured
	Opts      k8s.ApplyOptions
}

// DeleteCall records a single call to FakeApplier.Delete.
type DeleteCall struct {
	GVR       schema.GroupVersionResource
	Namespace string
	Name      string
}

// FakeApplier is a test double for k8s.Applier. Callers can inject errors for
// both the dry-run and real apply phases independently.
type FakeApplier struct {
	mu sync.Mutex

	// ApplyCalls accumulates all calls to Apply in order.
	ApplyCalls []ApplyCall
	// DeleteCalls accumulates all calls to Delete in order.
	DeleteCalls []DeleteCall

	// DryRunErr is returned when opts.DryRun == true.
	DryRunErr error
	// ApplyErr is returned when opts.DryRun == false.
	ApplyErr error
	// DeleteErr is returned by Delete.
	DeleteErr error

	// ApplyResult is the object returned on a successful real apply. If nil,
	// the input object is returned unchanged.
	ApplyResult *unstructured.Unstructured
}

var _ k8s.Applier = (*FakeApplier)(nil)

// Apply records the call, injects the configured error or returns ApplyResult.
func (f *FakeApplier) Apply(
	_ context.Context,
	gvr schema.GroupVersionResource,
	namespace string,
	obj *unstructured.Unstructured,
	opts k8s.ApplyOptions,
) (*unstructured.Unstructured, error) {
	f.mu.Lock()
	f.ApplyCalls = append(f.ApplyCalls, ApplyCall{
		GVR:       gvr,
		Namespace: namespace,
		Obj:       obj.DeepCopy(), // snapshot to avoid races on the caller's object
		Opts:      opts,
	})
	dryRunErr := f.DryRunErr
	applyErr := f.ApplyErr
	applyResult := f.ApplyResult
	f.mu.Unlock()

	if opts.DryRun {
		if dryRunErr != nil {
			return nil, dryRunErr
		}
		return obj, nil
	}
	if applyErr != nil {
		return nil, applyErr
	}
	if applyResult != nil {
		return applyResult, nil
	}
	return obj, nil
}

// Delete records the call and returns the configured error.
func (f *FakeApplier) Delete(
	_ context.Context,
	gvr schema.GroupVersionResource,
	namespace, name string,
) error {
	f.mu.Lock()
	f.DeleteCalls = append(f.DeleteCalls, DeleteCall{
		GVR:       gvr,
		Namespace: namespace,
		Name:      name,
	})
	err := f.DeleteErr
	f.mu.Unlock()
	return err
}

// DryRunCallCount returns the number of Apply calls made with DryRun=true.
func (f *FakeApplier) DryRunCallCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	count := 0
	for _, c := range f.ApplyCalls {
		if c.Opts.DryRun {
			count++
		}
	}
	return count
}

// RealApplyCallCount returns the number of Apply calls made with DryRun=false.
func (f *FakeApplier) RealApplyCallCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	count := 0
	for _, c := range f.ApplyCalls {
		if !c.Opts.DryRun {
			count++
		}
	}
	return count
}

// GetDeleteCalls returns a snapshot of all Delete calls recorded so far.
func (f *FakeApplier) GetDeleteCalls() []DeleteCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]DeleteCall, len(f.DeleteCalls))
	copy(out, f.DeleteCalls)
	return out
}

// LastApplyCall returns the most recent Apply call, or zero value if none.
func (f *FakeApplier) LastApplyCall() (ApplyCall, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.ApplyCalls) == 0 {
		return ApplyCall{}, false
	}
	return f.ApplyCalls[len(f.ApplyCalls)-1], true
}
