package discovery

import (
	"context"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	fakediscovery "k8s.io/client-go/discovery/fake"
	k8stesting "k8s.io/client-go/testing"
)

// newFakeManager builds a discoveryManager backed by a FakeDiscovery with the
// given APIResourceLists pre-populated. silentLogger and newStubManager are
// defined in collision_test.go (same package).
func newFakeManager(resources []*metav1.APIResourceList) *discoveryManager {
	fake := &fakediscovery.FakeDiscovery{
		Fake: &k8stesting.Fake{
			Resources: resources,
		},
	}
	return newStubManager(fake)
}

// deploymentResource returns a minimal APIResourceList describing deployments.
func deploymentResource() *metav1.APIResourceList {
	return &metav1.APIResourceList{
		GroupVersion: "apps/v1",
		APIResources: []metav1.APIResource{
			{
				Name:       "deployments",
				Kind:       "Deployment",
				Namespaced: true,
				Verbs:      metav1.Verbs{"get", "list", "watch", "create", "update", "delete"},
			},
			{Name: "deployments/status"},
			{Name: "deployments/scale"},
		},
	}
}

// ---------------------------------------------------------------------------
// runDiscovery — basic population
// ---------------------------------------------------------------------------

func TestRunDiscovery_PopulatesSnapshot(t *testing.T) {
	m := newFakeManager([]*metav1.APIResourceList{deploymentResource()})
	if err := m.runDiscovery(context.Background()); err != nil {
		t.Fatalf("runDiscovery: %v", err)
	}

	if len(m.snapshot) != 1 {
		t.Fatalf("snapshot len = %d, want 1", len(m.snapshot))
	}
	ri := m.snapshot[0]
	if ri.GVR.Resource != "deployments" {
		t.Errorf("GVR.Resource = %q, want %q", ri.GVR.Resource, "deployments")
	}
	if ri.Kind != "Deployment" {
		t.Errorf("Kind = %q, want %q", ri.Kind, "Deployment")
	}
	if !ri.Namespaced {
		t.Error("expected Namespaced=true")
	}
}

func TestRunDiscovery_PopulatesByGVR(t *testing.T) {
	m := newFakeManager([]*metav1.APIResourceList{deploymentResource()})
	if err := m.runDiscovery(context.Background()); err != nil {
		t.Fatalf("runDiscovery: %v", err)
	}

	gvr := schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: "deployments"}
	ri, ok := m.byGVR[gvr]
	if !ok {
		t.Fatal("expected deployments in byGVR map")
	}
	if ri.DirName != "deployments" {
		t.Errorf("DirName = %q, want %q", ri.DirName, "deployments")
	}
}

func TestRunDiscovery_PopulatesByDirName(t *testing.T) {
	m := newFakeManager([]*metav1.APIResourceList{deploymentResource()})
	if err := m.runDiscovery(context.Background()); err != nil {
		t.Fatalf("runDiscovery: %v", err)
	}

	ri, ok := m.byDir[dirKey{name: "deployments", namespaced: true}]
	if !ok {
		t.Fatal("expected deployments in byDir map")
	}
	if ri.GVR.Resource != "deployments" {
		t.Errorf("GVR.Resource = %q, want %q", ri.GVR.Resource, "deployments")
	}
}

// ---------------------------------------------------------------------------
// runDiscovery — sub-resource filtering
// ---------------------------------------------------------------------------

func TestRunDiscovery_SkipsSubResources(t *testing.T) {
	m := newFakeManager([]*metav1.APIResourceList{deploymentResource()})
	if err := m.runDiscovery(context.Background()); err != nil {
		t.Fatalf("runDiscovery: %v", err)
	}

	for _, ri := range m.snapshot {
		if ri.GVR.Resource == "deployments/status" || ri.GVR.Resource == "deployments/scale" {
			t.Errorf("sub-resource %q must not appear in snapshot", ri.GVR.Resource)
		}
	}
}

// ---------------------------------------------------------------------------
// runDiscovery — verb filtering
// ---------------------------------------------------------------------------

func TestRunDiscovery_SkipsResourcesWithoutListWatch(t *testing.T) {
	rl := &metav1.APIResourceList{
		GroupVersion: "v1",
		APIResources: []metav1.APIResource{
			// bindings only supports create; must be skipped.
			{Name: "bindings", Kind: "Binding", Namespaced: true, Verbs: metav1.Verbs{"create"}},
			// pods supports list+watch; must be included.
			{Name: "pods", Kind: "Pod", Namespaced: true, Verbs: metav1.Verbs{"get", "list", "watch"}},
		},
	}

	m := newFakeManager([]*metav1.APIResourceList{rl})
	if err := m.runDiscovery(context.Background()); err != nil {
		t.Fatalf("runDiscovery: %v", err)
	}

	if len(m.snapshot) != 1 || m.snapshot[0].GVR.Resource != "pods" {
		t.Errorf("snapshot = %v, want only pods", m.snapshot)
	}
}

// ---------------------------------------------------------------------------
// runDiscovery — HasStatus detection
// ---------------------------------------------------------------------------

func TestRunDiscovery_HasStatus_TrueWhenStatusSubresourcePresent(t *testing.T) {
	m := newFakeManager([]*metav1.APIResourceList{deploymentResource()})
	if err := m.runDiscovery(context.Background()); err != nil {
		t.Fatalf("runDiscovery: %v", err)
	}

	gvr := schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: "deployments"}
	if !m.byGVR[gvr].HasStatus {
		t.Error("expected HasStatus=true for deployments (has /status sub-resource)")
	}
}

func TestRunDiscovery_HasStatus_FalseWhenStatusSubresourceAbsent(t *testing.T) {
	rl := &metav1.APIResourceList{
		GroupVersion: "v1",
		APIResources: []metav1.APIResource{
			{Name: "configmaps", Kind: "ConfigMap", Namespaced: true, Verbs: metav1.Verbs{"list", "watch"}},
		},
	}
	m := newFakeManager([]*metav1.APIResourceList{rl})
	if err := m.runDiscovery(context.Background()); err != nil {
		t.Fatalf("runDiscovery: %v", err)
	}

	gvr := schema.GroupVersionResource{Group: "", Version: "v1", Resource: "configmaps"}
	if m.byGVR[gvr].HasStatus {
		t.Error("expected HasStatus=false for configmaps (no /status sub-resource)")
	}
}

// ---------------------------------------------------------------------------
// runDiscovery — collision resolution end-to-end
// ---------------------------------------------------------------------------

func TestRunDiscovery_CollisionResolution_GAWinsPlainName(t *testing.T) {
	rl := []*metav1.APIResourceList{
		{
			GroupVersion: "apps/v1",
			APIResources: []metav1.APIResource{
				{Name: "deployments", Kind: "Deployment", Namespaced: true, Verbs: metav1.Verbs{"list", "watch"}},
			},
		},
		{
			GroupVersion: "extensions/v1beta1",
			APIResources: []metav1.APIResource{
				{Name: "deployments", Kind: "Deployment", Namespaced: true, Verbs: metav1.Verbs{"list", "watch"}},
			},
		},
	}

	m := newFakeManager(rl)
	if err := m.runDiscovery(context.Background()); err != nil {
		t.Fatalf("runDiscovery: %v", err)
	}

	gaGVR := schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: "deployments"}
	betaGVR := schema.GroupVersionResource{Group: "extensions", Version: "v1beta1", Resource: "deployments"}

	if m.byGVR[gaGVR].DirName != "deployments" {
		t.Errorf("GA DirName = %q, want %q", m.byGVR[gaGVR].DirName, "deployments")
	}
	if m.byGVR[betaGVR].DirName != "deployments.extensions" {
		t.Errorf("beta DirName = %q, want %q", m.byGVR[betaGVR].DirName, "deployments.extensions")
	}
}

// ---------------------------------------------------------------------------
// Start — populates resources and public accessors
// ---------------------------------------------------------------------------

func TestStart_PopulatesResources(t *testing.T) {
	m := newFakeManager([]*metav1.APIResourceList{deploymentResource()})
	if err := m.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if len(m.AllResources()) == 0 {
		t.Error("expected resources after Start")
	}
}

func TestByGVR_Found(t *testing.T) {
	m := newFakeManager([]*metav1.APIResourceList{deploymentResource()})
	if err := m.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}

	gvr := schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: "deployments"}
	ri, ok := m.ByGVR(gvr)
	if !ok {
		t.Fatal("ByGVR: expected to find deployments")
	}
	if ri.Kind != "Deployment" {
		t.Errorf("Kind = %q, want %q", ri.Kind, "Deployment")
	}
}

func TestByGVR_NotFound(t *testing.T) {
	m := newFakeManager([]*metav1.APIResourceList{deploymentResource()})
	if err := m.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}

	gvr := schema.GroupVersionResource{Group: "", Version: "v1", Resource: "pods"}
	if _, ok := m.ByGVR(gvr); ok {
		t.Error("ByGVR: expected not found for pods")
	}
}

func TestByDirName_Found(t *testing.T) {
	m := newFakeManager([]*metav1.APIResourceList{deploymentResource()})
	if err := m.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}

	ri, ok := m.ByDirName("deployments", true)
	if !ok {
		t.Fatal("ByDirName: expected to find deployments")
	}
	if ri.GVR.Resource != "deployments" {
		t.Errorf("GVR.Resource = %q, want %q", ri.GVR.Resource, "deployments")
	}
}

// ---------------------------------------------------------------------------
// runDiscoveryAndDiff — change detection
// ---------------------------------------------------------------------------

func TestRunDiscoveryAndDiff_AddedResource_BroadcastsEvent(t *testing.T) {
	m := newFakeManager(nil)
	if err := m.runDiscovery(context.Background()); err != nil {
		t.Fatalf("initial runDiscovery: %v", err)
	}

	ch := m.Subscribe()

	// Add deployments for the next discovery cycle.
	m.disco.(*fakediscovery.FakeDiscovery).Fake.Resources = []*metav1.APIResourceList{deploymentResource()}

	if err := m.runDiscoveryAndDiff(context.Background()); err != nil {
		t.Fatalf("runDiscoveryAndDiff: %v", err)
	}

	select {
	case ev := <-ch:
		if len(ev.Added) != 1 || ev.Added[0].GVR.Resource != "deployments" {
			t.Errorf("Added = %v, want [deployments]", ev.Added)
		}
		if len(ev.Removed) != 0 {
			t.Errorf("Removed = %v, want empty", ev.Removed)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for ChangeEvent")
	}
}

func TestRunDiscoveryAndDiff_RemovedResource_BroadcastsEvent(t *testing.T) {
	m := newFakeManager([]*metav1.APIResourceList{deploymentResource()})
	if err := m.runDiscovery(context.Background()); err != nil {
		t.Fatalf("initial runDiscovery: %v", err)
	}

	ch := m.Subscribe()

	// Remove all resources.
	m.disco.(*fakediscovery.FakeDiscovery).Fake.Resources = nil

	if err := m.runDiscoveryAndDiff(context.Background()); err != nil {
		t.Fatalf("runDiscoveryAndDiff: %v", err)
	}

	select {
	case ev := <-ch:
		if len(ev.Removed) != 1 || ev.Removed[0].GVR.Resource != "deployments" {
			t.Errorf("Removed = %v, want [deployments]", ev.Removed)
		}
		if len(ev.Added) != 0 {
			t.Errorf("Added = %v, want empty", ev.Added)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for ChangeEvent")
	}
}

func TestRunDiscoveryAndDiff_NoChange_NoBroadcast(t *testing.T) {
	m := newFakeManager([]*metav1.APIResourceList{deploymentResource()})
	if err := m.runDiscovery(context.Background()); err != nil {
		t.Fatalf("initial runDiscovery: %v", err)
	}

	ch := m.Subscribe()

	// Same resources — no diff expected.
	if err := m.runDiscoveryAndDiff(context.Background()); err != nil {
		t.Fatalf("runDiscoveryAndDiff: %v", err)
	}

	select {
	case ev := <-ch:
		t.Errorf("unexpected ChangeEvent with no resource change: %v", ev)
	case <-time.After(50 * time.Millisecond):
		// Correct: no event.
	}
}

// ---------------------------------------------------------------------------
// Subscribe — multiple subscribers each get their own channel
// ---------------------------------------------------------------------------

func TestSubscribe_MultipleSubscribers_EachReceiveEvent(t *testing.T) {
	m := newFakeManager(nil)
	if err := m.runDiscovery(context.Background()); err != nil {
		t.Fatalf("initial runDiscovery: %v", err)
	}

	ch1 := m.Subscribe()
	ch2 := m.Subscribe()

	m.disco.(*fakediscovery.FakeDiscovery).Fake.Resources = []*metav1.APIResourceList{deploymentResource()}

	if err := m.runDiscoveryAndDiff(context.Background()); err != nil {
		t.Fatalf("runDiscoveryAndDiff: %v", err)
	}

	for i, ch := range []<-chan ChangeEvent{ch1, ch2} {
		select {
		case <-ch:
			// received
		case <-time.After(time.Second):
			t.Errorf("subscriber %d did not receive ChangeEvent", i+1)
		}
	}
}
