package discovery

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	k8sdiscovery "k8s.io/client-go/discovery"
	fakediscovery "k8s.io/client-go/discovery/fake"
	k8stesting "k8s.io/client-go/testing"

	"github.com/hjames9/kubemount/internal/config"
)

// silentLogger discards all log output so tests stay quiet.
func silentLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

// newStubManager returns a discoveryManager wired to a fake discovery client.
func newStubManager(fakeClient *fakediscovery.FakeDiscovery) *discoveryManager {
	return &discoveryManager{
		disco:  fakeClient,
		cfg:    &config.Config{DiscoveryTTL: 5 * time.Minute},
		logger: silentLogger(),
		byGVR:  make(map[schema.GroupVersionResource]ResourceInfo),
		byDir:  make(map[dirKey]ResourceInfo),
	}
}

// resourceList builds an APIResourceList with a single resource that has
// the list+watch verbs required for informers.
func resourceList(groupVersion, name string, namespaced bool) *metav1.APIResourceList {
	return &metav1.APIResourceList{
		GroupVersion: groupVersion,
		APIResources: []metav1.APIResource{
			{
				Name:       name,
				Namespaced: namespaced,
				Verbs:      metav1.Verbs{"get", "list", "watch", "create", "update", "delete"},
			},
		},
	}
}

// ---------------------------------------------------------------------------
// Priority-aware collision resolution
// ---------------------------------------------------------------------------

func TestCollisionResolution_GAWinsOverBeta(t *testing.T) {
	resources := []ResourceInfo{
		{GVR: schema.GroupVersionResource{Group: "networking.k8s.io", Version: "v1", Resource: "ingresses"}, Namespaced: true},
		{GVR: schema.GroupVersionResource{Group: "networking.k8s.io", Version: "v1beta1", Resource: "ingresses"}, Namespaced: true},
	}

	got := resolveDirNames(resources)

	for _, ri := range got {
		switch ri.GVR.Version {
		case "v1":
			if ri.DirName != "ingresses" {
				t.Errorf("GA v1 winner: DirName=%q, want %q", ri.DirName, "ingresses")
			}
		case "v1beta1":
			const want = "ingresses.networking.k8s.io"
			if ri.DirName != want {
				t.Errorf("beta loser: DirName=%q, want %q", ri.DirName, want)
			}
		}
	}
}

func TestCollisionResolution_CrossGroupCollision(t *testing.T) {
	// apps/v1 (GA) beats extensions/v1beta1 (beta).
	resources := []ResourceInfo{
		{GVR: schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: "deployments"}, Namespaced: true},
		{GVR: schema.GroupVersionResource{Group: "extensions", Version: "v1beta1", Resource: "deployments"}, Namespaced: true},
	}

	got := resolveDirNames(resources)

	for _, ri := range got {
		switch ri.GVR.Group {
		case "apps":
			if ri.DirName != "deployments" {
				t.Errorf("apps/v1 winner: DirName=%q, want %q", ri.DirName, "deployments")
			}
		case "extensions":
			if ri.DirName != "deployments.extensions" {
				t.Errorf("extensions/v1beta1 loser: DirName=%q, want %q", ri.DirName, "deployments.extensions")
			}
		}
	}
}

func TestCollisionResolution_NoCollision_SimpleName(t *testing.T) {
	resources := []ResourceInfo{
		{GVR: schema.GroupVersionResource{Group: "", Version: "v1", Resource: "pods"}, Namespaced: true},
		{GVR: schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: "deployments"}, Namespaced: true},
		{GVR: schema.GroupVersionResource{Group: "", Version: "v1", Resource: "nodes"}, Namespaced: false},
	}

	got := resolveDirNames(resources)

	for _, ri := range got {
		if ri.DirName != ri.GVR.Resource {
			t.Errorf("no collision: DirName=%q, want plain plural %q", ri.DirName, ri.GVR.Resource)
		}
	}
}

func TestCollisionResolution_PriorityOverridesAlphabeticalOrder(t *testing.T) {
	// GA group "zzz.io" beats alpha group "aaa.io" even though alpha sorts first.
	resources := []ResourceInfo{
		{GVR: schema.GroupVersionResource{Group: "zzz.io", Version: "v1", Resource: "widgets"}, Namespaced: true},
		{GVR: schema.GroupVersionResource{Group: "aaa.io", Version: "v1alpha1", Resource: "widgets"}, Namespaced: true},
	}

	got := resolveDirNames(resources)

	for _, ri := range got {
		switch ri.GVR.Group {
		case "zzz.io":
			if ri.DirName != "widgets" {
				t.Errorf("GA winner zzz.io: DirName=%q, want %q", ri.DirName, "widgets")
			}
		case "aaa.io":
			if ri.DirName != "widgets.aaa.io" {
				t.Errorf("alpha loser aaa.io: DirName=%q, want %q", ri.DirName, "widgets.aaa.io")
			}
		}
	}
}

// ---------------------------------------------------------------------------
// Discovery manager — classification and partial failure
// ---------------------------------------------------------------------------

func TestDiscovery_NamespacedVsClusterScopedClassification(t *testing.T) {
	fakeClient := &fakediscovery.FakeDiscovery{
		Fake: &k8stesting.Fake{
			Resources: []*metav1.APIResourceList{
				resourceList("v1", "pods", true),
				resourceList("v1", "nodes", false),
			},
		},
	}

	m := newStubManager(fakeClient)
	if err := m.runDiscovery(context.Background()); err != nil {
		t.Fatalf("runDiscovery: %v", err)
	}

	pods, ok := m.ByDirName("pods", true)
	if !ok {
		t.Fatal("pods not found as namespaced resource")
	}
	if pods.GVR.Resource != "pods" {
		t.Errorf("pods GVR.Resource=%q, want %q", pods.GVR.Resource, "pods")
	}

	nodes, ok := m.ByDirName("nodes", false)
	if !ok {
		t.Fatal("nodes not found as cluster-scoped resource")
	}
	if nodes.GVR.Resource != "nodes" {
		t.Errorf("nodes GVR.Resource=%q, want %q", nodes.GVR.Resource, "nodes")
	}

	// Cluster-scoped resource must not be findable under namespaced lookup.
	if _, ok := m.ByDirName("nodes", true); ok {
		t.Error("nodes should not be findable as namespaced resource")
	}
}

func TestDiscovery_PartialFailure_ContinuesWithSuccessfulGroups(t *testing.T) {
	groupErr := &k8sdiscovery.ErrGroupDiscoveryFailed{
		Groups: map[schema.GroupVersion]error{
			{Group: "metrics.k8s.io", Version: "v1beta1"}: errNotAvailable,
		},
	}

	fakeClient := &fakediscovery.FakeDiscovery{
		Fake: &k8stesting.Fake{
			Resources: []*metav1.APIResourceList{
				resourceList("v1", "pods", true),
			},
		},
	}
	// Inject a group discovery failure. ServerGroupsAndResources still returns
	// c.Resources alongside the error, simulating a partial response.
	fakeClient.PrependReactor("get", "resource",
		func(_ k8stesting.Action) (bool, runtime.Object, error) {
			return true, nil, groupErr
		},
	)

	m := newStubManager(fakeClient)
	if err := m.Start(context.Background()); err != nil {
		t.Fatalf("Start returned error on partial failure: %v", err)
	}

	resources := m.AllResources()
	var found bool
	for _, ri := range resources {
		if ri.GVR.Resource == "pods" {
			found = true
			break
		}
	}
	if !found {
		t.Errorf("pods not found after partial discovery failure; got %v", resources)
	}
}

// errNotAvailable is a sentinel error used in the partial failure test.
var errNotAvailable = fmt.Errorf("not available")

// ---------------------------------------------------------------------------
// Discovery manager — ChangeEvent broadcasting
// ---------------------------------------------------------------------------

func TestDiscovery_ChangeEvent_FiresOnNewCRD(t *testing.T) {
	podList := resourceList("v1", "pods", true)
	deployList := resourceList("apps/v1", "deployments", true)

	fakeClient := &fakediscovery.FakeDiscovery{
		Fake: &k8stesting.Fake{Resources: []*metav1.APIResourceList{podList, deployList}},
	}

	m := newStubManager(fakeClient)
	if err := m.runDiscovery(context.Background()); err != nil {
		t.Fatalf("initial runDiscovery: %v", err)
	}

	ch := m.Subscribe()

	// Simulate CRD installation.
	fakeClient.Resources = append(fakeClient.Resources,
		resourceList("example.com/v1", "widgets", true),
	)

	if err := m.runDiscoveryAndDiff(context.Background()); err != nil {
		t.Fatalf("runDiscoveryAndDiff: %v", err)
	}

	select {
	case ev := <-ch:
		if len(ev.Added) != 1 {
			t.Errorf("added: got %d, want 1 (resources: %v)", len(ev.Added), ev.Added)
		}
		if len(ev.Removed) != 0 {
			t.Errorf("removed: got %d, want 0", len(ev.Removed))
		}
		if len(ev.Added) > 0 && ev.Added[0].GVR.Resource != "widgets" {
			t.Errorf("added resource: got %q, want %q", ev.Added[0].GVR.Resource, "widgets")
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for ChangeEvent")
	}
}

func TestDiscovery_ChangeEvent_FiresOnRemovedCRD(t *testing.T) {
	podList := resourceList("v1", "pods", true)
	deployList := resourceList("apps/v1", "deployments", true)

	fakeClient := &fakediscovery.FakeDiscovery{
		Fake: &k8stesting.Fake{Resources: []*metav1.APIResourceList{podList, deployList}},
	}

	m := newStubManager(fakeClient)
	if err := m.runDiscovery(context.Background()); err != nil {
		t.Fatalf("initial runDiscovery: %v", err)
	}

	ch := m.Subscribe()

	// Simulate CRD removal — keep only pods.
	fakeClient.Resources = []*metav1.APIResourceList{podList}

	if err := m.runDiscoveryAndDiff(context.Background()); err != nil {
		t.Fatalf("runDiscoveryAndDiff: %v", err)
	}

	select {
	case ev := <-ch:
		if len(ev.Removed) != 1 {
			t.Errorf("removed: got %d, want 1 (resources: %v)", len(ev.Removed), ev.Removed)
		}
		if len(ev.Added) != 0 {
			t.Errorf("added: got %d, want 0", len(ev.Added))
		}
		if len(ev.Removed) > 0 && ev.Removed[0].GVR.Resource != "deployments" {
			t.Errorf("removed resource: got %q, want %q", ev.Removed[0].GVR.Resource, "deployments")
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for ChangeEvent")
	}
}
