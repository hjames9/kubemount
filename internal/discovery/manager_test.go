package discovery

import (
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

func TestResolveDirNames_NoCollision(t *testing.T) {
	resources := []ResourceInfo{
		{GVR: schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: "deployments"}, Namespaced: true},
		{GVR: schema.GroupVersionResource{Group: "", Version: "v1", Resource: "pods"}, Namespaced: true},
	}

	got := resolveDirNames(resources)

	for _, ri := range got {
		if ri.DirName != ri.GVR.Resource {
			t.Errorf("no collision expected: DirName=%q, Resource=%q", ri.DirName, ri.GVR.Resource)
		}
	}
}

func TestResolveDirNames_CollisionAddsGroup(t *testing.T) {
	// apps/v1 (GA) wins over extensions/v1beta1 (beta): winner keeps plain name.
	resources := []ResourceInfo{
		{GVR: schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: "deployments"}, Namespaced: true},
		{GVR: schema.GroupVersionResource{Group: "extensions", Version: "v1beta1", Resource: "deployments"}, Namespaced: true},
	}

	got := resolveDirNames(resources)

	want := map[schema.GroupVersionResource]string{
		{Group: "apps", Version: "v1", Resource: "deployments"}:            "deployments",
		{Group: "extensions", Version: "v1beta1", Resource: "deployments"}: "deployments.extensions",
	}
	for _, ri := range got {
		wantName, ok := want[ri.GVR]
		if !ok {
			t.Errorf("unexpected GVR in result: %v", ri.GVR)
			continue
		}
		if ri.DirName != wantName {
			t.Errorf("GVR %v: DirName=%q, want %q", ri.GVR, ri.DirName, wantName)
		}
	}
}

func TestResolveDirNames_ScopeIndependent(t *testing.T) {
	// Same plural name but different scopes should NOT collide.
	resources := []ResourceInfo{
		{GVR: schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: "deployments"}, Namespaced: true},
		{GVR: schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: "deployments"}, Namespaced: false},
	}

	got := resolveDirNames(resources)

	for _, ri := range got {
		if ri.DirName != "deployments" {
			t.Errorf("cross-scope resources should not collide; got DirName=%q", ri.DirName)
		}
	}
}

func TestHasStatusSubresource_Present(t *testing.T) {
	rl := &metav1.APIResourceList{
		APIResources: []metav1.APIResource{
			{Name: "deployments"},
			{Name: "deployments/status"},
			{Name: "deployments/scale"},
		},
	}
	if !hasStatusSubresource(rl, "deployments") {
		t.Error("expected hasStatusSubresource to return true")
	}
}

func TestHasStatusSubresource_Absent(t *testing.T) {
	rl := &metav1.APIResourceList{
		APIResources: []metav1.APIResource{
			{Name: "configmaps"},
		},
	}
	if hasStatusSubresource(rl, "configmaps") {
		t.Error("expected hasStatusSubresource to return false for configmaps")
	}
}

func TestVerbsToSlice(t *testing.T) {
	v := metav1.Verbs{"get", "list", "watch"}
	got := verbsToSlice(v)
	if len(got) != 3 {
		t.Errorf("expected 3 verbs, got %d", len(got))
	}
	if got[0] != "get" || got[1] != "list" || got[2] != "watch" {
		t.Errorf("unexpected verbs: %v", got)
	}
}
