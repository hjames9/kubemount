package cache

import (
	"strings"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

var testGVR = schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: "deployments"}

func makeObj(ns, name, rv string) *unstructured.Unstructured {
	u := &unstructured.Unstructured{}
	u.SetGroupVersionKind(schema.GroupVersionKind{Group: "apps", Version: "v1", Kind: "Deployment"})
	u.SetNamespace(ns)
	u.SetName(name)
	u.SetResourceVersion(rv)
	u.Object["spec"] = map[string]interface{}{"replicas": int64(1)}
	u.Object["status"] = map[string]interface{}{"readyReplicas": int64(1)}
	return u
}

func TestUpsert_NewResource_ChangedTrue(t *testing.T) {
	c := New(nil)
	obj := makeObj("default", "nginx", "1")
	if !c.Upsert(testGVR, obj) {
		t.Error("expected Upsert to return true for new resource")
	}
}

func TestUpsert_SameResourceVersion_ChangedFalse(t *testing.T) {
	c := New(nil)
	obj := makeObj("default", "nginx", "1")
	c.Upsert(testGVR, obj)
	if c.Upsert(testGVR, obj) {
		t.Error("expected Upsert to return false when resourceVersion is unchanged")
	}
}

func TestUpsert_NewResourceVersion_ChangedTrue(t *testing.T) {
	c := New(nil)
	c.Upsert(testGVR, makeObj("default", "nginx", "1"))
	if !c.Upsert(testGVR, makeObj("default", "nginx", "2")) {
		t.Error("expected Upsert to return true when resourceVersion changes")
	}
}

func TestUpsert_NewVersion_InvalidatesYAMLCache(t *testing.T) {
	c := New(nil)
	obj := makeObj("default", "nginx", "1")
	c.Upsert(testGVR, obj)
	key := ResourceKey{GVR: testGVR, Namespace: "default", Name: "nginx"}

	// Render to populate the YAML cache.
	before, _ := c.SpecYAML(key)
	if before == nil {
		t.Fatal("expected non-nil SpecYAML after first upsert")
	}

	// Upsert with same version; cache should remain.
	c.Upsert(testGVR, obj)
	entry, _ := c.Get(key)
	entry.mu.Lock()
	stillCached := entry.specYAML != nil
	entry.mu.Unlock()
	if !stillCached {
		t.Error("expected YAML cache to remain when version unchanged")
	}

	// Upsert with new version; cache should be cleared.
	obj2 := makeObj("default", "nginx", "2")
	c.Upsert(testGVR, obj2)
	entry2, _ := c.Get(key)
	entry2.mu.Lock()
	cleared := entry2.specYAML == nil
	entry2.mu.Unlock()
	if !cleared {
		t.Error("expected YAML cache to be cleared when version changes")
	}
}

func TestDelete_RemovesEntry(t *testing.T) {
	c := New(nil)
	key := ResourceKey{GVR: testGVR, Namespace: "default", Name: "nginx"}
	c.Upsert(testGVR, makeObj("default", "nginx", "1"))
	c.Delete(key)
	if _, ok := c.Get(key); ok {
		t.Error("expected entry to be removed after Delete")
	}
}

func TestGet_NotFound(t *testing.T) {
	c := New(nil)
	_, ok := c.Get(ResourceKey{GVR: testGVR, Namespace: "default", Name: "absent"})
	if ok {
		t.Error("expected Get to return false for missing key")
	}
}

func TestList_ReturnsAllForNamespace(t *testing.T) {
	c := New(nil)
	c.Upsert(testGVR, makeObj("default", "a", "1"))
	c.Upsert(testGVR, makeObj("default", "b", "1"))
	c.Upsert(testGVR, makeObj("kube-system", "c", "1"))

	list := c.List(testGVR, "default")
	if len(list) != 2 {
		t.Errorf("expected 2 entries for 'default', got %d", len(list))
	}
}

func TestList_ClusterScoped(t *testing.T) {
	gvr := schema.GroupVersionResource{Group: "", Version: "v1", Resource: "nodes"}
	c := New(nil)
	node := &unstructured.Unstructured{}
	node.SetName("worker-1")
	node.SetResourceVersion("1")
	c.Upsert(gvr, node)

	list := c.List(gvr, "")
	if len(list) != 1 {
		t.Errorf("expected 1 cluster-scoped entry, got %d", len(list))
	}
}

func TestListNamespaces_DistinctValues(t *testing.T) {
	c := New(nil)
	c.Upsert(testGVR, makeObj("default", "a", "1"))
	c.Upsert(testGVR, makeObj("default", "b", "1"))
	c.Upsert(testGVR, makeObj("staging", "c", "1"))

	ns := c.ListNamespaces(testGVR)
	if len(ns) != 2 {
		t.Errorf("expected 2 distinct namespaces, got %d: %v", len(ns), ns)
	}
}

func TestInvalidationCallback_CalledOnUpsert(t *testing.T) {
	c := New(nil)
	var got ResourceKey
	c.RegisterInvalidationCallback(func(key ResourceKey) { got = key })
	c.Upsert(testGVR, makeObj("default", "nginx", "1"))
	if got.Name != "nginx" {
		t.Errorf("callback not called or wrong key: %+v", got)
	}
}

func TestInvalidationCallback_NotCalledWhenVersionUnchanged(t *testing.T) {
	c := New(nil)
	callCount := 0
	c.RegisterInvalidationCallback(func(_ ResourceKey) { callCount++ })
	obj := makeObj("default", "nginx", "1")
	c.Upsert(testGVR, obj)
	c.Upsert(testGVR, obj) // same version — should not fire
	if callCount != 1 {
		t.Errorf("expected callback to be called exactly once, got %d", callCount)
	}
}

func TestInvalidationCallback_CalledOnDelete(t *testing.T) {
	c := New(nil)
	key := ResourceKey{GVR: testGVR, Namespace: "default", Name: "nginx"}
	c.Upsert(testGVR, makeObj("default", "nginx", "1"))
	var deleted ResourceKey
	c.RegisterInvalidationCallback(func(k ResourceKey) { deleted = k })
	c.Delete(key)
	if deleted.Name != "nginx" {
		t.Errorf("callback not called on delete: %+v", deleted)
	}
}

func TestSpecYAML_ExcludesServerManagedMetadata(t *testing.T) {
	c := New(nil)
	obj := makeObj("default", "nginx", "42")
	obj.SetUID("abc-123")
	obj.SetGeneration(7)
	obj.SetManagedFields([]metav1.ManagedFieldsEntry{
		{Manager: "kubectl", Operation: metav1.ManagedFieldsOperationApply},
	})
	c.Upsert(testGVR, obj)
	key := ResourceKey{GVR: testGVR, Namespace: "default", Name: "nginx"}
	data, err := c.SpecYAML(key)
	if err != nil {
		t.Fatalf("SpecYAML error: %v", err)
	}
	s := string(data)
	for _, field := range []string{"managedFields", "uid", "resourceVersion", "creationTimestamp", "generation"} {
		if strings.Contains(s, field) {
			t.Errorf("spec YAML must not contain %q (causes SSA rejection)", field)
		}
	}
	if !strings.Contains(s, "replicas") {
		t.Error("spec YAML should contain spec fields")
	}
}

func TestSpecYAML_ExcludesStatusField(t *testing.T) {
	c := New(nil)
	key := ResourceKey{GVR: testGVR, Namespace: "default", Name: "nginx"}
	c.Upsert(testGVR, makeObj("default", "nginx", "1"))
	data, err := c.SpecYAML(key)
	if err != nil {
		t.Fatalf("SpecYAML error: %v", err)
	}
	if strings.Contains(string(data), "readyReplicas") {
		t.Error("spec YAML must not contain status fields")
	}
	if !strings.Contains(string(data), "replicas") {
		t.Error("spec YAML should contain spec fields")
	}
}

func TestStatusYAML_ContainsOnlyStatus(t *testing.T) {
	c := New(nil)
	key := ResourceKey{GVR: testGVR, Namespace: "default", Name: "nginx"}
	c.Upsert(testGVR, makeObj("default", "nginx", "1"))
	data, err := c.StatusYAML(key)
	if err != nil {
		t.Fatalf("StatusYAML error: %v", err)
	}
	if strings.Contains(string(data), "replicas:") && !strings.Contains(string(data), "readyReplicas") {
		t.Error("status YAML should contain status fields")
	}
	// status YAML must not contain the spec field
	if strings.Contains(string(data), "spec:") {
		t.Error("status YAML must not contain spec field")
	}
}

func TestSpecYAML_NotInCache_ReturnsNil(t *testing.T) {
	c := New(nil)
	key := ResourceKey{GVR: testGVR, Namespace: "default", Name: "absent"}
	data, err := c.SpecYAML(key)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if data != nil {
		t.Errorf("expected nil for missing resource, got %d bytes", len(data))
	}
}
