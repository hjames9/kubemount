package cache

import (
	"strings"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// newRichObj builds a fully-populated unstructured object with spec, status,
// and all server-managed metadata fields set.
func newRichObj() *unstructured.Unstructured {
	u := &unstructured.Unstructured{}
	u.SetGroupVersionKind(schema.GroupVersionKind{Group: "apps", Version: "v1", Kind: "Deployment"})
	u.SetNamespace("default")
	u.SetName("nginx")
	u.SetResourceVersion("42")
	u.SetUID("abc-123")
	u.SetGeneration(7)
	u.SetManagedFields([]metav1.ManagedFieldsEntry{
		{Manager: "kubectl", Operation: metav1.ManagedFieldsOperationApply},
	})
	u.Object["spec"] = map[string]interface{}{"replicas": int64(3)}
	u.Object["status"] = map[string]interface{}{"readyReplicas": int64(3)}
	return u
}

var renderer = &defaultYAMLRenderer{}

// ---------------------------------------------------------------------------
// RenderSpec — content checks
// ---------------------------------------------------------------------------

func TestRenderSpec_ContainsSpecFields(t *testing.T) {
	data, err := renderer.RenderSpec(newRichObj())
	if err != nil {
		t.Fatalf("RenderSpec: %v", err)
	}
	if !strings.Contains(string(data), "replicas") {
		t.Error("RenderSpec output should contain spec fields")
	}
}

func TestRenderSpec_ExcludesStatus(t *testing.T) {
	data, err := renderer.RenderSpec(newRichObj())
	if err != nil {
		t.Fatalf("RenderSpec: %v", err)
	}
	if strings.Contains(string(data), "readyReplicas") {
		t.Error("RenderSpec output must not contain status fields")
	}
}

func TestRenderSpec_ExcludesAllServerManagedFields(t *testing.T) {
	data, err := renderer.RenderSpec(newRichObj())
	if err != nil {
		t.Fatalf("RenderSpec: %v", err)
	}
	s := string(data)
	for _, field := range serverManagedMetaFields {
		if strings.Contains(s, field) {
			t.Errorf("RenderSpec output must not contain %q", field)
		}
	}
}

// ---------------------------------------------------------------------------
// RenderSpec — does not mutate the original object
// ---------------------------------------------------------------------------

func TestRenderSpec_DoesNotMutateOriginal(t *testing.T) {
	obj := newRichObj()
	rvBefore := obj.GetResourceVersion()
	uidBefore := string(obj.GetUID())

	if _, err := renderer.RenderSpec(obj); err != nil {
		t.Fatalf("RenderSpec: %v", err)
	}

	// Server-managed fields must still be present on the original.
	if obj.GetResourceVersion() != rvBefore {
		t.Error("RenderSpec mutated resourceVersion on the original object")
	}
	if string(obj.GetUID()) != uidBefore {
		t.Error("RenderSpec mutated uid on the original object")
	}
	if obj.Object["status"] == nil {
		t.Error("RenderSpec deleted status from the original object")
	}
}

// ---------------------------------------------------------------------------
// RenderSpec — edge cases
// ---------------------------------------------------------------------------

func TestRenderSpec_NoMetadata_DoesNotPanic(t *testing.T) {
	u := &unstructured.Unstructured{Object: map[string]interface{}{
		"spec": map[string]interface{}{"replicas": int64(1)},
	}}
	if _, err := renderer.RenderSpec(u); err != nil {
		t.Fatalf("RenderSpec with no metadata: %v", err)
	}
}

// ---------------------------------------------------------------------------
// RenderStatus — content checks
// ---------------------------------------------------------------------------

func TestRenderStatus_ContainsStatusField(t *testing.T) {
	data, err := renderer.RenderStatus(newRichObj())
	if err != nil {
		t.Fatalf("RenderStatus: %v", err)
	}
	if !strings.Contains(string(data), "readyReplicas") {
		t.Error("RenderStatus output should contain status fields")
	}
}

func TestRenderStatus_ExcludesSpec(t *testing.T) {
	data, err := renderer.RenderStatus(newRichObj())
	if err != nil {
		t.Fatalf("RenderStatus: %v", err)
	}
	if strings.Contains(string(data), "replicas:") && !strings.Contains(string(data), "readyReplicas") {
		t.Error("RenderStatus output must not contain spec-only fields")
	}
	if strings.Contains(string(data), "spec:") {
		t.Error("RenderStatus output must not contain the spec key")
	}
}

func TestRenderStatus_IncludesIdentifyingMetadata(t *testing.T) {
	data, err := renderer.RenderStatus(newRichObj())
	if err != nil {
		t.Fatalf("RenderStatus: %v", err)
	}
	s := string(data)
	for _, want := range []string{"name", "namespace", "resourceVersion", "uid"} {
		if !strings.Contains(s, want) {
			t.Errorf("RenderStatus output should contain metadata field %q", want)
		}
	}
}

func TestRenderStatus_ExcludesNonIdentifyingMetadata(t *testing.T) {
	data, err := renderer.RenderStatus(newRichObj())
	if err != nil {
		t.Fatalf("RenderStatus: %v", err)
	}
	s := string(data)
	for _, banned := range []string{"managedFields", "generation"} {
		if strings.Contains(s, banned) {
			t.Errorf("RenderStatus output must not contain %q", banned)
		}
	}
}

func TestRenderStatus_NoStatusField_ProducesValidYAML(t *testing.T) {
	u := &unstructured.Unstructured{}
	u.SetGroupVersionKind(schema.GroupVersionKind{Group: "apps", Version: "v1", Kind: "Deployment"})
	u.SetName("nginx")
	// Deliberately no status field.
	data, err := renderer.RenderStatus(u)
	if err != nil {
		t.Fatalf("RenderStatus with no status: %v", err)
	}
	if strings.Contains(string(data), "status") {
		t.Error("RenderStatus must not emit a status key when the object has none")
	}
}

// ---------------------------------------------------------------------------
// deepCopyMap — structural independence
// ---------------------------------------------------------------------------

func TestDeepCopyMap_MutationDoesNotAffectOriginal(t *testing.T) {
	orig := map[string]interface{}{
		"meta": map[string]interface{}{"name": "nginx"},
		"tags": []interface{}{"a", "b"},
	}
	cp := deepCopyMap(orig)

	// Mutate the copy's nested map and slice.
	cp["meta"].(map[string]interface{})["name"] = "changed"
	cp["tags"].([]interface{})[0] = "z"

	if orig["meta"].(map[string]interface{})["name"] != "nginx" {
		t.Error("deepCopyMap: mutation of nested map in copy affected original")
	}
	if orig["tags"].([]interface{})[0] != "a" {
		t.Error("deepCopyMap: mutation of slice in copy affected original")
	}
}

func TestDeepCopyValue_Slice_IsIndependent(t *testing.T) {
	orig := []interface{}{"x", "y", "z"}
	cp := deepCopyValue(orig).([]interface{})
	cp[0] = "mutated"
	if orig[0] != "x" {
		t.Error("deepCopyValue: slice copy is not independent of original")
	}
}
