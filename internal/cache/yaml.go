package cache

import (
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/yaml"
)

// YAMLRenderer converts an unstructured Kubernetes object into YAML bytes.
// Separated as an interface so the rendering logic can be swapped in tests.
type YAMLRenderer interface {
	// RenderSpec serialises the full object minus the status field.
	RenderSpec(obj *unstructured.Unstructured) ([]byte, error)
	// RenderStatus serialises only the status subresource together with
	// minimal identifying metadata.
	RenderStatus(obj *unstructured.Unstructured) ([]byte, error)
}

type defaultYAMLRenderer struct{}

// NewYAMLRenderer returns the default production YAMLRenderer.
func NewYAMLRenderer() YAMLRenderer { return &defaultYAMLRenderer{} }

// serverManagedMetaFields are metadata fields that are assigned and maintained
// by the Kubernetes API server. They must be absent from server-side apply
// requests (managedFields causes a hard rejection) and are not useful for
// users to read or edit, so they are stripped from the rendered spec YAML.
var serverManagedMetaFields = []string{
	"managedFields",     // MUST be nil for SSA; the reported E512 root cause
	"uid",               // server-assigned UUID
	"resourceVersion",   // server-assigned version string
	"creationTimestamp", // renders as "null" when zero; confusing to editors
	"generation",        // internal reconciliation counter
}

// RenderSpec returns the resource's YAML representation without the status
// field or server-managed metadata fields that are not user-editable and
// would cause SSA apply requests to be rejected.
func (r *defaultYAMLRenderer) RenderSpec(obj *unstructured.Unstructured) ([]byte, error) {
	m := deepCopyMap(obj.Object)
	delete(m, "status")
	if meta, ok := m["metadata"].(map[string]interface{}); ok {
		for _, k := range serverManagedMetaFields {
			delete(meta, k)
		}
	}
	return yaml.Marshal(m)
}

// RenderStatus returns a minimal YAML document containing only the status
// subresource and enough metadata to identify the resource.
func (r *defaultYAMLRenderer) RenderStatus(obj *unstructured.Unstructured) ([]byte, error) {
	out := map[string]interface{}{}

	for _, k := range []string{"apiVersion", "kind"} {
		if v, ok := obj.Object[k]; ok {
			out[k] = v
		}
	}

	if meta, ok := obj.Object["metadata"].(map[string]interface{}); ok {
		stripped := map[string]interface{}{}
		for _, k := range []string{"name", "namespace", "resourceVersion", "uid"} {
			if v, ok := meta[k]; ok {
				stripped[k] = v
			}
		}
		out["metadata"] = stripped
	}

	if status, ok := obj.Object["status"]; ok {
		out["status"] = status
	}

	return yaml.Marshal(out)
}

// deepCopyMap recursively deep-copies a map[string]interface{}.
func deepCopyMap(m map[string]interface{}) map[string]interface{} {
	cp := make(map[string]interface{}, len(m))
	for k, v := range m {
		cp[k] = deepCopyValue(v)
	}
	return cp
}

func deepCopyValue(v interface{}) interface{} {
	switch val := v.(type) {
	case map[string]interface{}:
		return deepCopyMap(val)
	case []interface{}:
		cp := make([]interface{}, len(val))
		for i, item := range val {
			cp[i] = deepCopyValue(item)
		}
		return cp
	default:
		return v
	}
}
