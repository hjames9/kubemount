package k8s

import (
	"context"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	k8stesting "k8s.io/client-go/testing"
)

var deploymentsGVR = schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: "deployments"}

// newFakeApplier returns a k8sApplier backed by a fake dynamic client and a
// reactor that accepts any patch/delete without needing pre-existing objects.
func newFakeApplier(t *testing.T) (*k8sApplier, *dynamicfake.FakeDynamicClient) {
	t.Helper()
	scheme := runtime.NewScheme()
	fake := dynamicfake.NewSimpleDynamicClient(scheme)

	// Accept all patches and deletes so the applier succeeds without needing
	// objects pre-loaded into the tracker.
	fake.PrependReactor("patch", "*", func(action k8stesting.Action) (bool, runtime.Object, error) {
		pa := action.(k8stesting.PatchAction)
		u := &unstructured.Unstructured{}
		u.SetName(pa.GetName())
		u.SetNamespace(pa.GetNamespace())
		return true, u, nil
	})
	fake.PrependReactor("delete", "*", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, nil
	})

	return &k8sApplier{clients: &Clients{Dynamic: fake}}, fake
}

func newDeployment(namespace, name string) *unstructured.Unstructured {
	u := &unstructured.Unstructured{}
	u.SetGroupVersionKind(schema.GroupVersionKind{Group: "apps", Version: "v1", Kind: "Deployment"})
	u.SetNamespace(namespace)
	u.SetName(name)
	return u
}

// ---------------------------------------------------------------------------
// Apply — patch type
// ---------------------------------------------------------------------------

func TestApply_UsesPatchTypeApply(t *testing.T) {
	applier, fake := newFakeApplier(t)
	obj := newDeployment("default", "nginx")

	if _, err := applier.Apply(context.Background(), deploymentsGVR, "default", obj, ApplyOptions{FieldManager: "test"}); err != nil {
		t.Fatalf("Apply: %v", err)
	}

	pa := fake.Actions()[0].(k8stesting.PatchActionImpl)
	if pa.GetPatchType() != types.ApplyPatchType {
		t.Errorf("patch type = %q, want ApplyPatchType", pa.GetPatchType())
	}
}

// ---------------------------------------------------------------------------
// Apply — field manager
// ---------------------------------------------------------------------------

func TestApply_SetsFieldManager(t *testing.T) {
	applier, fake := newFakeApplier(t)
	obj := newDeployment("default", "nginx")

	if _, err := applier.Apply(context.Background(), deploymentsGVR, "default", obj, ApplyOptions{FieldManager: "kubemount"}); err != nil {
		t.Fatalf("Apply: %v", err)
	}

	pa := fake.Actions()[0].(k8stesting.PatchActionImpl)
	if got := pa.GetPatchOptions().FieldManager; got != "kubemount" {
		t.Errorf("FieldManager = %q, want %q", got, "kubemount")
	}
}

// ---------------------------------------------------------------------------
// Apply — Force flag
// ---------------------------------------------------------------------------

func TestApply_Force_SetsForceTrue(t *testing.T) {
	applier, fake := newFakeApplier(t)
	obj := newDeployment("default", "nginx")

	if _, err := applier.Apply(context.Background(), deploymentsGVR, "default", obj, ApplyOptions{Force: true}); err != nil {
		t.Fatalf("Apply: %v", err)
	}

	pa := fake.Actions()[0].(k8stesting.PatchActionImpl)
	if pa.GetPatchOptions().Force == nil || !*pa.GetPatchOptions().Force {
		t.Error("expected Force=true in PatchOptions")
	}
}

func TestApply_NoForce_LeavesForceFalse(t *testing.T) {
	applier, fake := newFakeApplier(t)
	obj := newDeployment("default", "nginx")

	if _, err := applier.Apply(context.Background(), deploymentsGVR, "default", obj, ApplyOptions{}); err != nil {
		t.Fatalf("Apply: %v", err)
	}

	pa := fake.Actions()[0].(k8stesting.PatchActionImpl)
	if pa.GetPatchOptions().Force != nil && *pa.GetPatchOptions().Force {
		t.Error("expected Force to be nil/false when not requested")
	}
}

// ---------------------------------------------------------------------------
// Apply — DryRun flag
// ---------------------------------------------------------------------------

func TestApply_DryRun_SetsDryRunAll(t *testing.T) {
	applier, fake := newFakeApplier(t)
	obj := newDeployment("default", "nginx")

	if _, err := applier.Apply(context.Background(), deploymentsGVR, "default", obj, ApplyOptions{DryRun: true}); err != nil {
		t.Fatalf("Apply: %v", err)
	}

	pa := fake.Actions()[0].(k8stesting.PatchActionImpl)
	dryRun := pa.GetPatchOptions().DryRun
	if len(dryRun) == 0 || dryRun[0] != metav1.DryRunAll {
		t.Errorf("DryRun = %v, want [%q]", dryRun, metav1.DryRunAll)
	}
}

func TestApply_NoDryRun_LeavesDryRunEmpty(t *testing.T) {
	applier, fake := newFakeApplier(t)
	obj := newDeployment("default", "nginx")

	if _, err := applier.Apply(context.Background(), deploymentsGVR, "default", obj, ApplyOptions{}); err != nil {
		t.Fatalf("Apply: %v", err)
	}

	pa := fake.Actions()[0].(k8stesting.PatchActionImpl)
	if len(pa.GetPatchOptions().DryRun) > 0 {
		t.Errorf("DryRun = %v, want empty", pa.GetPatchOptions().DryRun)
	}
}

// ---------------------------------------------------------------------------
// Apply — namespace dispatch
// ---------------------------------------------------------------------------

func TestApply_Namespaced_SetsNamespace(t *testing.T) {
	applier, fake := newFakeApplier(t)
	obj := newDeployment("kube-system", "coredns")

	if _, err := applier.Apply(context.Background(), deploymentsGVR, "kube-system", obj, ApplyOptions{}); err != nil {
		t.Fatalf("Apply: %v", err)
	}

	if ns := fake.Actions()[0].GetNamespace(); ns != "kube-system" {
		t.Errorf("namespace = %q, want %q", ns, "kube-system")
	}
}

func TestApply_ClusterScoped_EmptyNamespace(t *testing.T) {
	nodesGVR := schema.GroupVersionResource{Group: "", Version: "v1", Resource: "nodes"}
	applier, fake := newFakeApplier(t)
	obj := newDeployment("", "worker-1")

	if _, err := applier.Apply(context.Background(), nodesGVR, "", obj, ApplyOptions{}); err != nil {
		t.Fatalf("Apply: %v", err)
	}

	if ns := fake.Actions()[0].GetNamespace(); ns != "" {
		t.Errorf("namespace = %q, want empty for cluster-scoped resource", ns)
	}
}

// ---------------------------------------------------------------------------
// Delete — verb and resource
// ---------------------------------------------------------------------------

func TestDelete_CallsDeleteVerb(t *testing.T) {
	applier, fake := newFakeApplier(t)

	if err := applier.Delete(context.Background(), deploymentsGVR, "default", "nginx"); err != nil {
		t.Fatalf("Delete: %v", err)
	}

	action := fake.Actions()[0]
	if action.GetVerb() != "delete" {
		t.Errorf("verb = %q, want %q", action.GetVerb(), "delete")
	}
	if action.GetResource() != deploymentsGVR {
		t.Errorf("resource = %v, want %v", action.GetResource(), deploymentsGVR)
	}
}

func TestDelete_Namespaced_SetsNamespace(t *testing.T) {
	applier, fake := newFakeApplier(t)

	if err := applier.Delete(context.Background(), deploymentsGVR, "staging", "app"); err != nil {
		t.Fatalf("Delete: %v", err)
	}

	if ns := fake.Actions()[0].GetNamespace(); ns != "staging" {
		t.Errorf("namespace = %q, want %q", ns, "staging")
	}
}

func TestDelete_ClusterScoped_EmptyNamespace(t *testing.T) {
	nodesGVR := schema.GroupVersionResource{Group: "", Version: "v1", Resource: "nodes"}
	applier, fake := newFakeApplier(t)

	if err := applier.Delete(context.Background(), nodesGVR, "", "worker-1"); err != nil {
		t.Fatalf("Delete: %v", err)
	}

	da := fake.Actions()[0].(k8stesting.DeleteAction)
	if da.GetNamespace() != "" {
		t.Errorf("namespace = %q, want empty for cluster-scoped resource", da.GetNamespace())
	}
	if da.GetName() != "worker-1" {
		t.Errorf("name = %q, want %q", da.GetName(), "worker-1")
	}
}
