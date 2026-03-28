package k8s

import (
	"context"
	"fmt"

	"k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/hjames9/kubemount/internal/config"
)

// Clients bundles the Kubernetes API clients needed by kubemount.
type Clients struct {
	Dynamic   dynamic.Interface
	Discovery discovery.DiscoveryInterface
	Typed     kubernetes.Interface // required for log streaming
	Config    *rest.Config
}

// NewClients builds Kubernetes clients from the provided kubemount Config.
// It resolves credentials in priority order:
//  1. Explicit flags (--kubeconfig, --context, --server, --token, --client-cert)
//  2. KUBECONFIG environment variable
//  3. Default kubeconfig path (~/.kube/config)
//  4. In-cluster service account token
func NewClients(cfg *config.Config) (*Clients, error) {
	restCfg, err := buildRestConfig(cfg)
	if err != nil {
		return nil, fmt.Errorf("build rest config: %w", err)
	}

	restCfg.UserAgent = "kubemount/v1"
	restCfg.QPS = cfg.QPS
	restCfg.Burst = cfg.Burst

	dynClient, err := dynamic.NewForConfig(restCfg)
	if err != nil {
		return nil, fmt.Errorf("create dynamic client: %w", err)
	}

	discoClient, err := discovery.NewDiscoveryClientForConfig(restCfg)
	if err != nil {
		return nil, fmt.Errorf("create discovery client: %w", err)
	}

	typedClient, err := kubernetes.NewForConfig(restCfg)
	if err != nil {
		return nil, fmt.Errorf("create typed client: %w", err)
	}

	return &Clients{
		Dynamic:   dynClient,
		Discovery: discoClient,
		Typed:     typedClient,
		Config:    restCfg,
	}, nil
}

// HealthCheck performs a lightweight API call to validate that the client can
// reach the API server and that credentials are resolved. Call this at startup
// before mounting to surface auth errors early.
func (c *Clients) HealthCheck(ctx context.Context) error {
	_, err := c.Discovery.ServerVersion()
	if err != nil {
		return fmt.Errorf("kubernetes API health check failed: %w", err)
	}
	return nil
}

// buildRestConfig constructs a *rest.Config from kubemount's Config, following
// the standard kubeconfig resolution order.
func buildRestConfig(cfg *config.Config) (*rest.Config, error) {
	// If explicit server + token flags were provided, use them directly.
	if cfg.Server != "" {
		restCfg := &rest.Config{
			Host:        cfg.Server,
			BearerToken: cfg.Token,
		}
		if cfg.ClientCert != "" {
			restCfg.TLSClientConfig = rest.TLSClientConfig{
				CertFile: cfg.ClientCert,
				KeyFile:  cfg.ClientKey,
				CAFile:   cfg.CAFile,
			}
		}
		return restCfg, nil
	}

	// Otherwise use kubeconfig / in-cluster resolution via client-go.
	loadingRules := clientcmd.NewDefaultClientConfigLoadingRules()
	if cfg.Kubeconfig != "" {
		loadingRules.ExplicitPath = cfg.Kubeconfig
	}

	overrides := &clientcmd.ConfigOverrides{}
	if cfg.KubeContext != "" {
		overrides.CurrentContext = cfg.KubeContext
	}

	clientConfig := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(
		loadingRules,
		overrides,
	)

	restCfg, err := clientConfig.ClientConfig()
	if err != nil {
		return nil, fmt.Errorf("load kubeconfig: %w", err)
	}

	return restCfg, nil
}

// MapError converts a Kubernetes API error to a human-readable error string
// enriched with context. Used by callers that need to log the original error.
func MapError(err error) error {
	if err == nil {
		return nil
	}
	if errors.IsNotFound(err) {
		return fmt.Errorf("not found: %w", err)
	}
	if errors.IsForbidden(err) || errors.IsUnauthorized(err) {
		return fmt.Errorf("access denied: %w", err)
	}
	if errors.IsConflict(err) {
		return fmt.Errorf("conflict (resourceVersion mismatch): %w", err)
	}
	if errors.IsInvalid(err) {
		return fmt.Errorf("invalid resource: %w", err)
	}
	return err
}

// ApplyOptions configures a server-side Apply call.
type ApplyOptions struct {
	FieldManager    string
	Force           bool
	DryRun          bool
	ResourceVersion string
}

// Applier performs write operations against the Kubernetes API.
// It is defined as an interface so the write path can be tested without a
// real cluster.
type Applier interface {
	Apply(ctx context.Context,
		gvr schema.GroupVersionResource,
		namespace string,
		obj *unstructured.Unstructured,
		opts ApplyOptions) (*unstructured.Unstructured, error)

	Delete(ctx context.Context,
		gvr schema.GroupVersionResource,
		namespace, name string) error
}

// k8sApplier is the production implementation of Applier backed by a real
// dynamic client.
type k8sApplier struct {
	clients *Clients
}

// NewApplier returns an Applier backed by the given Clients.
func NewApplier(clients *Clients) Applier {
	return &k8sApplier{clients: clients}
}

func (a *k8sApplier) Apply(
	ctx context.Context,
	gvr schema.GroupVersionResource,
	namespace string,
	obj *unstructured.Unstructured,
	opts ApplyOptions,
) (*unstructured.Unstructured, error) {
	data, err := obj.MarshalJSON()
	if err != nil {
		return nil, fmt.Errorf("marshal object: %w", err)
	}

	patchOpts := metav1.PatchOptions{
		FieldManager: opts.FieldManager,
	}
	if opts.Force {
		t := true
		patchOpts.Force = &t
	}
	if opts.DryRun {
		patchOpts.DryRun = []string{metav1.DryRunAll}
	}

	var ri dynamic.ResourceInterface
	if namespace != "" {
		ri = a.clients.Dynamic.Resource(gvr).Namespace(namespace)
	} else {
		ri = a.clients.Dynamic.Resource(gvr)
	}

	return ri.Patch(ctx, obj.GetName(), types.ApplyPatchType, data, patchOpts)
}

func (a *k8sApplier) Delete(
	ctx context.Context,
	gvr schema.GroupVersionResource,
	namespace, name string,
) error {
	var ri dynamic.ResourceInterface
	if namespace != "" {
		ri = a.clients.Dynamic.Resource(gvr).Namespace(namespace)
	} else {
		ri = a.clients.Dynamic.Resource(gvr)
	}
	return ri.Delete(ctx, name, metav1.DeleteOptions{})
}
