package kubefuse

import (
	"fmt"
	"syscall"
	"testing"

	gofs "github.com/hanwen/go-fuse/v2/fs"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

func TestMapK8sError(t *testing.T) {
	gr := schema.GroupResource{Group: "apps", Resource: "deployments"}
	gk := schema.GroupKind{Group: "apps", Kind: "Deployment"}

	tests := []struct {
		name string
		err  error
		want syscall.Errno
	}{
		{"nil", nil, gofs.OK},
		{"not found", apierrors.NewNotFound(gr, "nginx"), syscall.ENOENT},
		{"forbidden", apierrors.NewForbidden(gr, "nginx", nil), syscall.EACCES},
		{"unauthorized", apierrors.NewUnauthorized("bad token"), syscall.EACCES},
		{"conflict", apierrors.NewConflict(gr, "nginx", nil), syscall.ESTALE},
		{"invalid", apierrors.NewInvalid(gk, "nginx", nil), syscall.EINVAL},
		{"bad request", apierrors.NewBadRequest("missing field"), syscall.EINVAL},
		{"timeout", apierrors.NewTimeoutError("context deadline", 30), syscall.ETIMEDOUT},
		{"server timeout", apierrors.NewServerTimeout(gr, "get", 5), syscall.ETIMEDOUT},
		{"internal error", apierrors.NewInternalError(fmt.Errorf("oops")), syscall.EIO},
		{"generic error", fmt.Errorf("network failure"), syscall.EIO},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := mapK8sError(tt.err)
			if got != tt.want {
				t.Errorf("mapK8sError(%T) = %v, want %v", tt.err, got, tt.want)
			}
		})
	}
}
