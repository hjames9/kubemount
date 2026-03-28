// Package rbac embeds the kubemount ClusterRole and ClusterRoleBinding
// YAML manifests into the binary so that `kubemount rbac print` can output them
// without requiring the user to have the source tree available.
package rbac

import _ "embed"

//go:embed kubemount-clusterrole.yaml
var ClusterRole []byte

//go:embed kubemount-clusterrolebinding.yaml
var ClusterRoleBinding []byte
