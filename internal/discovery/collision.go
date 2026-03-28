package discovery

import (
	"sort"
	"strings"
)

// resolveDirNames assigns a unique filesystem directory name to each resource.
//
// When two resources share the same plural name within the same scope
// (namespaced vs cluster-scoped), they collide. The higher-priority resource
// keeps the bare plural name; all lower-priority resources get a
// ".<group>" suffix appended (e.g. "deployments.extensions").
//
// Priority order (highest first):
//  1. v1  — the canonical GA version
//  2. Other GA versions (v2, v3, …) — numeric-only version strings
//  3. Beta versions (contain "beta")
//  4. Alpha versions (contain "alpha")
//  5. Non-standard (anything else)
//
// Within the same priority tier, resources are sorted alphabetically by group
// name; the empty string (core group) sorts before all named groups.
func resolveDirNames(resources []ResourceInfo) []ResourceInfo {
	type scopedName struct {
		name       string
		namespaced bool
	}

	// Group all resources by (plural name, scope).
	groups := make(map[scopedName][]ResourceInfo, len(resources))
	for _, ri := range resources {
		sn := scopedName{ri.GVR.Resource, ri.Namespaced}
		groups[sn] = append(groups[sn], ri)
	}

	// Compute the winning DirName for every GVR.
	dirNames := make(map[string]string, len(resources)) // GVR.String() → DirName
	for _, candidates := range groups {
		if len(candidates) == 1 {
			// No collision: keep the plain plural name.
			ri := candidates[0]
			dirNames[ri.GVR.String()] = ri.GVR.Resource
			continue
		}

		// Sort: lower priority number = higher priority = should sort first.
		sorted := make([]ResourceInfo, len(candidates))
		copy(sorted, candidates)
		sort.Slice(sorted, func(i, j int) bool {
			pi := versionPriority(sorted[i].GVR.Version)
			pj := versionPriority(sorted[j].GVR.Version)
			if pi != pj {
				return pi < pj
			}
			// Tiebreaker: empty group (core) sorts before named groups.
			return sorted[i].GVR.Group < sorted[j].GVR.Group
		})

		// Winner keeps the plain name.
		winner := sorted[0]
		dirNames[winner.GVR.String()] = winner.GVR.Resource

		// Losers get a "<plural>.<group>" suffix.
		for _, loser := range sorted[1:] {
			if loser.GVR.Group != "" {
				dirNames[loser.GVR.String()] = loser.GVR.Resource + "." + loser.GVR.Group
			} else {
				dirNames[loser.GVR.String()] = loser.GVR.Resource + ".core"
			}
		}
	}

	// Apply computed DirNames back to a fresh slice.
	out := make([]ResourceInfo, len(resources))
	for i, ri := range resources {
		ri.DirName = dirNames[ri.GVR.String()]
		out[i] = ri
	}
	return out
}

// versionPriority returns a sort key for a Kubernetes API version string.
// Lower values have higher priority (sort first).
func versionPriority(version string) int {
	switch {
	case version == "v1":
		return 0
	case isGAVersion(version):
		return 1
	case strings.Contains(version, "beta"):
		return 2
	case strings.Contains(version, "alpha"):
		return 3
	default:
		return 4
	}
}

// isGAVersion reports whether version is a pure numeric GA version string
// (e.g. "v2", "v3") — that is, "v" followed only by decimal digits.
func isGAVersion(v string) bool {
	if len(v) < 2 || v[0] != 'v' {
		return false
	}
	for _, c := range v[1:] {
		if c < '0' || c > '9' {
			return false
		}
	}
	return true
}
