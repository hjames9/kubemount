package kubefuse

import (
	"fmt"
	"testing"
)

func TestInodeTable_RootIsOne(t *testing.T) {
	tbl := NewInodeTable()
	if got := tbl.Get("/"); got != 1 {
		t.Errorf("root inode: got %d, want 1", got)
	}
}

func TestInodeTable_StableLookup(t *testing.T) {
	tbl := NewInodeTable()
	path := "/default/pods/nginx"
	first := tbl.Get(path)
	second := tbl.Get(path)
	if first != second {
		t.Errorf("inode not stable: first=%d, second=%d", first, second)
	}
}

func TestInodeTable_DifferentPathsDifferentInodes(t *testing.T) {
	tbl := NewInodeTable()
	a := tbl.Get("/default/pods/nginx")
	b := tbl.Get("/default/pods/apache")
	if a == b {
		t.Errorf("different paths got same inode: %d", a)
	}
}

func TestInodeTable_NeverReturnsZeroOrOne_ForNonRoot(t *testing.T) {
	tbl := NewInodeTable()
	paths := []string{
		"/default/deployments/app",
		"/kube-system/daemonsets/kube-proxy",
		"/_cluster/nodes/worker-1",
	}
	for _, p := range paths {
		ino := tbl.Get(p)
		if ino <= 1 {
			t.Errorf("path %q got inode %d (must be > 1)", p, ino)
		}
	}
}

func TestInodeTable_ManyPaths_NoCollisions(t *testing.T) {
	tbl := NewInodeTable()
	seen := make(map[uint64]string)
	for i := 0; i < 1000; i++ {
		path := fmt.Sprintf("/namespace-%d/pods/pod-%d", i, i)
		ino := tbl.Get(path)
		if prev, collision := seen[ino]; collision {
			t.Errorf("inode collision: paths %q and %q both got inode %d", prev, path, ino)
		}
		seen[ino] = path
	}
}
