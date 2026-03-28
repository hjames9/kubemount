package kubefuse

import (
	"hash/fnv"
	"sync"
)

// InodeTable assigns stable inode numbers to virtual filesystem paths. The
// root is always inode 1. All other paths are assigned a 64-bit FNV-1a hash
// of the path string. Collisions are exceedingly rare but the table falls back
// to a sequential counter when one occurs.
type InodeTable struct {
	mu      sync.Mutex
	byPath  map[string]uint64
	byInode map[uint64]string
	next    uint64
}

// NewInodeTable returns an InodeTable with the root path pre-registered at
// inode 1.
func NewInodeTable() *InodeTable {
	t := &InodeTable{
		byPath:  make(map[string]uint64),
		byInode: make(map[uint64]string),
		next:    2, // 1 is reserved for root
	}
	t.byPath["/"] = 1
	t.byInode[1] = "/"
	return t
}

// Get returns the inode number for path. If path has not been seen before, a
// new inode is allocated deterministically from the path hash.
func (t *InodeTable) Get(path string) uint64 {
	if path == "/" {
		return 1
	}

	t.mu.Lock()
	defer t.mu.Unlock()

	if ino, ok := t.byPath[path]; ok {
		return ino
	}

	ino := hashPath(path)

	// Resolve collision: if the hash is already taken by a different path,
	// fall back to the sequential counter.
	if existing, ok := t.byInode[ino]; ok && existing != path {
		ino = t.next
		t.next++
	}
	// Ensure the sequential counter never produces a hash collision.
	for {
		if _, taken := t.byInode[ino]; !taken {
			break
		}
		ino = t.next
		t.next++
	}

	t.byPath[path] = ino
	t.byInode[ino] = path
	return ino
}

// hashPath returns a 64-bit FNV-1a hash of the path, guaranteed to be >= 2
// (inode 1 is reserved for root).
func hashPath(path string) uint64 {
	h := fnv.New64a()
	_, _ = h.Write([]byte(path))
	v := h.Sum64()
	if v < 2 {
		v += 2
	}
	return v
}
