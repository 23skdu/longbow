package engine

import (
	"crypto/sha512"
	"encoding/binary"
	"sync"
)

const (
	// MerkleFanout is the number of children per node in the Merkle Tree.
	MerkleFanout = 16
	// MerkleDepth is the depth of the Merkle Tree.
	MerkleDepth = 4
)

// MerkleNode represents a node in the Merkle Tree.
// Internal hashing uses CNSA 2.0 SHA-384 (hash384); Hash preserves the 32-byte wire prefix.
type MerkleNode struct {
	Hash     [32]byte
	hash384  [48]byte
	Children [MerkleFanout]*MerkleNode
}

// MerkleTree manages consistency hashes for a Dataset
type MerkleTree struct {
	root *MerkleNode
	mu   sync.RWMutex
}

// NewMerkleTree creates a new Merkle Tree for dataset consistency tracking.
func NewMerkleTree() *MerkleTree {
	return &MerkleTree{
		root: &MerkleNode{},
	}
}

// Update updates the hash for a given VectorID with its latest timestamp
func (t *MerkleTree) Update(id VectorID, ts int64) {
	t.mu.Lock()
	defer t.mu.Unlock()

	// 1. Traverse to leaf
	node := t.root
	path := t.getPath(id)

	nodes := make([]*MerkleNode, MerkleDepth+1)
	nodes[0] = node

	for i := 0; i < MerkleDepth; i++ {
		slot := path[i]
		if node.Children[slot] == nil {
			node.Children[slot] = &MerkleNode{}
		}
		node = node.Children[slot]
		nodes[i+1] = node
	}

	// 2. Update Leaf Hash with CNSA 2.0 SHA-384(ID | TS) and XOR into leaf for commutativity.
	h := sha512.New384()
	_ = binary.Write(h, binary.LittleEndian, uint32(id))
	_ = binary.Write(h, binary.LittleEndian, ts)
	itemHash := h.Sum(nil)

	for i := 0; i < 48; i++ {
		node.hash384[i] ^= itemHash[i]
	}
	copy(node.Hash[:], node.hash384[:32])

	// 3. Re-hash parents over full 48-byte SHA-384 digests.
	var empty [48]byte
	for i := MerkleDepth - 1; i >= 0; i-- {
		parent := nodes[i]
		h := sha512.New384()
		for _, child := range parent.Children {
			if child != nil {
				h.Write(child.hash384[:])
			} else {
				h.Write(empty[:])
			}
		}
		copy(parent.hash384[:], h.Sum(nil))
		copy(parent.Hash[:], parent.hash384[:32])
	}
}

// RootHash returns the 32-byte mesh consistency prefix of the Merkle root.
func (t *MerkleTree) RootHash() [32]byte {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.root.Hash
}

// RootHash384 returns the full 48-byte CNSA 2.0 SHA-384 Merkle root digest.
func (t *MerkleTree) RootHash384() [48]byte {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.root.hash384
}

// GetNode retrieves the hash and child hashes for a node at the specified path.
func (t *MerkleTree) GetNode(path []int) (hash [32]byte, children [][32]byte, found bool) {
	t.mu.RLock()
	defer t.mu.RUnlock()

	node := t.root
	for _, slot := range path {
		if node.Children[slot] == nil {
			return [32]byte{}, nil, false
		}
		node = node.Children[slot]
	}

	childHashes := make([][32]byte, MerkleFanout)
	for i, child := range node.Children {
		if child != nil {
			childHashes[i] = child.Hash
		}
	}
	return node.Hash, childHashes, true
}

func (t *MerkleTree) getPath(id VectorID) []int {
	path := make([]int, MerkleDepth)
	val := uint32(id)
	for i := 0; i < MerkleDepth; i++ {
		path[MerkleDepth-1-i] = int(val % MerkleFanout)
		val /= MerkleFanout
	}
	return path
}
