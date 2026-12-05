package mesh

import (
	"bytes"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"sync"
	"sync/atomic"

	"github.com/23skdu/longbow/internal/security"
)

var gossipCryptoMagic = [4]byte{'L', 'B', 'G', 'C'}

const maxGossipReplayPeers = 4096

// GossipCrypto provides AES-256-GCM authenticated encryption and replay
// protection for UDP SWIM gossip packets.
type GossipCrypto struct {
	mu       sync.RWMutex
	aead     cipher.AEAD
	txSeq    atomic.Uint64
	seenMu   sync.Mutex
	lastSeen map[string]uint64
}

// NewGossipCrypto constructs a GossipCrypto instance from a raw 32-byte key.
func NewGossipCrypto(key []byte) (*GossipCrypto, error) {
	if len(key) != 32 {
		return nil, security.ErrInvalidKeySize
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	return &GossipCrypto{
		aead:     aead,
		lastSeen: make(map[string]uint64),
	}, nil
}

// NewGossipCryptoFromSecret derives a 32-byte UDP gossip key from secret using
// HKDF-SHA384 with domain separation.
func NewGossipCryptoFromSecret(secret string) (*GossipCrypto, error) {
	if secret == "" {
		return nil, errors.New("mesh: empty gossip secret")
	}
	key, err := security.DeriveKEKWithHKDF([]byte(secret), []byte("longbow-gossip-salt-v1"), "longbow-mesh-gossip-v1")
	if err != nil {
		return nil, err
	}
	defer security.ZeroizeBytes(key)
	return NewGossipCrypto(key)
}

// SealWire wraps an encoded gossip packet into an authenticated frame:
// [4: "LBGC"][8: seq uint64][12: nonce][ct].
func (gc *GossipCrypto) SealWire(plain []byte) ([]byte, error) {
	if gc == nil {
		return plain, nil
	}
	gc.mu.RLock()
	aead := gc.aead
	gc.mu.RUnlock()
	if aead == nil {
		return nil, errors.New("mesh: gossip crypto closed")
	}

	seq := gc.txSeq.Add(1)
	var aad [12]byte
	copy(aad[0:4], gossipCryptoMagic[:])
	binary.LittleEndian.PutUint64(aad[4:12], seq)

	nonce := make([]byte, aead.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		return nil, err
	}
	ct := aead.Seal(nil, nonce, plain, aad[:])

	out := make([]byte, 12+len(nonce)+len(ct))
	copy(out[0:12], aad[:])
	copy(out[12:12+len(nonce)], nonce)
	copy(out[12+len(nonce):], ct)
	return out, nil
}

// OpenWire verifies, replay-checks, and decrypts a sealed UDP gossip packet.
func (gc *GossipCrypto) OpenWire(wire []byte, senderAddr string) ([]byte, error) {
	if gc == nil {
		return wire, nil
	}
	gc.mu.RLock()
	aead := gc.aead
	gc.mu.RUnlock()
	if aead == nil {
		return nil, errors.New("mesh: gossip crypto closed")
	}
	ns := aead.NonceSize()
	if len(wire) < 12+ns+aead.Overhead() || !bytes.Equal(wire[:4], gossipCryptoMagic[:]) {
		return nil, errors.New("mesh: unauthenticated or malformed encrypted gossip packet")
	}

	aad := wire[0:12]
	seq := binary.LittleEndian.Uint64(wire[4:12])
	nonce := wire[12 : 12+ns]
	ct := wire[12+ns:]

	plain, err := aead.Open(nil, nonce, ct, aad)
	if err != nil {
		return nil, fmt.Errorf("mesh: gossip packet authentication failed: %w", err)
	}

	if senderAddr != "" {
		gc.seenMu.Lock()
		prev := gc.lastSeen[senderAddr]
		// Allow small out-of-order UDP jitter within a 64-packet window? Wait: strictly
		// reject exact duplicates and severely replayed packets (< prev-64).
		if prev > 64 && seq <= prev-64 {
			gc.seenMu.Unlock()
			return nil, fmt.Errorf("mesh: replayed gossip packet seq=%d from %s", seq, senderAddr)
		}
		if seq == prev {
			gc.seenMu.Unlock()
			return nil, fmt.Errorf("mesh: duplicate gossip packet seq=%d from %s", seq, senderAddr)
		}
		if seq > prev {
			if len(gc.lastSeen) >= maxGossipReplayPeers {
				for k := range gc.lastSeen {
					delete(gc.lastSeen, k)
					break
				}
			}
			gc.lastSeen[senderAddr] = seq
		}
		gc.seenMu.Unlock()
	}

	return plain, nil
}

func newOptionalGossipCrypto(secret string) *GossipCrypto {
	if secret == "" {
		return nil
	}
	gc, err := NewGossipCryptoFromSecret(secret)
	if err != nil {
		return nil
	}
	return gc
}

// SetEncryptionSecret installs or rotates the UDP gossip AEAD secret on Gossip.
func (g *Gossip) SetEncryptionSecret(secret string) error {
	if secret == "" {
		g.crypto = nil
		return nil
	}
	gc, err := NewGossipCryptoFromSecret(secret)
	if err != nil {
		return err
	}
	g.crypto = gc
	return nil
}

func (g *Gossip) sealPacketWire(pkt *Packet, dst *net.UDPAddr) error {
	buf := make([]byte, MaxPacketSize)
	n, err := EncodePacket(pkt, buf)
	if err != nil {
		return err
	}
	wire := buf[:n]
	if g.crypto != nil {
		wire, err = g.crypto.SealWire(wire)
		if err != nil {
			return err
		}
	}
	_, err = g.conn.WriteToUDP(wire, dst)
	return err
}

func (g *Gossip) decodePacketWire(raw []byte, addr *net.UDPAddr) (*Packet, error) {
	wire := raw
	if g.crypto != nil {
		var src string
		if addr != nil {
			src = addr.String()
		}
		var err error
		wire, err = g.crypto.OpenWire(raw, src)
		if err != nil {
			return nil, err
		}
	}
	return DecodePacket(wire)
}
