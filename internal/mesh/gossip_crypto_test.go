package mesh

import (
	"crypto/rand"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestGossipCryptoSealOpenAndReplay(t *testing.T) {
	key := make([]byte, 32)
	_, err := rand.Read(key)
	require.NoError(t, err)

	tx, err := NewGossipCrypto(key)
	require.NoError(t, err)
	rx, err := NewGossipCrypto(key)
	require.NoError(t, err)

	plain := []byte("gossip-heartbeat-payload")
	wire, err := tx.SealWire(plain)
	require.NoError(t, err)
	require.Equal(t, gossipCryptoMagic[:], wire[:4])
	require.NotContains(t, string(wire), string(plain))

	got, err := rx.OpenWire(wire, "10.0.0.2:7946")
	require.NoError(t, err)
	require.Equal(t, plain, got)

	// Replayed packet with same sequence number must be rejected.
	_, err = rx.OpenWire(wire, "10.0.0.2:7946")
	require.Error(t, err)

	// Tampered ciphertext must fail GCM authentication.
	tampered := append([]byte(nil), wire...)
	tampered[len(tampered)-1] ^= 0xff
	_, err = rx.OpenWire(tampered, "10.0.0.2:7946")
	require.Error(t, err)

	// Unauthenticated plaintext packet must be rejected.
	_, err = rx.OpenWire(plain, "10.0.0.2:7946")
	require.Error(t, err)
}

func TestGossipEncryptedUDPExchange(t *testing.T) {
	g1 := NewGossip(&GossipConfig{
		ID:            "node-1",
		Port:          0,
		EncryptionKey: "shared-mesh-cluster-secret",
	})
	g2 := NewGossip(&GossipConfig{
		ID:            "node-2",
		Port:          0,
		EncryptionKey: "shared-mesh-cluster-secret",
	})
	require.NotNil(t, g1.crypto)
	require.NotNil(t, g2.crypto)

	// Round-trip via decodePacketWire / SealWire on encoded packet bytes.
	pkt := &Packet{
		Type:    PacketPing,
		Seq:     7,
		Payload: []byte{1, 2, 3, 4},
	}
	rawBuf := make([]byte, MaxPacketSize)
	n, err := EncodePacket(pkt, rawBuf)
	require.NoError(t, err)

	sealed, err := g1.crypto.SealWire(rawBuf[:n])
	require.NoError(t, err)

	decoded, err := g2.decodePacketWire(sealed, &net.UDPAddr{IP: net.ParseIP("127.0.0.1"), Port: 7946})
	require.NoError(t, err)
	require.Equal(t, PacketPing, decoded.Type)
	require.Equal(t, uint32(7), decoded.Seq)
	require.Equal(t, []byte{1, 2, 3, 4}, decoded.Payload)

	// Mismatched secret must fail decodePacketWire.
	wrong := NewGossip(&GossipConfig{
		ID:            "node-wrong",
		Port:          0,
		EncryptionKey: "different-secret",
	})
	_, err = wrong.decodePacketWire(sealed, &net.UDPAddr{IP: net.ParseIP("127.0.0.1"), Port: 7946})
	require.Error(t, err)
	_ = time.Second
}

func FuzzGossipCryptoOpenWire(f *testing.F) {
	f.Add([]byte("LBGC\x01\x00\x00\x00\x00\x00\x00\x00"))
	f.Add([]byte("plain-invalid-packet"))
	gc, err := NewGossipCryptoFromSecret("fuzz-gossip-secret")
	if err != nil {
		f.Fatal(err)
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > 4096 {
			return
		}
		_, _ = gc.OpenWire(data, "127.0.0.1:7946")
	})
}
