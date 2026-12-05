package storage

import (
	"bufio"
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"io"

	"github.com/23skdu/longbow/internal/security"
)

var encMagicV2 = [4]byte{'L', 'B', 'E', '2'}

const (
	lbe2FlagStream       byte   = 0x01
	lbe2DefaultChunkSize uint32 = 64 * 1024
	lbe2MaxChunkSize     uint32 = 16 * 1024 * 1024
	lbe2MaxHeaderBytes   int    = 64 * 1024
)

// EnvelopeInfo summarizes inspected LBE1/LBE2 envelope header metadata without
// decrypting payload data.
type EnvelopeInfo struct {
	Version  string `json:"version"`
	Streamed bool   `json:"streamed"`
	CipherID string `json:"cipher_id"`
	KEMID    string `json:"kem_id"`
	KDFID    string `json:"kdf_id"`
	KeyID    string `json:"key_id"`
}

// EnvelopeVersion returns "LBE2" when chunked/agile PQC envelopes are active or
// "LBE1" for legacy single-block envelopes.
func (ce *CipherEngine) EnvelopeVersion() string {
	ce.mu.RLock()
	defer ce.mu.RUnlock()
	if ce.useLBE2 {
		return "LBE2"
	}
	return "LBE1"
}

// UseLBE2 returns whether Seal/EncryptedRemoteStorage default to LBE2 envelopes.
func (ce *CipherEngine) UseLBE2() bool {
	ce.mu.RLock()
	defer ce.mu.RUnlock()
	return ce.useLBE2
}

// SetUseLBE2 toggles emitting LBE2 envelopes for newly sealed payloads while
// keeping LBE1 readable.
func (ce *CipherEngine) SetUseLBE2(enabled bool) {
	ce.mu.Lock()
	ce.useLBE2 = enabled
	ce.mu.Unlock()
}

// Suite returns the algorithm-agile CryptoSuite backing this CipherEngine.
func (ce *CipherEngine) Suite() security.CryptoSuite {
	ce.mu.RLock()
	defer ce.mu.RUnlock()
	return ce.suite
}

// Close zeros all cached DEK material in memory and closes the underlying
// KeyProvider if it exposes a Close method.
func (ce *CipherEngine) Close() {
	if ce == nil {
		return
	}
	ce.mu.Lock()
	security.ZeroizeBytes(ce.activeDEK)
	ce.activeDEK = nil
	for k, dek := range ce.dekCache {
		security.ZeroizeBytes(dek)
		delete(ce.dekCache, k)
	}
	ce.mu.Unlock()
	if closer, ok := ce.kp.(interface{ Close() }); ok {
		closer.Close()
	}
}

// SealLBE2 seals plaintext using the LBE2 agile header format, binding both
// header metadata and user aad in the AES-256-GCM authentication tag.
func (ce *CipherEngine) SealLBE2(plaintext, aad []byte) ([]byte, error) {
	ce.mu.RLock()
	dek := ce.activeDEK
	wrapped := ce.activeWrap
	suite := ce.suite
	ce.mu.RUnlock()

	header, err := encodeLBE2Header(0, suite, wrapped)
	if err != nil {
		return nil, err
	}
	block, err := aes.NewCipher(dek)
	if err != nil {
		return nil, err
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	nonce := make([]byte, aead.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		return nil, err
	}
	fullAAD := combineHeaderAAD(header, aad)
	ct := aead.Seal(nil, nonce, plaintext, fullAAD)

	out := make([]byte, len(header)+len(nonce)+len(ct))
	copy(out, header)
	copy(out[len(header):], nonce)
	copy(out[len(header)+len(nonce):], ct)
	return out, nil
}

// EncryptStream reads plaintext from r and writes an LBE2 chunked AEAD stream to w.
// Each 64 KiB chunk binds the header, user aad, 8-byte chunk index, and final-chunk flag.
func (ce *CipherEngine) EncryptStream(ctx context.Context, w io.Writer, r io.Reader, aad []byte) error {
	ce.mu.RLock()
	dek := ce.activeDEK
	wrapped := ce.activeWrap
	suite := ce.suite
	ce.mu.RUnlock()

	block, err := aes.NewCipher(dek)
	if err != nil {
		return err
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return err
	}
	header, err := encodeLBE2Header(lbe2FlagStream, suite, wrapped)
	if err != nil {
		return err
	}
	if _, err := w.Write(header); err != nil {
		return err
	}
	var chunkSizeBuf [4]byte
	binary.LittleEndian.PutUint32(chunkSizeBuf[:], lbe2DefaultChunkSize)
	if _, err := w.Write(chunkSizeBuf[:]); err != nil {
		return err
	}

	buf := make([]byte, lbe2DefaultChunkSize)
	nonce := make([]byte, aead.NonceSize())
	var chunkIdx uint64
	chunkAAD := make([]byte, len(header)+len(aad)+9)
	copy(chunkAAD, header)
	copy(chunkAAD[len(header):], aad)

	// Read 1 byte ahead or track EOF so the final frame carries isFinal=1.
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		n, readErr := readFullOrEOF(r, buf)
		if readErr != nil && !errors.Is(readErr, io.EOF) {
			return readErr
		}
		isEOF := errors.Is(readErr, io.EOF)
		var finalByte byte
		if isEOF {
			finalByte = 1
		}
		binary.LittleEndian.PutUint64(chunkAAD[len(header)+len(aad):len(header)+len(aad)+8], chunkIdx)
		chunkAAD[len(header)+len(aad)+8] = finalByte

		if _, err := rand.Read(nonce); err != nil {
			return err
		}
		ct := aead.Seal(nil, nonce, buf[:n], chunkAAD)
		var frameHdr [5]byte
		binary.LittleEndian.PutUint32(frameHdr[:4], uint32(len(ct))) // #nosec G115
		frameHdr[4] = finalByte
		if _, err := w.Write(frameHdr[:]); err != nil {
			return err
		}
		if _, err := w.Write(nonce); err != nil {
			return err
		}
		if _, err := w.Write(ct); err != nil {
			return err
		}
		if isEOF {
			break
		}
		chunkIdx++
	}
	return nil
}

// DecryptStream verifies and decrypts an LBE2 chunked stream (or single-frame LBE2/LBE1
// payload) from r into w.
func (ce *CipherEngine) DecryptStream(ctx context.Context, w io.Writer, r io.Reader, aad []byte) error {
	sr, err := ce.NewDecryptReader(ctx, r, aad)
	if err != nil {
		return err
	}
	defer func() { _ = sr.Close() }()
	_, err = io.Copy(w, sr)
	return err
}

// NewDecryptReader returns a streaming io.ReadCloser that authenticates LBE2 chunks
// incrementally with constant memory overhead. If the input uses legacy single-frame
// LBE1/LBE2, it falls back cleanly to Open.
func (ce *CipherEngine) NewDecryptReader(ctx context.Context, r io.Reader, aad []byte) (io.ReadCloser, error) {
	br := bufio.NewReaderSize(r, int(lbe2DefaultChunkSize)+1024)
	magic, err := br.Peek(4)
	if err != nil {
		return nil, fmt.Errorf("storage: read envelope magic: %w", err)
	}
	if !bytes.Equal(magic, encMagicV2[:]) {
		all, err := io.ReadAll(br)
		if err != nil {
			return nil, err
		}
		plain, err := ce.Open(ctx, all, aad)
		if err != nil {
			return nil, err
		}
		return io.NopCloser(bytes.NewReader(plain)), nil
	}

	hdr, rawHeader, err := readLBE2Header(br)
	if err != nil {
		return nil, err
	}
	if hdr.flags&lbe2FlagStream == 0 {
		rest, err := io.ReadAll(br)
		if err != nil {
			return nil, err
		}
		plain, err := ce.openV2Parsed(ctx, hdr, rawHeader, rest, aad)
		if err != nil {
			return nil, err
		}
		return io.NopCloser(bytes.NewReader(plain)), nil
	}

	var chunkSizeBuf [4]byte
	if _, err := io.ReadFull(br, chunkSizeBuf[:]); err != nil {
		return nil, fmt.Errorf("storage: truncated LBE2 chunk size: %w", err)
	}
	chunkSize := binary.LittleEndian.Uint32(chunkSizeBuf[:])
	if chunkSize == 0 || chunkSize > lbe2MaxChunkSize {
		return nil, fmt.Errorf("storage: invalid LBE2 chunk size %d", chunkSize)
	}

	dek, err := ce.resolveDEK(ctx, hdr.wrapped)
	if err != nil {
		return nil, err
	}
	block, err := aes.NewCipher(dek)
	if err != nil {
		return nil, err
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}

	chunkAAD := make([]byte, len(rawHeader)+len(aad)+9)
	copy(chunkAAD, rawHeader)
	copy(chunkAAD[len(rawHeader):], aad)

	dr := &lbe2StreamReader{
		br:        br,
		rawCloser: r,
		aead:      aead,
		chunkSize: chunkSize,
		aadBuf:    chunkAAD,
		aadPrefix: len(rawHeader) + len(aad),
	}
	// Authenticate first frame eagerly so callers receive auth/key errors on open.
	if err := dr.fillNextChunk(); err != nil {
		return nil, err
	}
	return dr, nil
}

type lbe2StreamReader struct {
	br        *bufio.Reader
	rawCloser io.Reader
	aead      cipher.AEAD
	chunkSize uint32
	aadBuf    []byte
	aadPrefix int
	chunkIdx  uint64
	plainBuf  []byte
	offset    int
	eofSeen   bool
}

func (r *lbe2StreamReader) fillNextChunk() error {
	if r.eofSeen {
		return io.EOF
	}
	var frameHdr [5]byte
	if _, err := io.ReadFull(r.br, frameHdr[:]); err != nil {
		return io.ErrUnexpectedEOF
	}
	ctLen := binary.LittleEndian.Uint32(frameHdr[:4])
	finalByte := frameHdr[4]
	if finalByte != 0 && finalByte != 1 {
		return errors.New("storage: invalid LBE2 chunk final flag")
	}
	overhead := r.aead.Overhead()
	if overhead < 0 {
		return errors.New("storage: negative AEAD overhead")
	}
	if ctLen == 0 || uint64(ctLen) > uint64(r.chunkSize)+uint64(overhead)+64 { // #nosec G115 - overhead non-negative above
		return fmt.Errorf("storage: invalid LBE2 chunk frame length %d", ctLen)
	}
	nonce := make([]byte, r.aead.NonceSize())
	if _, err := io.ReadFull(r.br, nonce); err != nil {
		return io.ErrUnexpectedEOF
	}
	ct := make([]byte, ctLen)
	if _, err := io.ReadFull(r.br, ct); err != nil {
		return io.ErrUnexpectedEOF
	}

	binary.LittleEndian.PutUint64(r.aadBuf[r.aadPrefix:r.aadPrefix+8], r.chunkIdx)
	r.aadBuf[r.aadPrefix+8] = finalByte

	plain, err := r.aead.Open(nil, nonce, ct, r.aadBuf)
	if err != nil {
		return fmt.Errorf("storage: chunk %d authentication failed: %w", r.chunkIdx, err)
	}
	r.chunkIdx++
	r.plainBuf = plain
	r.offset = 0

	if finalByte == 1 {
		// Reject any trailing unauthenticated bytes after the final chunk.
		var probe [1]byte
		if _, err := r.br.Read(probe[:]); !errors.Is(err, io.EOF) {
			return errors.New("storage: trailing data after final LBE2 chunk")
		}
		r.eofSeen = true
	}
	return nil
}

func (r *lbe2StreamReader) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	for r.offset >= len(r.plainBuf) {
		if r.eofSeen {
			return 0, io.EOF
		}
		if err := r.fillNextChunk(); err != nil {
			return 0, err
		}
	}
	n := copy(p, r.plainBuf[r.offset:])
	r.offset += n
	return n, nil
}

func (r *lbe2StreamReader) Close() error {
	if c, ok := r.rawCloser.(io.Closer); ok {
		return c.Close()
	}
	return nil
}

// InspectEnvelope parses LBE1 or LBE2 header metadata without decrypting.
func InspectEnvelope(data []byte) (EnvelopeInfo, error) {
	if len(data) < 8 {
		return EnvelopeInfo{}, errors.New("storage: envelope too short")
	}
	if bytes.Equal(data[:4], encMagic[:]) {
		pos := 4
		kLen := int(binary.LittleEndian.Uint16(data[pos : pos+2]))
		pos += 2
		if pos+kLen > len(data) {
			return EnvelopeInfo{}, errors.New("storage: truncated LBE1 header")
		}
		return EnvelopeInfo{
			Version:  "LBE1",
			CipherID: security.CipherAES256GCM,
			KEMID:    security.KEMNone,
			KDFID:    security.KDFHKDFSHA384,
			KeyID:    string(data[pos : pos+kLen]),
		}, nil
	}
	if bytes.Equal(data[:4], encMagicV2[:]) {
		hdr, _, err := readLBE2Header(bytes.NewReader(data))
		if err != nil {
			return EnvelopeInfo{}, err
		}
		return EnvelopeInfo{
			Version:  "LBE2",
			Streamed: hdr.flags&lbe2FlagStream != 0,
			CipherID: hdr.cipherID,
			KEMID:    hdr.kemID,
			KDFID:    hdr.kdfID,
			KeyID:    hdr.wrapped.KeyID,
		}, nil
	}
	return EnvelopeInfo{}, errors.New("storage: unrecognized envelope magic")
}

type parsedLBE2Header struct {
	flags    byte
	cipherID string
	kemID    string
	kdfID    string
	wrapped  security.WrappedDEK
}

func encodeLBE2Header(flags byte, suite security.CryptoSuite, wrapped security.WrappedDEK) ([]byte, error) {
	cipherID := suite.CipherID
	if cipherID == "" {
		cipherID = security.CipherAES256GCM
	}
	kemID := suite.KEMID
	if wrapped.KEMID != "" {
		kemID = wrapped.KEMID
	}
	if kemID == "" {
		kemID = security.KEMNone
	}
	kdfID := suite.KDFID
	if wrapped.KDFID != "" {
		kdfID = wrapped.KDFID
	}
	if kdfID == "" {
		kdfID = security.KDFHKDFSHA384
	}
	if len(cipherID) > 255 || len(kemID) > 255 || len(kdfID) > 255 {
		return nil, errors.New("storage: LBE2 algorithm identifier exceeds 255 bytes")
	}
	if len(wrapped.KeyID) > 65535 || len(wrapped.Ciphertext) > 65535 {
		return nil, errors.New("storage: LBE2 key/wrap exceeds uint16 length limit")
	}
	size := 4 + 1 + (1 + len(cipherID)) + (1 + len(kemID)) + (1 + len(kdfID)) + (2 + len(wrapped.KeyID)) + (2 + len(wrapped.Ciphertext))
	buf := make([]byte, size)
	pos := 0
	copy(buf[pos:pos+4], encMagicV2[:])
	pos += 4
	buf[pos] = flags
	pos++
	buf[pos] = byte(len(cipherID)) // #nosec G115 - bounded <= 255 above
	pos++
	copy(buf[pos:], cipherID)
	pos += len(cipherID)
	buf[pos] = byte(len(kemID)) // #nosec G115 - bounded <= 255 above
	pos++
	copy(buf[pos:], kemID)
	pos += len(kemID)
	buf[pos] = byte(len(kdfID)) // #nosec G115 - bounded <= 255 above
	pos++
	copy(buf[pos:], kdfID)
	pos += len(kdfID)
	binary.LittleEndian.PutUint16(buf[pos:pos+2], uint16(len(wrapped.KeyID))) // #nosec G115
	pos += 2
	copy(buf[pos:], wrapped.KeyID)
	pos += len(wrapped.KeyID)
	binary.LittleEndian.PutUint16(buf[pos:pos+2], uint16(len(wrapped.Ciphertext))) // #nosec G115
	pos += 2
	copy(buf[pos:], wrapped.Ciphertext)
	return buf, nil
}

func readLBE2Header(r io.Reader) (parsedLBE2Header, []byte, error) {
	var magic [4]byte
	if _, err := io.ReadFull(r, magic[:]); err != nil {
		return parsedLBE2Header{}, nil, err
	}
	if !bytes.Equal(magic[:], encMagicV2[:]) {
		return parsedLBE2Header{}, nil, errors.New("storage: invalid LBE2 magic")
	}
	var flagByte [1]byte
	if _, err := io.ReadFull(r, flagByte[:]); err != nil {
		return parsedLBE2Header{}, nil, io.ErrUnexpectedEOF
	}
	raw := make([]byte, 0, 128)
	raw = append(raw, magic[:]...)
	raw = append(raw, flagByte[0])

	readShortStr := func() (string, error) {
		var l [1]byte
		if _, err := io.ReadFull(r, l[:]); err != nil {
			return "", io.ErrUnexpectedEOF
		}
		raw = append(raw, l[0])
		if l[0] == 0 {
			return "", nil
		}
		b := make([]byte, int(l[0]))
		if _, err := io.ReadFull(r, b); err != nil {
			return "", io.ErrUnexpectedEOF
		}
		raw = append(raw, b...)
		return string(b), nil
	}

	cipherID, err := readShortStr()
	if err != nil {
		return parsedLBE2Header{}, nil, err
	}
	kemID, err := readShortStr()
	if err != nil {
		return parsedLBE2Header{}, nil, err
	}
	kdfID, err := readShortStr()
	if err != nil {
		return parsedLBE2Header{}, nil, err
	}

	readU16Bytes := func() ([]byte, error) {
		var lb [2]byte
		if _, err := io.ReadFull(r, lb[:]); err != nil {
			return nil, io.ErrUnexpectedEOF
		}
		n := int(binary.LittleEndian.Uint16(lb[:]))
		if len(raw)+2+n > lbe2MaxHeaderBytes {
			return nil, errors.New("storage: LBE2 header exceeds maximum size")
		}
		raw = append(raw, lb[:]...)
		b := make([]byte, n)
		if n > 0 {
			if _, err := io.ReadFull(r, b); err != nil {
				return nil, io.ErrUnexpectedEOF
			}
			raw = append(raw, b...)
		}
		return b, nil
	}

	keyIDBytes, err := readU16Bytes()
	if err != nil {
		return parsedLBE2Header{}, nil, err
	}
	wrappedCT, err := readU16Bytes()
	if err != nil {
		return parsedLBE2Header{}, nil, err
	}

	return parsedLBE2Header{
		flags:    flagByte[0],
		cipherID: cipherID,
		kemID:    kemID,
		kdfID:    kdfID,
		wrapped: security.WrappedDEK{
			KeyID:      string(keyIDBytes),
			Ciphertext: wrappedCT,
			KEMID:      kemID,
			KDFID:      kdfID,
			CipherID:   cipherID,
		},
	}, raw, nil
}

func (ce *CipherEngine) openLBE2(ctx context.Context, payload, aad []byte) ([]byte, error) {
	br := bytes.NewReader(payload)
	hdr, rawHeader, err := readLBE2Header(br)
	if err != nil {
		return nil, err
	}
	if hdr.flags&lbe2FlagStream != 0 {
		var out bytes.Buffer
		if err := ce.DecryptStream(ctx, &out, bytes.NewReader(payload), aad); err != nil {
			return nil, err
		}
		return out.Bytes(), nil
	}
	rest := payload[len(rawHeader):]
	return ce.openV2Parsed(ctx, hdr, rawHeader, rest, aad)
}

func (ce *CipherEngine) openV2Parsed(ctx context.Context, hdr parsedLBE2Header, rawHeader, body, aad []byte) ([]byte, error) {
	if hdr.cipherID != "" && hdr.cipherID != security.CipherAES256GCM {
		return nil, fmt.Errorf("storage: unsupported LBE2 cipher %q", hdr.cipherID)
	}
	dek, err := ce.resolveDEK(ctx, hdr.wrapped)
	if err != nil {
		return nil, err
	}
	block, err := aes.NewCipher(dek)
	if err != nil {
		return nil, err
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	ns := aead.NonceSize()
	if len(body) < ns {
		return nil, errors.New("storage: truncated nonce in LBE2 envelope")
	}
	return aead.Open(nil, body[:ns], body[ns:], combineHeaderAAD(rawHeader, aad))
}

func combineHeaderAAD(header, aad []byte) []byte {
	combined := make([]byte, len(header)+len(aad))
	copy(combined, header)
	copy(combined[len(header):], aad)
	return combined
}

func readFullOrEOF(r io.Reader, buf []byte) (int, error) {
	total := 0
	for total < len(buf) {
		n, err := r.Read(buf[total:])
		total += n
		if err != nil {
			return total, err
		}
	}
	return total, nil
}
