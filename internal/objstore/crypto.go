package objstore

import (
	"bufio"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"strings"
)

const (
	encMagic            = "LENC"
	encVersion     byte = 0x01
	encHeaderSize       = 4 + 1 + 4 + 12 // 21 bytes: "LENC" + ver(1) + chunkSize(4 LE) + baseNonce(12)
	DefaultChunkSz      = 64 * 1024      // 64 KiB authenticated chunks (~128 KiB constant RAM footprint)
	maxChunkSz          = 16 * 1024 * 1024
)

var (
	ErrInvalidEncryptionKey = errors.New("objstore: encryption key must decode to exactly 32 bytes (AES-256)")
	ErrCorruptedCiphertext  = errors.New("objstore: encrypted stream authentication or framing failed")
	ErrTruncatedCiphertext  = errors.New("objstore: encrypted stream truncated before final authenticated chunk")
)

// ParseEncryptionKey parses a 32-byte AES-256 key from 64-char hex, base64, or raw 32-byte string.
// Returns (nil, nil) when raw is empty (encryption disabled).
func ParseEncryptionKey(raw string) ([]byte, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil, nil
	}
	if len(trimmed) == 64 {
		if b, err := hex.DecodeString(trimmed); err == nil && len(b) == 32 {
			return b, nil
		}
	}
	for _, enc := range []*base64.Encoding{base64.StdEncoding, base64.RawStdEncoding, base64.URLEncoding, base64.RawURLEncoding} {
		if b, err := enc.DecodeString(trimmed); err == nil && len(b) == 32 {
			return b, nil
		}
	}
	if len(trimmed) == 32 {
		return []byte(trimmed), nil
	}
	return nil, ErrInvalidEncryptionKey
}

func deriveChunkNonce(baseNonce [12]byte, chunkIdx uint64) [12]byte {
	var out [12]byte
	copy(out[:], baseNonce[:])
	tail := binary.BigEndian.Uint64(out[4:12])
	binary.BigEndian.PutUint64(out[4:12], tail^chunkIdx)
	return out
}

func buildChunkAAD(chunkIdx uint64, isFinal bool) [9]byte {
	var aad [9]byte
	binary.BigEndian.PutUint64(aad[0:8], chunkIdx)
	if isFinal {
		aad[8] = 0x01
	}
	return aad
}

type gcmEncryptWriter struct {
	dst        io.Writer
	gcm        cipher.AEAD
	chunkSize  int
	baseNonce  [12]byte
	wroteHdr   bool
	chunkIdx   uint64
	buf        []byte
	cipherScratch []byte
	closed     bool
}

// NewEncryptWriter wraps dst in a chunked AES-256-GCM authenticated streaming encoder ("LENC" v1).
// Uses per-chunk index nonces and an explicit isFinal AAD bit on Close() to prevent truncation,
// reordering, and tampering with O(chunkSize) constant RAM.
func NewEncryptWriter(dst io.Writer, key []byte, chunkSize int) (io.WriteCloser, error) {
	if len(key) != 32 {
		return nil, ErrInvalidEncryptionKey
	}
	if chunkSize <= 0 {
		chunkSize = DefaultChunkSz
	}
	if chunkSize > maxChunkSz {
		return nil, fmt.Errorf("objstore: chunkSize %d exceeds max %d", chunkSize, maxChunkSz)
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	var nonce [12]byte
	if _, err := io.ReadFull(rand.Reader, nonce[:]); err != nil {
		return nil, err
	}
	return &gcmEncryptWriter{
		dst:           dst,
		gcm:           gcm,
		chunkSize:     chunkSize,
		baseNonce:     nonce,
		buf:           make([]byte, 0, chunkSize+4096),
		cipherScratch: make([]byte, 0, chunkSize+gcm.Overhead()),
	}, nil
}

func (w *gcmEncryptWriter) ensureHeader() error {
	if w.wroteHdr {
		return nil
	}
	var hdr [encHeaderSize]byte
	copy(hdr[0:4], encMagic)
	hdr[4] = encVersion
	binary.LittleEndian.PutUint32(hdr[5:9], uint32(w.chunkSize))
	copy(hdr[9:21], w.baseNonce[:])
	if _, err := w.dst.Write(hdr[:]); err != nil {
		return err
	}
	w.wroteHdr = true
	return nil
}

func (w *gcmEncryptWriter) flushChunk(plain []byte, isFinal bool) error {
	if err := w.ensureHeader(); err != nil {
		return err
	}
	nonce := deriveChunkNonce(w.baseNonce, w.chunkIdx)
	aad := buildChunkAAD(w.chunkIdx, isFinal)
	sealed := w.gcm.Seal(w.cipherScratch[:0], nonce[:], plain, aad[:])
	w.cipherScratch = sealed[:0]

	var lenBuf [4]byte
	binary.LittleEndian.PutUint32(lenBuf[:], uint32(len(sealed)))
	if _, err := w.dst.Write(lenBuf[:]); err != nil {
		return err
	}
	if _, err := w.dst.Write(sealed); err != nil {
		return err
	}
	w.chunkIdx++
	return nil
}

func (w *gcmEncryptWriter) Write(p []byte) (int, error) {
	if w.closed {
		return 0, errors.New("objstore: write to closed encrypt writer")
	}
	if len(p) == 0 {
		return 0, nil
	}
	w.buf = append(w.buf, p...)
	// Keep at least 1 byte buffered so Close() always seals the true final chunk with isFinal=true!
	for len(w.buf) > w.chunkSize {
		if err := w.flushChunk(w.buf[:w.chunkSize], false); err != nil {
			return 0, err
		}
		remaining := len(w.buf) - w.chunkSize
		copy(w.buf[:remaining], w.buf[w.chunkSize:])
		w.buf = w.buf[:remaining]
	}
	return len(p), nil
}

func (w *gcmEncryptWriter) Close() error {
	if w.closed {
		return nil
	}
	w.closed = true
	err := w.flushChunk(w.buf, true)
	w.buf = nil
	return err
}

type gcmDecryptReader struct {
	br        *bufio.Reader
	gcm       cipher.AEAD
	chunkSize uint32
	baseNonce [12]byte
	readHdr   bool
	chunkIdx  uint64
	sawFinal  bool
	plainBuf  []byte
	plainPos  int
	cipherBuf []byte
}

// NewDecryptReader wraps src in a streaming AES-256-GCM authenticated decoder ("LENC" v1),
// verifying per-chunk authenticity, ordering, and anti-truncation final-chunk framing.
func NewDecryptReader(src io.Reader, key []byte) (io.Reader, error) {
	if len(key) != 32 {
		return nil, ErrInvalidEncryptionKey
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	return &gcmDecryptReader{
		br:  bufio.NewReaderSize(src, DefaultChunkSz+1024),
		gcm: gcm,
	}, nil
}

func (r *gcmDecryptReader) ensureHeader() error {
	if r.readHdr {
		return nil
	}
	var hdr [encHeaderSize]byte
	if _, err := io.ReadFull(r.br, hdr[:]); err != nil {
		return fmt.Errorf("%w: failed reading LENC header: %v", ErrCorruptedCiphertext, err)
	}
	if string(hdr[0:4]) != encMagic || hdr[4] != encVersion {
		return fmt.Errorf("%w: invalid LENC magic or version", ErrCorruptedCiphertext)
	}
	csz := binary.LittleEndian.Uint32(hdr[5:9])
	if csz == 0 || csz > maxChunkSz {
		return fmt.Errorf("%w: invalid LENC chunk size %d", ErrCorruptedCiphertext, csz)
	}
	r.chunkSize = csz
	copy(r.baseNonce[:], hdr[9:21])
	r.readHdr = true
	return nil
}

func (r *gcmDecryptReader) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	if r.plainPos < len(r.plainBuf) {
		n := copy(p, r.plainBuf[r.plainPos:])
		r.plainPos += n
		return n, nil
	}
	if r.sawFinal {
		return 0, io.EOF
	}
	if err := r.ensureHeader(); err != nil {
		return 0, err
	}

	var lenBuf [4]byte
	if _, err := io.ReadFull(r.br, lenBuf[:]); err != nil {
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			return 0, ErrTruncatedCiphertext
		}
		return 0, err
	}
	cLen := binary.LittleEndian.Uint32(lenBuf[:])
	maxCipher := r.chunkSize + uint32(r.gcm.Overhead())
	if cLen < uint32(r.gcm.Overhead()) || cLen > maxCipher {
		return 0, fmt.Errorf("%w: invalid ciphertext chunk length %d", ErrCorruptedCiphertext, cLen)
	}
	if cap(r.cipherBuf) < int(cLen) {
		r.cipherBuf = make([]byte, cLen)
	} else {
		r.cipherBuf = r.cipherBuf[:cLen]
	}
	if _, err := io.ReadFull(r.br, r.cipherBuf); err != nil {
		return 0, fmt.Errorf("%w: truncated ciphertext chunk: %v", ErrTruncatedCiphertext, err)
	}

	// Peek 1 byte to determine if more chunks follow or if we reached stream EOF.
	_, peekErr := r.br.Peek(1)
	isAtEOF := errors.Is(peekErr, io.EOF)
	if peekErr != nil && !isAtEOF {
		return 0, peekErr
	}

	nonce := deriveChunkNonce(r.baseNonce, r.chunkIdx)
	aad := buildChunkAAD(r.chunkIdx, isAtEOF)
	opened, err := r.gcm.Open(r.plainBuf[:0], nonce[:], r.cipherBuf, aad[:])
	if err != nil {
		if isAtEOF {
			return 0, fmt.Errorf("%w: final chunk authentication failed (truncated or tampered): %v", ErrTruncatedCiphertext, err)
		}
		return 0, fmt.Errorf("%w: chunk %d authentication failed: %v", ErrCorruptedCiphertext, r.chunkIdx, err)
	}
	r.chunkIdx++
	if isAtEOF {
		r.sawFinal = true
	}
	r.plainBuf = opened
	r.plainPos = 0

	if len(r.plainBuf) == 0 && r.sawFinal {
		return 0, io.EOF
	}
	n := copy(p, r.plainBuf)
	r.plainPos = n
	return n, nil
}
