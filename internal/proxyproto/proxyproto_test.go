package proxyproto

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"testing"
	"time"
)

type addrPipeConn struct {
	net.Conn
	remote net.Addr
	local  net.Addr
}

func (c *addrPipeConn) RemoteAddr() net.Addr { return c.remote }
func (c *addrPipeConn) LocalAddr() net.Addr  { return c.local }

func TestProxyProtocolV2IPv4IPv6LocalUntrustedAndFailClosed(t *testing.T) {
	trusted, err := ParseTrustedCIDRs("10.0.0.0/8, 2001:db8:1::/48, 127.0.0.1")
	if err != nil {
		t.Fatalf("ParseTrustedCIDRs failed: %v", err)
	}
	if _, err := ParseTrustedCIDRs("999.999.999.999/32"); err == nil {
		t.Fatalf("expected invalid CIDR to fail")
	}

	// 1. Untrusted peer: must NOT consume any bytes and must NOT spoof IP even if client sends PROXY v2 bytes!
	c1, s1 := net.Pipe()
	defer c1.Close()
	defer s1.Close()
	untrustedSrv := &addrPipeConn{
		Conn:   s1,
		remote: &net.TCPAddr{IP: net.ParseIP("198.51.100.77"), Port: 41000},
		local:  &net.TCPAddr{IP: net.ParseIP("10.0.0.5"), Port: 5876},
	}
	spoofHdr, _ := BuildV2Header(false,
		&net.TCPAddr{IP: net.ParseIP("127.0.0.1"), Port: 50000},
		&net.TCPAddr{IP: net.ParseIP("10.0.0.5"), Port: 5876},
	)
	go func() {
		_, _ = c1.Write(append(spoofHdr, []byte("HELLO")...))
	}()
	wrapped1, err := ReadAndWrap(untrustedSrv, trusted, 200*time.Millisecond)
	if err != nil {
		t.Fatalf("untrusted ReadAndWrap should return untouched conn, got err: %v", err)
	}
	if wrapped1.RemoteAddr().String() != "198.51.100.77:41000" {
		t.Fatalf("untrusted peer spoofed RemoteAddr: %s", wrapped1.RemoteAddr())
	}
	// Verify all bytes remain unread on stream
	buf := make([]byte, len(spoofHdr)+5)
	if _, err := io.ReadFull(wrapped1, buf); err != nil || !bytes.HasSuffix(buf, []byte("HELLO")) {
		t.Fatalf("untrusted ReadAndWrap consumed stream bytes! err=%v", err)
	}

	// 2. Trusted peer + IPv4 PROXY v2 header -> reports exact client IP:Port and preserves trailing TLS/app bytes
	c2, s2 := net.Pipe()
	defer c2.Close()
	defer s2.Close()
	trustedSrv := &addrPipeConn{
		Conn:   s2,
		remote: &net.TCPAddr{IP: net.ParseIP("10.10.1.2"), Port: 33221},
		local:  &net.TCPAddr{IP: net.ParseIP("10.10.1.9"), Port: 5876},
	}
	v4Hdr, err := BuildV2Header(false,
		&net.TCPAddr{IP: net.ParseIP("203.0.113.42"), Port: 54321},
		&net.TCPAddr{IP: net.ParseIP("198.51.100.1"), Port: 5876},
	)
	if err != nil {
		t.Fatalf("BuildV2Header IPv4 failed: %v", err)
	}
	go func() {
		_, _ = c2.Write(append(v4Hdr, []byte("TLS_CLIENT_HELLO")...))
	}()
	wrapped2, err := ReadAndWrap(trustedSrv, trusted, 500*time.Millisecond)
	if err != nil {
		t.Fatalf("trusted IPv4 ReadAndWrap failed: %v", err)
	}
	if wrapped2.RemoteAddr().String() != "203.0.113.42:54321" {
		t.Fatalf("expected RemoteAddr=203.0.113.42:54321, got %s", wrapped2.RemoteAddr())
	}
	trailing := make([]byte, len("TLS_CLIENT_HELLO"))
	if _, err := io.ReadFull(wrapped2, trailing); err != nil || string(trailing) != "TLS_CLIENT_HELLO" {
		t.Fatalf("trailing stream bytes corrupted after PROXY v2: %q err=%v", string(trailing), err)
	}

	// 3. Trusted peer + IPv6 PROXY v2 header
	c3, s3 := net.Pipe()
	defer c3.Close()
	defer s3.Close()
	trustedSrv6 := &addrPipeConn{
		Conn:   s3,
		remote: &net.TCPAddr{IP: net.ParseIP("2001:db8:1::9"), Port: 44000},
		local:  &net.TCPAddr{IP: net.ParseIP("2001:db8:1::1"), Port: 5876},
	}
	v6Hdr, err := BuildV2Header(false,
		&net.TCPAddr{IP: net.ParseIP("2001:db8:abcd::88"), Port: 60123},
		&net.TCPAddr{IP: net.ParseIP("2001:db8:1::1"), Port: 5876},
	)
	if err != nil {
		t.Fatalf("BuildV2Header IPv6 failed: %v", err)
	}
	go func() {
		_, _ = c3.Write(v6Hdr)
	}()
	wrapped3, err := ReadAndWrap(trustedSrv6, trusted, 500*time.Millisecond)
	if err != nil {
		t.Fatalf("trusted IPv6 ReadAndWrap failed: %v", err)
	}
	if wrapped3.RemoteAddr().String() != "[2001:db8:abcd::88]:60123" {
		t.Fatalf("expected IPv6 RemoteAddr=[2001:db8:abcd::88]:60123, got %s", wrapped3.RemoteAddr())
	}

	// 4. Trusted peer + LOCAL command (healthcheck) keeps proxy RemoteAddr
	c4, s4 := net.Pipe()
	defer c4.Close()
	defer s4.Close()
	localHdr, _ := BuildV2Header(true, nil, nil)
	go func() { _, _ = c4.Write(localHdr) }()
	wrapped4, err := ReadAndWrap(&addrPipeConn{
		Conn:   s4,
		remote: &net.TCPAddr{IP: net.ParseIP("127.0.0.1"), Port: 51111},
	}, trusted, 500*time.Millisecond)
	if err != nil || wrapped4.RemoteAddr().String() != "127.0.0.1:51111" {
		t.Fatalf("LOCAL command failed: addr=%v err=%v", wrapped4, err)
	}

	// 5. Trusted peer sending oversized (>512B) or malformed header fails closed!
	c5, s5 := net.Pipe()
	defer c5.Close()
	defer s5.Close()
	badHdr := make([]byte, 16)
	copy(badHdr[0:12], proxyV2Sig)
	badHdr[12] = 0x21
	badHdr[13] = 0x11
	binary.BigEndian.PutUint16(badHdr[14:16], 1024) // > 512B cap
	go func() { _, _ = c5.Write(badHdr) }()
	if _, err := ReadAndWrap(&addrPipeConn{
		Conn:   s5,
		remote: &net.TCPAddr{IP: net.ParseIP("10.0.0.9"), Port: 1234},
	}, trusted, 500*time.Millisecond); !errors.Is(err, ErrPayloadTooLarge) {
		t.Fatalf("expected ErrPayloadTooLarge, got %v", err)
	}
}
