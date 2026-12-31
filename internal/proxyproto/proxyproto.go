package proxyproto

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"time"
)

// PROXY protocol v2 12-byte signature defined by the HAProxy specification.
var proxyV2Sig = []byte{0x0D, 0x0A, 0x0D, 0x0A, 0x00, 0x0D, 0x0A, 0x51, 0x55, 0x49, 0x54, 0x0A}

const (
	// MaxProxyV2PayloadLen caps the variable address+TLV section of a PROXY v2 header (anti-OOM).
	MaxProxyV2PayloadLen = 512
	// DefaultReadTimeout enforces fail-closed header reading from trusted proxy peers.
	DefaultReadTimeout = 2 * time.Second
)

var (
	ErrInvalidHeader   = errors.New("proxyproto: invalid PROXY protocol v2 header")
	ErrPayloadTooLarge = errors.New("proxyproto: PROXY v2 payload exceeds 512-byte limit")
)

// ParseTrustedCIDRs parses a comma-separated list of IPv4/IPv6 CIDR blocks (or single IPs).
func ParseTrustedCIDRs(csv string) ([]*net.IPNet, error) {
	trimmed := strings.TrimSpace(csv)
	if trimmed == "" {
		return nil, nil
	}
	parts := strings.Split(trimmed, ",")
	nets := make([]*net.IPNet, 0, len(parts))
	for _, p := range parts {
		s := strings.TrimSpace(p)
		if s == "" {
			continue
		}
		if !strings.Contains(s, "/") {
			ip := net.ParseIP(s)
			if ip == nil {
				return nil, fmt.Errorf("proxyproto: invalid IP or CIDR %q", s)
			}
			if ip4 := ip.To4(); ip4 != nil {
				s = ip4.String() + "/32"
			} else {
				s = ip.String() + "/128"
			}
		}
		_, ipNet, err := net.ParseCIDR(s)
		if err != nil {
			return nil, fmt.Errorf("proxyproto: invalid CIDR %q: %w", s, err)
		}
		nets = append(nets, ipNet)
	}
	return nets, nil
}

// IsTrustedAddr reports whether addr belongs to any CIDR in trusted.
func IsTrustedAddr(addr net.Addr, trusted []*net.IPNet) bool {
	if len(trusted) == 0 || addr == nil {
		return false
	}
	var ip net.IP
	switch a := addr.(type) {
	case *net.TCPAddr:
		ip = a.IP
	default:
		if host, _, err := net.SplitHostPort(addr.String()); err == nil {
			ip = net.ParseIP(host)
		} else {
			ip = net.ParseIP(addr.String())
		}
	}
	if ip == nil {
		return false
	}
	for _, n := range trusted {
		if n.Contains(ip) {
			return true
		}
	}
	return false
}

type proxyConn struct {
	net.Conn
	realRemote net.Addr
	realLocal  net.Addr
}

func (p *proxyConn) RemoteAddr() net.Addr {
	if p.realRemote != nil {
		return p.realRemote
	}
	return p.Conn.RemoteAddr()
}

func (p *proxyConn) LocalAddr() net.Addr {
	if p.realLocal != nil {
		return p.realLocal
	}
	return p.Conn.LocalAddr()
}

func (p *proxyConn) Unwrap() net.Conn {
	return p.Conn
}

// IsWrapped reports whether conn was wrapped by ReadAndWrap / ReadAndWrapMandatory (originated behind a proxy).
func IsWrapped(conn net.Conn) bool {
	_, ok := conn.(*proxyConn)
	return ok
}

// ReadAndWrap inspects the peer TCP IP against trusted:
//   - Untrusted peer (or empty trusted list): returns conn untouched without reading any bytes
//     (preventing untrusted clients from spoofing source IPs; any PROXY header bytes will fail TLS ClientHello).
//   - Trusted peer: reads and validates a PROXY protocol v2 binary header within timeout (fail-closed)
//     BEFORE TLS handshake, returning a wrapped net.Conn reporting the true client RemoteAddr.
func ReadAndWrap(conn net.Conn, trusted []*net.IPNet, timeout time.Duration) (net.Conn, error) {
	if conn == nil || len(trusted) == 0 {
		return conn, nil
	}
	if !IsTrustedAddr(conn.RemoteAddr(), trusted) {
		return conn, nil
	}
	return ReadAndWrapMandatory(conn, timeout)
}

// ReadAndWrapMandatory unconditionally reads and validates a PROXY protocol v2 binary header
// (LOCAL or PROXY) within timeout before TLS handshake. Designed for dedicated trusted listeners
// such as LUNADB_PROXY_SOCKET (0660 Unix Domain Socket).
func ReadAndWrapMandatory(conn net.Conn, timeout time.Duration) (net.Conn, error) {
	if conn == nil {
		return nil, ErrInvalidHeader
	}
	if timeout <= 0 {
		timeout = DefaultReadTimeout
	}
	_ = conn.SetReadDeadline(time.Now().Add(timeout))
	defer func() {
		_ = conn.SetReadDeadline(time.Time{})
	}()

	var hdr [16]byte
	if _, err := io.ReadFull(conn, hdr[:]); err != nil {
		return nil, fmt.Errorf("%w: failed reading 16-byte header: %v", ErrInvalidHeader, err)
	}
	if !bytes.Equal(hdr[0:12], proxyV2Sig) {
		return nil, fmt.Errorf("%w: signature mismatch", ErrInvalidHeader)
	}
	verCmd := hdr[12]
	if (verCmd & 0xF0) != 0x20 {
		return nil, fmt.Errorf("%w: unsupported version 0x%02x", ErrInvalidHeader, verCmd>>4)
	}
	cmd := verCmd & 0x0F
	famProto := hdr[13]
	payloadLen := int(binary.BigEndian.Uint16(hdr[14:16]))
	if payloadLen > MaxProxyV2PayloadLen {
		return nil, fmt.Errorf("%w: length=%d", ErrPayloadTooLarge, payloadLen)
	}

	var payload []byte
	if payloadLen > 0 {
		payload = make([]byte, payloadLen)
		if _, err := io.ReadFull(conn, payload); err != nil {
			return nil, fmt.Errorf("%w: truncated payload: %v", ErrInvalidHeader, err)
		}
	}

	switch cmd {
	case 0x00: // LOCAL (proxy healthcheck / self-originated connection)
		return conn, nil

	case 0x01: // PROXY
		fam := famProto & 0xF0
		proto := famProto & 0x0F
		if fam == 0x00 { // AF_UNSPEC
			return conn, nil
		}
		// Only STREAM/TCP (0x01) or UNSPEC (0x00) transport makes sense over LunaDB TCP sockets
		if proto != 0x01 && proto != 0x00 {
			return nil, fmt.Errorf("%w: unsupported transport protocol 0x%02x", ErrInvalidHeader, proto)
		}
		switch fam {
		case 0x10: // AF_INET (12 bytes: srcIP[4], dstIP[4], srcPort[2], dstPort[2])
			if len(payload) < 12 {
				return nil, fmt.Errorf("%w: AF_INET payload too short (%d < 12)", ErrInvalidHeader, len(payload))
			}
			srcIP := make(net.IP, 4)
			copy(srcIP, payload[0:4])
			dstIP := make(net.IP, 4)
			copy(dstIP, payload[4:8])
			srcPort := int(binary.BigEndian.Uint16(payload[8:10]))
			dstPort := int(binary.BigEndian.Uint16(payload[10:12]))
			return &proxyConn{
				Conn:       conn,
				realRemote: &net.TCPAddr{IP: srcIP, Port: srcPort},
				realLocal:  &net.TCPAddr{IP: dstIP, Port: dstPort},
			}, nil

		case 0x20: // AF_INET6 (36 bytes: srcIP[16], dstIP[16], srcPort[2], dstPort[2])
			if len(payload) < 36 {
				return nil, fmt.Errorf("%w: AF_INET6 payload too short (%d < 36)", ErrInvalidHeader, len(payload))
			}
			srcIP := make(net.IP, 16)
			copy(srcIP, payload[0:16])
			dstIP := make(net.IP, 16)
			copy(dstIP, payload[16:32])
			srcPort := int(binary.BigEndian.Uint16(payload[32:34]))
			dstPort := int(binary.BigEndian.Uint16(payload[34:36]))
			return &proxyConn{
				Conn:       conn,
				realRemote: &net.TCPAddr{IP: srcIP, Port: srcPort},
				realLocal:  &net.TCPAddr{IP: dstIP, Port: dstPort},
			}, nil

		default:
			return nil, fmt.Errorf("%w: unsupported address family 0x%02x", ErrInvalidHeader, fam)
		}

	default:
		return nil, fmt.Errorf("%w: unknown command 0x%02x", ErrInvalidHeader, cmd)
	}
}

// BuildV2Header constructs a valid binary PROXY protocol v2 frame (useful for tests and proxy clients).
func BuildV2Header(isLocal bool, src, dst *net.TCPAddr) ([]byte, error) {
	if isLocal {
		out := make([]byte, 16)
		copy(out[0:12], proxyV2Sig)
		out[12] = 0x20 // v2 + LOCAL
		out[13] = 0x00 // AF_UNSPEC
		return out, nil
	}
	if src == nil || dst == nil {
		out := make([]byte, 16)
		copy(out[0:12], proxyV2Sig)
		out[12] = 0x21 // v2 + PROXY
		out[13] = 0x00 // AF_UNSPEC
		return out, nil
	}
	if s4, d4 := src.IP.To4(), dst.IP.To4(); s4 != nil && d4 != nil {
		out := make([]byte, 16+12)
		copy(out[0:12], proxyV2Sig)
		out[12] = 0x21 // v2 + PROXY
		out[13] = 0x11 // AF_INET + STREAM
		binary.BigEndian.PutUint16(out[14:16], 12)
		copy(out[16:20], s4)
		copy(out[20:24], d4)
		binary.BigEndian.PutUint16(out[24:26], uint16(src.Port))
		binary.BigEndian.PutUint16(out[26:28], uint16(dst.Port))
		return out, nil
	}
	s16, d16 := src.IP.To16(), dst.IP.To16()
	if s16 == nil || d16 == nil {
		return nil, errors.New("proxyproto: invalid IP address for PROXY v2 header")
	}
	out := make([]byte, 16+36)
	copy(out[0:12], proxyV2Sig)
	out[12] = 0x21 // v2 + PROXY
	out[13] = 0x21 // AF_INET6 + STREAM
	binary.BigEndian.PutUint16(out[14:16], 36)
	copy(out[16:32], s16)
	copy(out[32:48], d16)
	binary.BigEndian.PutUint16(out[48:50], uint16(src.Port))
	binary.BigEndian.PutUint16(out[50:52], uint16(dst.Port))
	return out, nil
}
