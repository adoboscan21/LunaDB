package protocol

import (
	"bytes"
	"encoding/binary"
	"strings"
	"testing"
)

func TestDeleteManyRejectsUntrustedHugeKeysCountWithoutOOM(t *testing.T) {
	var raw bytes.Buffer
	var lenBuf [4]byte
	ByteOrder.PutUint32(lenBuf[:], uint32(len("users")))
	raw.Write(lenBuf[:])
	raw.WriteString("users")
	// Atacante declara 0xFFFFFFFF llaves (4.29 mil millones) sin enviar más bytes (P0-10).
	var hugeCount [4]byte
	ByteOrder.PutUint32(hugeCount[:], 0xFFFFFFFF)
	raw.Write(hugeCount[:])

	_, _, err := ReadCollectionItemDeleteManyCommand(bytes.NewReader(raw.Bytes()))
	if err == nil || !strings.Contains(err.Error(), "exceeds maximum allowed limit") {
		t.Fatalf("expected huge keysCount rejection, got err=%v", err)
	}

	_, err = ReadCommandPayload(bytes.NewReader(raw.Bytes()), CmdCollectionItemDeleteMany)
	if err == nil || !strings.Contains(err.Error(), "exceeds maximum allowed limit") {
		t.Fatalf("expected ReadCommandPayload to reject huge keysCount, got err=%v", err)
	}
}

func TestOversizedAuthAndStringHeadersDoNotPreallocateHugeBuffers(t *testing.T) {
	// 1. En AUTH, un usuario > MaxAuthFieldLen (1024) debe rechazarse inmediatamente sin asignar 32 MB.
	var authBuf bytes.Buffer
	_ = binary.Write(&authBuf, ByteOrder, uint32(2048))
	authBuf.Write(bytes.Repeat([]byte("a"), 16))

	if _, _, err := ReadAuthenticateCommand(&authBuf); err == nil {
		t.Fatalf("expected oversized AUTH username to be rejected")
	}

	// 2. Cabecera declarando 30 MB pero enviando solo 10 bytes debe fallar con EOF sin pre-asignar 30 MB.
	var truncBuf bytes.Buffer
	_ = binary.Write(&truncBuf, ByteOrder, uint32(30*1024*1024))
	truncBuf.WriteString("short-body")

	if _, err := ReadString(&truncBuf); err == nil {
		t.Fatalf("expected truncated large string to fail with unexpected EOF")
	}
}

func TestProtocolCommandsRoundTrip(t *testing.T) {
	var buf bytes.Buffer

	if err := WriteCollectionItemSetCommand(&buf, "orders", "ord-1", []byte{0x05, 0x00, 0x00, 0x00, 0x00}); err != nil {
		t.Fatalf("WriteCollectionItemSetCommand failed: %v", err)
	}
	cmd, err := ReadCommandType(&buf)
	if err != nil || cmd != CmdCollectionItemSet {
		t.Fatalf("ReadCommandType mismatch: cmd=%v err=%v", cmd, err)
	}
	col, key, val, err := ReadCollectionItemSetCommand(&buf)
	if err != nil || col != "orders" || key != "ord-1" || len(val) != 5 {
		t.Fatalf("ReadCollectionItemSetCommand mismatch: col=%s key=%s len=%d err=%v", col, key, len(val), err)
	}

	buf.Reset()
	if err := WriteCollectionItemDeleteManyCommand(&buf, "orders", []string{"k1", "k2", "k3"}); err != nil {
		t.Fatalf("WriteCollectionItemDeleteManyCommand failed: %v", err)
	}
	cmd, _ = ReadCommandType(&buf)
	if cmd != CmdCollectionItemDeleteMany {
		t.Fatalf("expected CmdCollectionItemDeleteMany, got %v", cmd)
	}
	col, keys, err := ReadCollectionItemDeleteManyCommand(&buf)
	if err != nil || col != "orders" || len(keys) != 3 || keys[2] != "k3" {
		t.Fatalf("ReadCollectionItemDeleteManyCommand mismatch: col=%s keys=%v err=%v", col, keys, err)
	}
}

func FuzzReadCommandPayload(f *testing.F) {
	f.Add(byte(CmdAuthenticate), []byte{4, 0, 0, 0, 'r', 'o', 'o', 't', 4, 0, 0, 0, 'p', 'a', 's', 's'})
	f.Add(byte(CmdCollectionItemDeleteMany), []byte{1, 0, 0, 0, 'c', 0xFF, 0xFF, 0xFF, 0xFF})
	f.Add(byte(CmdCollectionUpdateWhere), []byte{3, 0, 0, 0, 'c', 'o', 'l', 0, 0, 0, 0, 0, 0, 0, 0})
	f.Add(byte(255), []byte{1, 2, 3, 4, 5})

	f.Fuzz(func(t *testing.T, cmdByte byte, payload []byte) {
		cmd := CommandType(cmdByte)
		r := bytes.NewReader(payload)
		_, _ = ReadCommandPayload(r, cmd)

		// También probar los lectores directos individuales frente a entradas arbitrarias.
		switch cmd {
		case CmdAuthenticate:
			_, _, _ = ReadAuthenticateCommand(bytes.NewReader(payload))
		case CmdCollectionItemSet:
			_, _, _, _ = ReadCollectionItemSetCommand(bytes.NewReader(payload))
		case CmdCollectionItemDeleteMany:
			_, _, _ = ReadCollectionItemDeleteManyCommand(bytes.NewReader(payload))
		case CmdCollectionUpdateWhere:
			_, _, _, _ = ReadCollectionUpdateWhereCommand(bytes.NewReader(payload))
		case CmdUserCreate:
			_, _, _, _ = ReadUserCreateCommand(bytes.NewReader(payload))
		}
	})
}
