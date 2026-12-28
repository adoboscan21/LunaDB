package objstore

import (
	"bytes"
	"context"
	"io"
	"testing"
)

type zeroReadThenDoneReader struct {
	data     []byte
	offset   int
	zeroLeft int
}

func (r *zeroReadThenDoneReader) Read(p []byte) (int, error) {
	if r.offset < len(r.data) {
		n := copy(p, r.data[r.offset:])
		r.offset += n
		return n, nil
	}
	if r.zeroLeft > 0 {
		r.zeroLeft--
		return 0, nil
	}
	return 0, io.EOF
}

type zeroReadThenTailReader struct {
	head     []byte
	headOff  int
	zeroLeft int
	tail     []byte
	tailOff  int
}

func (r *zeroReadThenTailReader) Read(p []byte) (int, error) {
	if r.headOff < len(r.head) {
		n := copy(p, r.head[r.headOff:])
		r.headOff += n
		return n, nil
	}
	if r.zeroLeft > 0 {
		r.zeroLeft--
		return 0, nil
	}
	if r.tailOff < len(r.tail) {
		n := copy(p, r.tail[r.tailOff:])
		r.tailOff += n
		return n, nil
	}
	return 0, io.EOF
}

func TestUploadStreamZeroReadDoesNotInjectNullByte(t *testing.T) {
	srv, ms := startMockS3Server(t)
	client, err := NewClient(Config{
		Endpoint:       srv.URL,
		Region:         "auto",
		Bucket:         "test-bkt",
		Prefix:         "wave1",
		AccessKey:      ms.accessKey,
		SecretKey:      ms.secretKey,
		ForcePathStyle: true,
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	ctx := context.Background()
	const partSize = 1024

	// Case 1: exact partSize followed by (0, nil) reads then io.EOF -> must upload exact partSize bytes (no 0x00).
	exact := bytes.Repeat([]byte{'A'}, partSize)
	key1 := client.JoinKey("exact-zero-read.bin")
	n1, err := client.UploadStream(ctx, key1, &zeroReadThenDoneReader{data: exact, zeroLeft: 3}, partSize)
	if err != nil || n1 != int64(len(exact)) {
		t.Fatalf("UploadStream exact failed: n=%d err=%v", n1, err)
	}
	rc1, _, err := client.GetObject(ctx, key1)
	if err != nil {
		t.Fatalf("GetObject key1: %v", err)
	}
	got1, _ := io.ReadAll(rc1)
	_ = rc1.Close()
	if !bytes.Equal(got1, exact) {
		t.Fatalf("expected %d exact bytes without null injection, got %d bytes (last=%v)", len(exact), len(got1), got1[len(got1)-1])
	}

	// Case 2: exact partSize followed by (0, nil) reads then "BC" -> must upload exact partSize+"BC" bytes (no 0x00).
	tail := []byte("BC")
	want2 := append(append([]byte(nil), exact...), tail...)
	key2 := client.JoinKey("tail-zero-read.bin")
	n2, err := client.UploadStream(ctx, key2, &zeroReadThenTailReader{head: exact, zeroLeft: 3, tail: tail}, partSize)
	if err != nil || n2 != int64(len(want2)) {
		t.Fatalf("UploadStream tail failed: n=%d err=%v", n2, err)
	}
	rc2, _, err := client.GetObject(ctx, key2)
	if err != nil {
		t.Fatalf("GetObject key2: %v", err)
	}
	got2, _ := io.ReadAll(rc2)
	_ = rc2.Close()
	if !bytes.Equal(got2, want2) {
		t.Fatalf("expected %d bytes with tail %q (no null injection), got %d bytes (tail=%q)", len(want2), tail, len(got2), got2[partSize:])
	}
}
