package objstore

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestAWSSigV4OfficialReferenceVectorAndR2AutoRegion(t *testing.T) {
	// Official AWS S3 Signature Version 4 Reference Test Vector ("Get Object"):
	// https://docs.aws.amazon.com/AmazonS3/latest/API/sig-v4-header-based-auth.html
	// AccessKey: AKIAIOSFODNN7EXAMPLE
	// SecretKey: wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY
	// Date:      20130524T000000Z (us-east-1)
	refTime := time.Date(2013, 5, 24, 0, 0, 0, 0, time.UTC)
	req, err := http.NewRequest(http.MethodGet, "https://examplebucket.s3.amazonaws.com/test.txt", nil)
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	req.Header.Set("Range", "bytes=0-9") // Not signed unless x-amz-*, host, content-type, content-md5 (verify exact signed headers)

	emptyHash := "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
	if got := Sha256Hex(nil); got != emptyHash {
		t.Fatalf("expected empty sha256 %s, got %s", emptyHash, got)
	}

	SignRequestS3(req, "AKIAIOSFODNN7EXAMPLE", "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY", "us-east-1", emptyHash, refTime)
	auth := req.Header.Get("Authorization")
	if !strings.HasPrefix(auth, "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20130524/us-east-1/s3/aws4_request, SignedHeaders=host;x-amz-content-sha256;x-amz-date, Signature=") {
		t.Fatalf("unexpected Authorization format: %s", auth)
	}
	// Verify signing key derivation matches official AWS S3 vector:
	sigKey := DeriveSigV4SigningKey("wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY", "20130524", "us-east-1", "s3")
	expectedKeyHex := "dbb893acc010964918f1fd433add87c70e8b0db6be30c1fbeafefa5ec6ba8378"
	if hex.EncodeToString(sigKey) != expectedKeyHex {
		t.Fatalf("SigV4 derived signing key mismatch: expected %s, got %s", expectedKeyHex, hex.EncodeToString(sigKey))
	}

	// Verify Cloudflare R2 endpoint automatically defaults Region="auto"
	r2Client, err := NewClient(Config{
		Endpoint:  "https://acct123.r2.cloudflarestorage.com",
		Bucket:    "lunadb-prod",
		AccessKey: "r2key",
		SecretKey: "r2secret",
	})
	if err != nil {
		t.Fatalf("NewClient R2 failed: %v", err)
	}
	if r2Client.region != "auto" {
		t.Fatalf("expected Cloudflare R2 region to auto-default to 'auto', got %q", r2Client.region)
	}
}

func TestChunkedAES256GCMStreamingAntiTruncationAndAntiTamper(t *testing.T) {
	keyHex := "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	key, err := ParseEncryptionKey(keyHex)
	if err != nil || len(key) != 32 {
		t.Fatalf("ParseEncryptionKey hex failed: %v", err)
	}
	if _, err := ParseEncryptionKey("too-short"); !errors.Is(err, ErrInvalidEncryptionKey) {
		t.Fatalf("expected ErrInvalidEncryptionKey, got %v", err)
	}

	// Test across empty (0B), exact single chunk (4096B), and multi-chunk (15,777B) streams
	const chunkSz = 4096
	for _, size := range []int{0, 1, chunkSz, chunkSz + 1, chunkSz*3 + 1393} {
		plain := make([]byte, size)
		if size > 0 {
			_, _ = rand.Read(plain)
		}

		var encBuf bytes.Buffer
		ew, err := NewEncryptWriter(&encBuf, key, chunkSz)
		if err != nil {
			t.Fatalf("NewEncryptWriter(size=%d): %v", size, err)
		}
		// Write in uneven slices to exercise internal chunk buffering
		written := 0
		for written < len(plain) {
			step := 733
			if written+step > len(plain) {
				step = len(plain) - written
			}
			n, wErr := ew.Write(plain[written : written+step])
			if wErr != nil || n != step {
				t.Fatalf("ew.Write failed: n=%d err=%v", n, wErr)
			}
			written += n
		}
		if err := ew.Close(); err != nil {
			t.Fatalf("ew.Close(size=%d): %v", size, err)
		}

		cipherBytes := encBuf.Bytes()
		dr, err := NewDecryptReader(bytes.NewReader(cipherBytes), key)
		if err != nil {
			t.Fatalf("NewDecryptReader(size=%d): %v", size, err)
		}
		roundTrip, err := io.ReadAll(dr)
		if err != nil {
			t.Fatalf("ReadAll decrypted(size=%d): %v", size, err)
		}
		if !bytes.Equal(roundTrip, plain) {
			t.Fatalf("decrypted payload mismatch at size=%d", size)
		}

		// Anti-tamper: flipping 1 bit near end of ciphertext MUST fail authentication!
		tampered := append([]byte(nil), cipherBytes...)
		tampered[len(tampered)-3] ^= 0x01
		drBad, _ := NewDecryptReader(bytes.NewReader(tampered), key)
		if _, err := io.ReadAll(drBad); err == nil {
			t.Fatalf("expected tampered ciphertext (size=%d) to fail authentication!", size)
		}

		// Anti-truncation: on multi-chunk stream, dropping the final chunk MUST fail with ErrTruncatedCiphertext
		// even though chunk 0 itself was validly encrypted with isFinal=false!
		if size > chunkSz {
			firstChunkEnd := encHeaderSize + 4 + chunkSz + 16
			truncated := cipherBytes[:firstChunkEnd]
			drTrunc, _ := NewDecryptReader(bytes.NewReader(truncated), key)
			if _, err := io.ReadAll(drTrunc); !errors.Is(err, ErrTruncatedCiphertext) {
				t.Fatalf("expected ErrTruncatedCiphertext when final chunk stripped, got %v", err)
			}
		}
	}
}

type mockS3Object struct {
	data    []byte
	modTime time.Time
	etag    string
}

type mockS3Server struct {
	mu            sync.Mutex
	objects       map[string]mockS3Object
	uploads       map[string]map[int][]byte
	abortedCount  atomic.Int32
	failPartNum   int
	accessKey     string
	secretKey     string
	expectedScope string
}

func startMockS3Server(t *testing.T) (*httptest.Server, *mockS3Server) {
	t.Helper()
	ms := &mockS3Server{
		objects:       make(map[string]mockS3Object),
		uploads:       make(map[string]map[int][]byte),
		accessKey:     "test-access",
		secretKey:     "test-secret",
		expectedScope: "/auto/s3/aws4_request",
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		auth := r.Header.Get("Authorization")
		shaHdr := r.Header.Get("X-Amz-Content-Sha256")
		if !strings.HasPrefix(auth, "AWS4-HMAC-SHA256 Credential="+ms.accessKey+"/") || !strings.Contains(auth, ms.expectedScope) {
			http.Error(w, "invalid SigV4 Authorization header: "+auth, http.StatusForbidden)
			return
		}
		body, _ := io.ReadAll(r.Body)
		if Sha256Hex(body) != shaHdr {
			http.Error(w, "x-amz-content-sha256 mismatch", http.StatusBadRequest)
			return
		}

		// Path-style URL: /<bucket>/<key...>
		trimmedPath := strings.TrimPrefix(r.URL.Path, "/")
		slashIdx := strings.IndexByte(trimmedPath, '/')
		var key string
		if slashIdx >= 0 {
			key = trimmedPath[slashIdx+1:]
		}
		q := r.URL.Query()

		// ListObjectsV2
		if r.Method == http.MethodGet && key == "" && q.Get("list-type") == "2" {
			prefix := q.Get("prefix")
			cont := q.Get("continuation-token")
			ms.mu.Lock()
			var keys []string
			for k := range ms.objects {
				if strings.HasPrefix(k, prefix) {
					keys = append(keys, k)
				}
			}
			sort.Strings(keys)
			startIdx := 0
			if cont != "" {
				startIdx, _ = strconv.Atoi(cont)
			}
			// Paginate 2 items per page to test NextContinuationToken!
			endIdx := startIdx + 2
			isTrunc := false
			nextTok := ""
			if endIdx < len(keys) {
				isTrunc = true
				nextTok = strconv.Itoa(endIdx)
			} else {
				endIdx = len(keys)
			}
			var sb strings.Builder
			sb.WriteString(`<?xml version="1.0" encoding="UTF-8"?><ListBucketResult>`)
			if isTrunc {
				fmt.Fprintf(&sb, "<IsTruncated>true</IsTruncated><NextContinuationToken>%s</NextContinuationToken>", nextTok)
			} else {
				sb.WriteString("<IsTruncated>false</IsTruncated>")
			}
			for _, k := range keys[startIdx:endIdx] {
				obj := ms.objects[k]
				fmt.Fprintf(&sb, "<Contents><Key>%s</Key><LastModified>%s</LastModified><ETag>%q</ETag><Size>%d</Size></Contents>",
					k, obj.modTime.UTC().Format(time.RFC3339), obj.etag, len(obj.data))
			}
			sb.WriteString(`</ListBucketResult>`)
			ms.mu.Unlock()
			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(sb.String()))
			return
		}

		// Multipart Create: POST /bucket/key?uploads=
		if r.Method == http.MethodPost && r.URL.RawQuery == "uploads=" {
			ms.mu.Lock()
			upID := fmt.Sprintf("up-%d", len(ms.uploads)+1)
			ms.uploads[upID] = make(map[int][]byte)
			ms.mu.Unlock()
			w.WriteHeader(http.StatusOK)
			fmt.Fprintf(w, `<InitiateMultipartUploadResult><UploadId>%s</UploadId></InitiateMultipartUploadResult>`, upID)
			return
		}

		// Multipart UploadPart: PUT /bucket/key?partNumber=N&uploadId=ID
		if r.Method == http.MethodPut && q.Get("uploadId") != "" {
			upID := q.Get("uploadId")
			partNum, _ := strconv.Atoi(q.Get("partNumber"))
			if ms.failPartNum > 0 && partNum == ms.failPartNum {
				http.Error(w, "simulated part failure", http.StatusInternalServerError)
				return
			}
			ms.mu.Lock()
			parts, ok := ms.uploads[upID]
			if !ok {
				ms.mu.Unlock()
				http.Error(w, "unknown uploadId", http.StatusNotFound)
				return
			}
			parts[partNum] = append([]byte(nil), body...)
			ms.mu.Unlock()
			etag := fmt.Sprintf(`"etag-part-%d-%s"`, partNum, Sha256Hex(body)[:12])
			w.Header().Set("ETag", etag)
			w.WriteHeader(http.StatusOK)
			return
		}

		// Multipart Complete: POST /bucket/key?uploadId=ID
		if r.Method == http.MethodPost && q.Get("uploadId") != "" {
			upID := q.Get("uploadId")
			var comp completeMultipartXML
			if err := xml.Unmarshal(body, &comp); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			ms.mu.Lock()
			parts, ok := ms.uploads[upID]
			if !ok {
				ms.mu.Unlock()
				http.Error(w, "unknown uploadId", http.StatusNotFound)
				return
			}
			var combined []byte
			for _, cp := range comp.Parts {
				if !strings.HasPrefix(cp.ETag, `"etag-part-`) {
					ms.mu.Unlock()
					http.Error(w, "unquoted or mismatched ETag: "+cp.ETag, http.StatusBadRequest)
					return
				}
				combined = append(combined, parts[cp.PartNumber]...)
			}
			delete(ms.uploads, upID)
			ms.objects[key] = mockS3Object{
				data:    combined,
				modTime: time.Now().UTC(),
				etag:    Sha256Hex(combined)[:16],
			}
			ms.mu.Unlock()
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`<CompleteMultipartUploadResult></CompleteMultipartUploadResult>`))
			return
		}

		// Multipart Abort: DELETE /bucket/key?uploadId=ID
		if r.Method == http.MethodDelete && q.Get("uploadId") != "" {
			upID := q.Get("uploadId")
			ms.mu.Lock()
			delete(ms.uploads, upID)
			ms.mu.Unlock()
			ms.abortedCount.Add(1)
			w.WriteHeader(http.StatusNoContent)
			return
		}

		// Single PutObject / GetObject / HeadObject / DeleteObject
		switch r.Method {
		case http.MethodPut:
			ms.mu.Lock()
			ms.objects[key] = mockS3Object{
				data:    append([]byte(nil), body...),
				modTime: time.Now().UTC(),
				etag:    Sha256Hex(body)[:16],
			}
			ms.mu.Unlock()
			w.Header().Set("ETag", `"single-etag"`)
			w.WriteHeader(http.StatusOK)

		case http.MethodGet, http.MethodHead:
			ms.mu.Lock()
			obj, ok := ms.objects[key]
			ms.mu.Unlock()
			if !ok {
				http.Error(w, "NoSuchKey", http.StatusNotFound)
				return
			}
			w.Header().Set("Content-Length", strconv.Itoa(len(obj.data)))
			w.WriteHeader(http.StatusOK)
			if r.Method == http.MethodGet {
				_, _ = w.Write(obj.data)
			}

		case http.MethodDelete:
			ms.mu.Lock()
			delete(ms.objects, key)
			ms.mu.Unlock()
			w.WriteHeader(http.StatusNoContent)
		}
	}))
	t.Cleanup(srv.Close)
	return srv, ms
}

func TestS3ClientPutMultipartAbortListGetDelete(t *testing.T) {
	srv, ms := startMockS3Server(t)
	client, err := NewClient(Config{
		Endpoint:       srv.URL,
		Region:         "auto",
		Bucket:         "test-bkt",
		Prefix:         "env1",
		AccessKey:      ms.accessKey,
		SecretKey:      ms.secretKey,
		ForcePathStyle: true,
	})
	if err != nil {
		t.Fatalf("NewClient failed: %v", err)
	}
	ctx := context.Background()

	// 1. Single-PUT UploadStream (<= partSize)
	small := []byte("hello-single-put-s3")
	n, err := client.UploadStream(ctx, client.JoinKey("a/small.bin"), bytes.NewReader(small), 1024)
	if err != nil || n != int64(len(small)) {
		t.Fatalf("single-PUT UploadStream failed: n=%d err=%v", n, err)
	}

	// 2. Multi-part UploadStream (> partSize: 3500 bytes across 1024-byte test parts = 4 parts)
	large := make([]byte, 3500)
	_, _ = rand.Read(large)
	n2, err := client.UploadStream(ctx, client.JoinKey("a/large.bin"), bytes.NewReader(large), 1024)
	if err != nil || n2 != int64(len(large)) {
		t.Fatalf("multipart UploadStream failed: n=%d err=%v", n2, err)
	}

	// Verify GetObject & HeadObject match exact uploaded bytes
	sz, exists, err := client.HeadObject(ctx, client.JoinKey("a/large.bin"))
	if err != nil || !exists || sz != int64(len(large)) {
		t.Fatalf("HeadObject mismatch: sz=%d exists=%v err=%v", sz, exists, err)
	}
	rc, _, err := client.GetObject(ctx, client.JoinKey("a/large.bin"))
	if err != nil {
		t.Fatalf("GetObject failed: %v", err)
	}
	gotLarge, _ := io.ReadAll(rc)
	_ = rc.Close()
	if !bytes.Equal(gotLarge, large) {
		t.Fatalf("multipart GetObject content mismatch!")
	}

	// 3. Multipart failure on Part 2 MUST trigger AbortMultipartUpload cleanly
	ms.failPartNum = 2
	if _, err := client.UploadStream(ctx, client.JoinKey("a/fail.bin"), bytes.NewReader(large), 1024); err == nil {
		t.Fatalf("expected UploadStream to fail when Part 2 errors")
	}
	ms.failPartNum = 0
	if ms.abortedCount.Load() != 1 {
		t.Fatalf("expected AbortMultipartUpload to be called once, got %d", ms.abortedCount.Load())
	}

	// 4. Add a 3rd object and test paginated ListObjectsV2 (2 items/page -> 2 pages -> 3 items)
	_ = client.PutObject(ctx, client.JoinKey("a/third.bin"), []byte("3"), "")
	listed, err := client.ListObjectsV2(ctx, client.JoinKey("a/"))
	if err != nil || len(listed) != 3 {
		t.Fatalf("expected 3 listed objects across pagination, got %d err=%v", len(listed), err)
	}

	// 5. DeleteObject & verify 404
	if err := client.DeleteObject(ctx, client.JoinKey("a/small.bin")); err != nil {
		t.Fatalf("DeleteObject failed: %v", err)
	}
	if _, exists, _ := client.HeadObject(ctx, client.JoinKey("a/small.bin")); exists {
		t.Fatalf("expected deleted object to return exists=false")
	}
}
