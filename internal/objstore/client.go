package objstore

import (
	"bytes"
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"
)

const (
	// DefaultPartSize is 5 MiB (minimum S3/R2 multipart upload part size).
	DefaultPartSize = 5 << 20
)

var (
	ErrObjectNotFound = errors.New("objstore: object not found (HTTP 404)")
)

// Config defines zero-dependency S3 / Cloudflare R2 / MinIO object storage credentials and routing.
type Config struct {
	Endpoint       string // Optional custom endpoint (e.g. "https://<acct>.r2.cloudflarestorage.com" or "http://minio:9000")
	Region         string // AWS region or "auto" for Cloudflare R2
	Bucket         string
	Prefix         string
	AccessKey      string
	SecretKey      string
	ForcePathStyle bool
	HTTPClient     *http.Client
	NowFunc        func() time.Time // Optional clock hook for deterministic SigV4 testing
}

// ObjectInfo describes an object returned by ListObjectsV2.
type ObjectInfo struct {
	Key          string
	Size         int64
	LastModified time.Time
	ETag         string
}

// Client is a pure-Go, zero-external-dependency AWS SigV4 object storage client compatible
// with AWS S3, Cloudflare R2 (region="auto"), and MinIO (path-style).
type Client struct {
	cfg            Config
	baseURL        *url.URL
	region         string
	forcePathStyle bool
	hc             *http.Client
}

// NewClient validates cfg and constructs an S3/R2/MinIO Client.
func NewClient(cfg Config) (*Client, error) {
	bucket := strings.TrimSpace(cfg.Bucket)
	if bucket == "" {
		return nil, errors.New("objstore: Bucket is required")
	}
	if strings.TrimSpace(cfg.AccessKey) == "" || strings.TrimSpace(cfg.SecretKey) == "" {
		return nil, errors.New("objstore: AccessKey and SecretKey are required")
	}

	region := strings.TrimSpace(cfg.Region)
	rawEndpoint := strings.TrimSpace(cfg.Endpoint)
	if region == "" {
		if strings.Contains(strings.ToLower(rawEndpoint), ".r2.cloudflarestorage.com") {
			region = "auto"
		} else {
			region = "us-east-1"
		}
	}
	if rawEndpoint == "" {
		rawEndpoint = fmt.Sprintf("https://s3.%s.amazonaws.com", region)
	} else if !strings.Contains(rawEndpoint, "://") {
		rawEndpoint = "https://" + rawEndpoint
	}
	parsed, err := url.Parse(strings.TrimRight(rawEndpoint, "/"))
	if err != nil || parsed.Host == "" {
		return nil, fmt.Errorf("objstore: invalid endpoint %q: %v", cfg.Endpoint, err)
	}

	pathStyle := cfg.ForcePathStyle
	if !pathStyle {
		hostOnly := parsed.Hostname()
		if net.ParseIP(hostOnly) != nil || parsed.Scheme == "http" || hostOnly == "localhost" {
			pathStyle = true
		}
	}

	hc := cfg.HTTPClient
	if hc == nil {
		hc = &http.Client{
			Timeout: 10 * time.Minute,
			Transport: &http.Transport{
				MaxIdleConns:        32,
				MaxIdleConnsPerHost: 16,
				IdleConnTimeout:     90 * time.Second,
			},
		}
	}

	cfg.Bucket = bucket
	cfg.Prefix = strings.Trim(cfg.Prefix, "/")
	return &Client{
		cfg:            cfg,
		baseURL:        parsed,
		region:         region,
		forcePathStyle: pathStyle,
		hc:             hc,
	}, nil
}

// Prefix returns the configured normalized key prefix (without leading/trailing slash).
func (c *Client) Prefix() string {
	if c == nil {
		return ""
	}
	return c.cfg.Prefix
}

// Bucket returns the configured bucket name.
func (c *Client) Bucket() string {
	if c == nil {
		return ""
	}
	return c.cfg.Bucket
}

// JoinKey prepends the client's configured Prefix (if non-empty) to relKey.
func (c *Client) JoinKey(relKey string) string {
	clean := strings.TrimLeft(relKey, "/")
	if c == nil || c.cfg.Prefix == "" {
		return clean
	}
	if clean == "" {
		return c.cfg.Prefix
	}
	return c.cfg.Prefix + "/" + clean
}

func (c *Client) now() time.Time {
	if c.cfg.NowFunc != nil {
		return c.cfg.NowFunc()
	}
	return time.Now().UTC()
}

func (c *Client) buildObjectURL(key string, query url.Values) *url.URL {
	u := *c.baseURL
	cleanKey := strings.TrimLeft(key, "/")
	basePath := strings.TrimRight(c.baseURL.Path, "/")

	if c.forcePathStyle {
		if cleanKey == "" {
			u.Path = basePath + "/" + c.cfg.Bucket
		} else {
			u.Path = basePath + "/" + c.cfg.Bucket + "/" + cleanKey
		}
	} else {
		u.Host = c.cfg.Bucket + "." + c.baseURL.Host
		if cleanKey == "" {
			u.Path = basePath + "/"
		} else {
			u.Path = basePath + "/" + cleanKey
		}
	}
	if len(query) > 0 {
		// Build query carefully preserving keys with empty values (e.g. ?uploads=).
		keys := make([]string, 0, len(query))
		for k := range query {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		var qParts []string
		for _, k := range keys {
			vals := query[k]
			if len(vals) == 0 {
				qParts = append(qParts, URIEncodeSigV4(k, true)+"=")
			} else {
				for _, v := range vals {
					qParts = append(qParts, URIEncodeSigV4(k, true)+"="+URIEncodeSigV4(v, true))
				}
			}
		}
		u.RawQuery = strings.Join(qParts, "&")
	}
	return &u
}

func (c *Client) doSigned(ctx context.Context, method, key string, query url.Values, body []byte, contentType string) (*http.Response, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	u := c.buildObjectURL(key, query)
	var bodyReader io.Reader
	if len(body) > 0 {
		bodyReader = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(ctx, method, u.String(), bodyReader)
	if err != nil {
		return nil, err
	}
	req.ContentLength = int64(len(body))
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	payloadHash := Sha256Hex(body)
	SignRequestS3(req, c.cfg.AccessKey, c.cfg.SecretKey, c.region, payloadHash, c.now())
	return c.hc.Do(req)
}

func readS3Err(op string, resp *http.Response) error {
	defer resp.Body.Close()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 8192))
	if resp.StatusCode == http.StatusNotFound {
		return fmt.Errorf("%w: %s (HTTP 404): %s", ErrObjectNotFound, op, strings.TrimSpace(string(raw)))
	}
	return fmt.Errorf("objstore: %s failed (HTTP %d): %s", op, resp.StatusCode, strings.TrimSpace(string(raw)))
}

// PutObject uploads a bounded byte slice atomically with SHA-256 SigV4 payload verification.
func (c *Client) PutObject(ctx context.Context, key string, data []byte, contentType string) error {
	if contentType == "" {
		contentType = "application/octet-stream"
	}
	resp, err := c.doSigned(ctx, http.MethodPut, key, nil, data, contentType)
	if err != nil {
		return err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return readS3Err("PutObject", resp)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	return nil
}

type initiateMultipartResult struct {
	XMLName  xml.Name `xml:"InitiateMultipartUploadResult"`
	UploadID string   `xml:"UploadId"`
}

type completedPartXML struct {
	PartNumber int    `xml:"PartNumber"`
	ETag       string `xml:"ETag"`
}

type completeMultipartXML struct {
	XMLName xml.Name           `xml:"CompleteMultipartUpload"`
	Parts   []completedPartXML `xml:"Part"`
}

// UploadStream streams an arbitrary-length io.Reader into S3/R2/MinIO:
//   - If total bytes <= partSize, uploads in a single atomic PutObject request (zero multipart overhead).
//   - Otherwise executes S3 Multipart Upload in partSize (default 5 MiB) chunks with per-part SHA-256
//     SigV4 signing, exact ETag preservation, and automatic AbortMultipartUpload on any failure.
func (c *Client) UploadStream(ctx context.Context, key string, r io.Reader, partSize int) (int64, error) {
	if partSize <= 0 {
		partSize = DefaultPartSize
	}
	buf := make([]byte, partSize)
	firstN, firstErr := io.ReadFull(r, buf)
	if firstErr != nil && !errors.Is(firstErr, io.EOF) && !errors.Is(firstErr, io.ErrUnexpectedEOF) {
		return 0, firstErr
	}
	// Fast single-PUT path when entire stream <= partSize!
	if errors.Is(firstErr, io.EOF) || errors.Is(firstErr, io.ErrUnexpectedEOF) {
		// Double-check EOF in case ReadFull stopped at ErrUnexpectedEOF cleanly
		if err := c.PutObject(ctx, key, buf[:firstN], "application/octet-stream"); err != nil {
			return 0, err
		}
		return int64(firstN), nil
	}

	// Peek 1 extra byte to confirm whether the stream was an exact multiple of partSize (single part!)
	var oneByte [1]byte
	extraN, extraErr := io.ReadFull(r, oneByte[:])
	if extraN == 0 && errors.Is(extraErr, io.EOF) {
		if err := c.PutObject(ctx, key, buf[:firstN], "application/octet-stream"); err != nil {
			return 0, err
		}
		return int64(firstN), nil
	}
	if extraErr != nil && !errors.Is(extraErr, io.EOF) {
		return 0, extraErr
	}

	// Stream exceeds 1 part -> Initiate Multipart Upload
	initQ := url.Values{"uploads": []string{}}
	initResp, err := c.doSigned(ctx, http.MethodPost, key, initQ, nil, "application/octet-stream")
	if err != nil {
		return 0, err
	}
	if initResp.StatusCode < 200 || initResp.StatusCode >= 300 {
		return 0, readS3Err("CreateMultipartUpload", initResp)
	}
	initBody, err := io.ReadAll(io.LimitReader(initResp.Body, 1<<20))
	_ = initResp.Body.Close()
	if err != nil {
		return 0, err
	}
	var initRes initiateMultipartResult
	if err := xml.Unmarshal(initBody, &initRes); err != nil || strings.TrimSpace(initRes.UploadID) == "" {
		return 0, fmt.Errorf("objstore: failed parsing InitiateMultipartUploadResult: %v (body=%s)", err, string(initBody))
	}
	uploadID := strings.TrimSpace(initRes.UploadID)

	abortUpload := func() {
		abortCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		q := url.Values{"uploadId": []string{uploadID}}
		if resp, aErr := c.doSigned(abortCtx, http.MethodDelete, key, q, nil, ""); aErr == nil {
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
		}
	}

	var parts []completedPartXML
	var totalWritten int64

	uploadPartFn := func(partNum int, data []byte) error {
		q := url.Values{
			"partNumber": []string{strconv.Itoa(partNum)},
			"uploadId":   []string{uploadID},
		}
		resp, uErr := c.doSigned(ctx, http.MethodPut, key, q, data, "application/octet-stream")
		if uErr != nil {
			return uErr
		}
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			return readS3Err(fmt.Sprintf("UploadPart(%d)", partNum), resp)
		}
		etag := strings.TrimSpace(resp.Header.Get("ETag"))
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		if etag == "" {
			return fmt.Errorf("objstore: missing ETag header on UploadPart(%d)", partNum)
		}
		parts = append(parts, completedPartXML{
			PartNumber: partNum,
			ETag:       etag,
		})
		totalWritten += int64(len(data))
		return nil
	}

	// Upload Part 1
	if err := uploadPartFn(1, buf[:firstN]); err != nil {
		abortUpload()
		return 0, err
	}

	// Prepare Part 2 starting with the peeked byte oneByte[0]
	partNum := 2
	buf[0] = oneByte[0]
	offset := 1

	for {
		n, rErr := io.ReadFull(r, buf[offset:])
		chunkLen := offset + n
		offset = 0

		if chunkLen > 0 {
			if err := uploadPartFn(partNum, buf[:chunkLen]); err != nil {
				abortUpload()
				return 0, err
			}
			partNum++
		}
		if errors.Is(rErr, io.EOF) || errors.Is(rErr, io.ErrUnexpectedEOF) {
			break
		}
		if rErr != nil {
			abortUpload()
			return 0, rErr
		}
	}

	// Complete Multipart Upload
	compPayload, err := xml.Marshal(completeMultipartXML{Parts: parts})
	if err != nil {
		abortUpload()
		return 0, err
	}
	compQ := url.Values{"uploadId": []string{uploadID}}
	compResp, err := c.doSigned(ctx, http.MethodPost, key, compQ, compPayload, "application/xml")
	if err != nil {
		abortUpload()
		return 0, err
	}
	if compResp.StatusCode < 200 || compResp.StatusCode >= 300 {
		err := readS3Err("CompleteMultipartUpload", compResp)
		abortUpload()
		return 0, err
	}
	compBody, _ := io.ReadAll(io.LimitReader(compResp.Body, 1<<20))
	_ = compResp.Body.Close()
	// S3/R2 can return HTTP 200 with an <Error> XML body if CompleteMultipartUpload fails asynchronously.
	if bytes.Contains(compBody, []byte("<Error>")) {
		abortUpload()
		return 0, fmt.Errorf("objstore: CompleteMultipartUpload returned S3 error XML: %s", strings.TrimSpace(string(compBody)))
	}
	return totalWritten, nil
}

// GetObject opens a streaming ReadCloser for key along with its ContentLength.
func (c *Client) GetObject(ctx context.Context, key string) (io.ReadCloser, int64, error) {
	resp, err := c.doSigned(ctx, http.MethodGet, key, nil, nil, "")
	if err != nil {
		return nil, 0, err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, 0, readS3Err("GetObject", resp)
	}
	return resp.Body, resp.ContentLength, nil
}

// HeadObject checks whether key exists and returns (sizeBytes, exists, err).
func (c *Client) HeadObject(ctx context.Context, key string) (int64, bool, error) {
	resp, err := c.doSigned(ctx, http.MethodHead, key, nil, nil, "")
	if err != nil {
		return 0, false, err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)
	if resp.StatusCode == http.StatusNotFound {
		return 0, false, nil
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return 0, false, fmt.Errorf("objstore: HeadObject failed (HTTP %d)", resp.StatusCode)
	}
	return resp.ContentLength, true, nil
}

// DeleteObject deletes key (idempotent on 204/200/404).
func (c *Client) DeleteObject(ctx context.Context, key string) error {
	resp, err := c.doSigned(ctx, http.MethodDelete, key, nil, nil, "")
	if err != nil {
		return err
	}
	if resp.StatusCode == http.StatusNotFound || (resp.StatusCode >= 200 && resp.StatusCode < 300) {
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		return nil
	}
	return readS3Err("DeleteObject", resp)
}

type listBucketResultXML struct {
	XMLName               xml.Name `xml:"ListBucketResult"`
	IsTruncated           bool     `xml:"IsTruncated"`
	NextContinuationToken string   `xml:"NextContinuationToken"`
	Contents              []struct {
		Key          string `xml:"Key"`
		LastModified string `xml:"LastModified"`
		ETag         string `xml:"ETag"`
		Size         int64  `xml:"Size"`
	} `xml:"Contents"`
}

// ListObjectsV2 lists all objects matching prefix across paginated ListObjectsV2 responses, sorted by Key.
func (c *Client) ListObjectsV2(ctx context.Context, prefix string) ([]ObjectInfo, error) {
	var all []ObjectInfo
	contToken := ""
	cleanPrefix := strings.TrimLeft(prefix, "/")

	for {
		q := url.Values{
			"list-type": []string{"2"},
		}
		if cleanPrefix != "" {
			q.Set("prefix", cleanPrefix)
		}
		if contToken != "" {
			q.Set("continuation-token", contToken)
		}
		resp, err := c.doSigned(ctx, http.MethodGet, "", q, nil, "")
		if err != nil {
			return nil, err
		}
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			return nil, readS3Err("ListObjectsV2", resp)
		}
		raw, err := io.ReadAll(io.LimitReader(resp.Body, 16<<20))
		_ = resp.Body.Close()
		if err != nil {
			return nil, err
		}
		var parsed listBucketResultXML
		if err := xml.Unmarshal(raw, &parsed); err != nil {
			return nil, fmt.Errorf("objstore: failed parsing ListBucketResult XML: %v", err)
		}
		for _, item := range parsed.Contents {
			var modTime time.Time
			if t, tErr := time.Parse(time.RFC3339Nano, strings.TrimSpace(item.LastModified)); tErr == nil {
				modTime = t
			} else if t, tErr := time.Parse(time.RFC3339, strings.TrimSpace(item.LastModified)); tErr == nil {
				modTime = t
			}
			all = append(all, ObjectInfo{
				Key:          item.Key,
				Size:         item.Size,
				LastModified: modTime,
				ETag:         strings.Trim(item.ETag, `"`),
			})
		}
		if !parsed.IsTruncated || strings.TrimSpace(parsed.NextContinuationToken) == "" {
			break
		}
		contToken = strings.TrimSpace(parsed.NextContinuationToken)
	}

	sort.Slice(all, func(i, j int) bool { return all[i].Key < all[j].Key })
	return all, nil
}
