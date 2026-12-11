package objstore

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"time"
)

const (
	sigV4Algorithm = "AWS4-HMAC-SHA256"
	sigV4Service   = "s3"
	sigV4Term      = "aws4_request"
)

// Sha256Hex returns the lowercase hex-encoded SHA-256 digest of data.
func Sha256Hex(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func hmacSHA256(key []byte, data string) []byte {
	mac := hmac.New(sha256.New, key)
	_, _ = mac.Write([]byte(data))
	return mac.Sum(nil)
}

// DeriveSigV4SigningKey derives the scoped AWS Signature Version 4 signing key.
func DeriveSigV4SigningKey(secretKey, dateStamp, region, service string) []byte {
	kDate := hmacSHA256([]byte("AWS4"+secretKey), dateStamp)
	kRegion := hmacSHA256(kDate, region)
	kService := hmacSHA256(kRegion, service)
	return hmacSHA256(kService, sigV4Term)
}

// URIEncodeSigV4 implements RFC 3986 / AWS SigV4 URI encoding.
// Unreserved characters: A-Z, a-z, 0-9, '_', '-', '~', '.' (and '/' when encodeSlash is false).
func URIEncodeSigV4(raw string, encodeSlash bool) string {
	var sb strings.Builder
	sb.Grow(len(raw) + 8)
	for i := 0; i < len(raw); i++ {
		c := raw[i]
		if (c >= 'A' && c <= 'Z') ||
			(c >= 'a' && c <= 'z') ||
			(c >= '0' && c <= '9') ||
			c == '_' || c == '-' || c == '~' || c == '.' {
			sb.WriteByte(c)
		} else if c == '/' && !encodeSlash {
			sb.WriteByte('/')
		} else {
			fmt.Fprintf(&sb, "%%%02X", c)
		}
	}
	return sb.String()
}

func canonicalURI(u *url.URL) string {
	p := u.Path
	if p == "" {
		return "/"
	}
	// Note: for S3, SigV4 requires single URI-encoding of the decoded path without collapsing consecutive slashes.
	return URIEncodeSigV4(p, false)
}

func canonicalQueryString(rawQuery string) string {
	if rawQuery == "" {
		return ""
	}
	type kv struct {
		k string
		v string
	}
	parts := strings.Split(rawQuery, "&")
	pairs := make([]kv, 0, len(parts))
	for _, part := range parts {
		if part == "" {
			continue
		}
		var rawK, rawV string
		if eq := strings.IndexByte(part, '='); eq >= 0 {
			rawK = part[:eq]
			rawV = part[eq+1:]
		} else {
			rawK = part
		}
		decK, err1 := url.QueryUnescape(rawK)
		if err1 != nil {
			decK = rawK
		}
		decV, err2 := url.QueryUnescape(rawV)
		if err2 != nil {
			decV = rawV
		}
		pairs = append(pairs, kv{
			k: URIEncodeSigV4(decK, true),
			v: URIEncodeSigV4(decV, true),
		})
	}
	sort.Slice(pairs, func(i, j int) bool {
		if pairs[i].k != pairs[j].k {
			return pairs[i].k < pairs[j].k
		}
		return pairs[i].v < pairs[j].v
	})
	var sb strings.Builder
	for i, p := range pairs {
		if i > 0 {
			sb.WriteByte('&')
		}
		sb.WriteString(p.k)
		sb.WriteByte('=')
		sb.WriteString(p.v)
	}
	return sb.String()
}

func collapseHeaderSpaces(v string) string {
	trimmed := strings.TrimSpace(v)
	if !strings.Contains(trimmed, "  ") && !strings.ContainsAny(trimmed, "\t\r\n") {
		return trimmed
	}
	fields := strings.Fields(trimmed)
	return strings.Join(fields, " ")
}

// SignRequestS3 signs an outgoing *http.Request in-place using AWS Signature Version 4 for S3/R2/MinIO.
func SignRequestS3(req *http.Request, accessKey, secretKey, region, payloadHash string, now time.Time) {
	utcNow := now.UTC()
	amzDate := utcNow.Format("20060102T150405Z")
	dateStamp := utcNow.Format("20060102")

	if region == "" {
		region = "us-east-1"
	}
	if payloadHash == "" {
		payloadHash = Sha256Hex(nil)
	}

	host := req.Host
	if host == "" && req.URL != nil {
		host = req.URL.Host
	}
	req.Host = host
	req.Header.Set("Host", host)
	req.Header.Set("X-Amz-Date", amzDate)
	req.Header.Set("X-Amz-Content-Sha256", payloadHash)

	// Collect all x-amz-* headers plus host and content-type (if set) for canonical signing.
	headerValues := make(map[string]string, len(req.Header)+1)
	headerValues["host"] = collapseHeaderSpaces(host)
	for k, vals := range req.Header {
		lk := strings.ToLower(strings.TrimSpace(k))
		if lk == "host" || lk == "content-type" || lk == "content-md5" || strings.HasPrefix(lk, "x-amz-") {
			joined := make([]string, 0, len(vals))
			for _, v := range vals {
				joined = append(joined, collapseHeaderSpaces(v))
			}
			headerValues[lk] = strings.Join(joined, ",")
		}
	}

	signedNames := make([]string, 0, len(headerValues))
	for k := range headerValues {
		signedNames = append(signedNames, k)
	}
	sort.Strings(signedNames)

	var canonHeaders strings.Builder
	for _, name := range signedNames {
		canonHeaders.WriteString(name)
		canonHeaders.WriteByte(':')
		canonHeaders.WriteString(headerValues[name])
		canonHeaders.WriteByte('\n')
	}
	signedHeadersStr := strings.Join(signedNames, ";")

	canonReq := strings.Join([]string{
		req.Method,
		canonicalURI(req.URL),
		canonicalQueryString(req.URL.RawQuery),
		canonHeaders.String(),
		signedHeadersStr,
		payloadHash,
	}, "\n")

	scope := fmt.Sprintf("%s/%s/%s/%s", dateStamp, region, sigV4Service, sigV4Term)
	stringToSign := strings.Join([]string{
		sigV4Algorithm,
		amzDate,
		scope,
		Sha256Hex([]byte(canonReq)),
	}, "\n")

	sigKey := DeriveSigV4SigningKey(secretKey, dateStamp, region, sigV4Service)
	sig := hex.EncodeToString(hmacSHA256(sigKey, stringToSign))

	authHeader := fmt.Sprintf("%s Credential=%s/%s, SignedHeaders=%s, Signature=%s",
		sigV4Algorithm, accessKey, scope, signedHeadersStr, sig)
	req.Header.Set("Authorization", authHeader)
}
