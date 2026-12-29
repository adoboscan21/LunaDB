package handler

import (
	"bytes"
	"container/list"
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/bsontype"
	"golang.org/x/crypto/bcrypt"

	"lunadb/internal/globalconst"
	"lunadb/internal/obs"
	"lunadb/internal/protocol"
	"lunadb/internal/storage"
	"lunadb/internal/store"
)

// =========================================================================
// FAST-AUTH: HMAC-SHA256 SESSION TOKENS + GENERATION-BOUND BCRYPT LRU CACHE
// =========================================================================

const (
	defaultAuthCacheCap = 2048
	defaultTokenTTLSec  = 300
	maxTokenTTLSec      = 86400
)

type authCacheEntry struct {
	key       string
	gen       uint64
	expiresAt time.Time
}

type bcryptLRUCache struct {
	mu    sync.Mutex
	ll    *list.List
	items map[string]*list.Element
	cap   int
	ttl   time.Duration
}

var (
	authTokenSecretMu       sync.RWMutex
	authTokenSecret         []byte
	authTokenSecretExplicit bool

	authVerifyCache = &bcryptLRUCache{
		ll:    list.New(),
		items: make(map[string]*list.Element, defaultAuthCacheCap),
		cap:   defaultAuthCacheCap,
		ttl:   5 * time.Minute,
	}
)

func init() {
	// Generate an ephemeral cryptographically random 32-byte HMAC secret on startup.
	sec := make([]byte, 32)
	if _, err := rand.Read(sec); err != nil {
		panic(fmt.Sprintf("failed to initialize ephemeral HMAC secret: %v", err))
	}
	authTokenSecret = sec
}

// ConfigureAuthRuntime configures the bcrypt verification cache TTL and optional persistent HMAC token secret.
func ConfigureAuthRuntime(cacheTTL time.Duration, tokenSecret string) {
	authVerifyCache.mu.Lock()
	if cacheTTL >= 0 {
		authVerifyCache.ttl = cacheTTL
	}
	authVerifyCache.ll.Init()
	clear(authVerifyCache.items)
	authVerifyCache.mu.Unlock()

	if strings.TrimSpace(tokenSecret) != "" {
		sum := sha256.Sum256([]byte(tokenSecret))
		authTokenSecretMu.Lock()
		authTokenSecret = append([]byte(nil), sum[:]...)
		authTokenSecretExplicit = true
		authTokenSecretMu.Unlock()
	} else {
		authTokenSecretMu.Lock()
		authTokenSecretExplicit = false
		authTokenSecretMu.Unlock()
	}
}

func isTokenSecretExplicit() bool {
	authTokenSecretMu.RLock()
	defer authTokenSecretMu.RUnlock()
	return authTokenSecretExplicit
}

func setClusterTokenSecretFromDisk(sec []byte) {
	if len(sec) != 32 {
		return
	}
	changed := false
	authTokenSecretMu.Lock()
	if !authTokenSecretExplicit {
		if !hmac.Equal(authTokenSecret, sec) {
			authTokenSecret = append([]byte(nil), sec...)
			changed = true
		}
	}
	authTokenSecretMu.Unlock()
	if changed {
		clearAuthVerifyCache()
	}
}

func getTokenSecret() []byte {
	authTokenSecretMu.RLock()
	defer authTokenSecretMu.RUnlock()
	return authTokenSecret
}

func computeAuthCacheKey(username, password, storedHash string) string {
	mac := hmac.New(sha256.New, getTokenSecret())
	mac.Write([]byte(username))
	mac.Write([]byte{0x00})
	mac.Write([]byte(password))
	mac.Write([]byte{0x00})
	mac.Write([]byte(storedHash))
	return hex.EncodeToString(mac.Sum(nil))
}

func (c *bcryptLRUCache) Get(key string, currGen uint64, now time.Time) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.ttl <= 0 {
		return false
	}
	elem, ok := c.items[key]
	if !ok {
		return false
	}
	ent := elem.Value.(*authCacheEntry)
	if ent.gen != currGen || now.After(ent.expiresAt) {
		c.ll.Remove(elem)
		delete(c.items, key)
		return false
	}
	c.ll.MoveToFront(elem)
	return true
}

func (c *bcryptLRUCache) Put(key string, currGen uint64, now time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.ttl <= 0 {
		return
	}
	if elem, ok := c.items[key]; ok {
		ent := elem.Value.(*authCacheEntry)
		ent.gen = currGen
		ent.expiresAt = now.Add(c.ttl)
		c.ll.MoveToFront(elem)
		return
	}
	if c.ll.Len() >= c.cap {
		if oldest := c.ll.Back(); oldest != nil {
			c.ll.Remove(oldest)
			delete(c.items, oldest.Value.(*authCacheEntry).key)
		}
	}
	ent := &authCacheEntry{key: key, gen: currGen, expiresAt: now.Add(c.ttl)}
	c.items[key] = c.ll.PushFront(ent)
}

func clearAuthVerifyCache() {
	authVerifyCache.mu.Lock()
	authVerifyCache.ll.Init()
	clear(authVerifyCache.items)
	authVerifyCache.mu.Unlock()
}

type sessionTokenPayload struct {
	Username string `bson:"u"`
	Gen      uint64 `bson:"g"`
	Exp      int64  `bson:"exp"`
	Iat      int64  `bson:"iat"`
}

// IssueSessionToken creates a signed HMAC-SHA256 session token bound to globalAuthGeneration.
func IssueSessionToken(username string, ttlSeconds uint32) (string, time.Time, error) {
	if username == "" {
		return "", time.Time{}, errors.New("username required")
	}
	if ttlSeconds == 0 {
		ttlSeconds = defaultTokenTTLSec
	}
	if ttlSeconds > maxTokenTTLSec {
		ttlSeconds = maxTokenTTLSec
	}
	now := time.Now().UTC()
	exp := now.Add(time.Duration(ttlSeconds) * time.Second)
	payloadBytes, err := bson.Marshal(sessionTokenPayload{
		Username: username,
		Gen:      currentAuthGeneration(),
		Exp:      exp.Unix(),
		Iat:      now.Unix(),
	})
	if err != nil {
		return "", time.Time{}, err
	}
	mac := hmac.New(sha256.New, getTokenSecret())
	mac.Write(payloadBytes)
	sig := mac.Sum(nil)

	tok := "v2." + base64.RawURLEncoding.EncodeToString(payloadBytes) + "." + base64.RawURLEncoding.EncodeToString(sig)
	return tok, exp, nil
}

// VerifySessionTokenWithExpiry validates a signed HMAC-SHA256 token and returns both the UserInfo and token expiration timestamp.
func VerifySessionTokenWithExpiry(cm *store.CollectionManager, token string, isLocal bool) (*UserInfo, time.Time, error) {
	parts := strings.Split(token, ".")
	if len(parts) != 3 || parts[0] != "v2" {
		return nil, time.Time{}, errors.New("invalid token format")
	}
	payloadBytes, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return nil, time.Time{}, errors.New("invalid token payload encoding")
	}
	sigBytes, err := base64.RawURLEncoding.DecodeString(parts[2])
	if err != nil {
		return nil, time.Time{}, errors.New("invalid token signature encoding")
	}
	mac := hmac.New(sha256.New, getTokenSecret())
	mac.Write(payloadBytes)
	expectedSig := mac.Sum(nil)
	if !hmac.Equal(sigBytes, expectedSig) {
		return nil, time.Time{}, errors.New("invalid token signature")
	}

	var payload sessionTokenPayload
	if err := bson.Unmarshal(payloadBytes, &payload); err != nil {
		return nil, time.Time{}, errors.New("malformed token payload")
	}
	expTime := time.Unix(payload.Exp, 0).UTC()
	if time.Now().UTC().After(expTime) {
		return nil, time.Time{}, errors.New("token expired")
	}
	currGen := currentAuthGeneration()
	if payload.Gen != currGen {
		return nil, time.Time{}, errors.New("token revoked by auth generation change")
	}

	sysCol, ok := cm.GetCollectionIfExists(globalconst.SystemCollectionName)
	if !ok || sysCol == nil {
		return nil, time.Time{}, errors.New("system catalog unavailable")
	}
	userDataBytes, found := sysCol.Get(globalconst.UserPrefix + payload.Username)
	if !found {
		return nil, time.Time{}, errors.New("user no longer exists")
	}
	var info UserInfo
	if err := bson.Unmarshal(userDataBytes, &info); err != nil {
		return nil, time.Time{}, errors.New("corrupted user record")
	}
	if info.IsRoot && (!isLocal || disableRemoteRoot.Load()) {
		return nil, time.Time{}, errors.New("root token restricted or disabled over TCP")
	}
	if info.Username == "" {
		info.Username = payload.Username
	}
	return &info, expTime, nil
}

// VerifyPasswordCredentials validates username/password with (IP, username) rate limiting, LRU bcrypt cache, and anti-timing fallback.
func VerifyPasswordCredentials(cm *store.CollectionManager, username, password string, isLocal bool, clientHost string) (*UserInfo, error) {
	now := time.Now()
	if isAuthRateLimited(clientHost, username, now) {
		return nil, errors.New("too many failed attempts")
	}
	if username == "" || password == "" || len([]byte(password)) > MaxBcryptPasswordBytes {
		recordAuthFailure(clientHost, username, now)
		return nil, errors.New("invalid username or password")
	}

	sysCol, ok := cm.GetCollectionIfExists(globalconst.SystemCollectionName)
	if !ok || sysCol == nil {
		return nil, errors.New("system catalog unavailable")
	}

	hashToCompare := dummyBcryptHash
	var storedUserInfo UserInfo
	userValid := false
	if userDataBytes, found := sysCol.Get(globalconst.UserPrefix + username); found {
		if err := bson.Unmarshal(userDataBytes, &storedUserInfo); err == nil && storedUserInfo.PasswordHash != "" {
			hashToCompare = []byte(storedUserInfo.PasswordHash)
			userValid = true
		}
	}

	currGen := currentAuthGeneration()
	rootRemoteBlocked := userValid && storedUserInfo.IsRoot && (!isLocal || disableRemoteRoot.Load())

	// Fast path: generation-bound HMAC-keyed LRU cache (skips ~60ms bcrypt for valid repeated Edge/serverless logins!)
	if userValid && !rootRemoteBlocked {
		cacheKey := computeAuthCacheKey(username, password, storedUserInfo.PasswordHash)
		if authVerifyCache.Get(cacheKey, currGen, now) {
			clearAuthFailures(clientHost, username)
			obs.Global.AuthCacheHits.Add(1)
			obs.Global.AuthSuccesses.Add(1)
			if storedUserInfo.Username == "" {
				storedUserInfo.Username = username
			}
			return &storedUserInfo, nil
		}

		bcryptErr := bcrypt.CompareHashAndPassword(hashToCompare, []byte(password))
		if bcryptErr == nil {
			authVerifyCache.Put(cacheKey, currGen, now)
			clearAuthFailures(clientHost, username)
			obs.Global.AuthSuccesses.Add(1)
			if storedUserInfo.Username == "" {
				storedUserInfo.Username = username
			}
			return &storedUserInfo, nil
		}
		recordAuthFailure(clientHost, username, now)
		obs.Global.AuthFailures.Add(1)
		return nil, errors.New("invalid username or password")
	}

	// Anti-timing dummy bcrypt check on unknown user or remote/disabled root attempt
	_ = bcrypt.CompareHashAndPassword(hashToCompare, []byte(password))
	recordAuthFailure(clientHost, username, now)
	obs.Global.AuthFailures.Add(1)
	return nil, errors.New("invalid username or password")
}

// =========================================================================
// STRUCTURED ERROR MAPPING (ALWAYS EMITTED IN PROTOCOL V3)
// =========================================================================

func (h *ConnectionHandler) writeStructuredError(
	conn net.Conn,
	status protocol.ResponseStatus,
	code string,
	msg string,
	retryable bool,
	details map[string]any,
) {
	obs.Global.TotalErrors.Add(1)
	var data []byte
	if code != "" {
		data = protocol.EncodeStructuredError(protocol.StructuredError{
			Code:      code,
			Message:   msg,
			Retryable: retryable,
			Details:   details,
		})
	}
	h.writeResponse(conn, status, msg, data)
}

// writeMappedStoreError translates internal store/storage sentinel errors into exact wire Status + v2 StructuredError.
func (h *ConnectionHandler) writeMappedStoreError(conn net.Conn, fallbackStatus protocol.ResponseStatus, fallbackMsg string, err error) {
	if err == nil {
		return
	}
	switch {
	case errors.Is(err, store.ErrMVCCConflict):
		obs.Global.MVCCConflicts.Add(1)
		h.writeStructuredError(conn, protocol.StatusError, protocol.ErrCodeMVCCConflict,
			fmt.Sprintf("ERROR: %v", err), true, nil)
	case errors.Is(err, store.ErrUniqueViolation):
		obs.Global.UniqueViolations.Add(1)
		var details map[string]any
		var uErr *store.UniqueViolationError
		if errors.As(err, &uErr) {
			details = map[string]any{"index": uErr.Index, "fields": uErr.Fields}
		}
		h.writeStructuredError(conn, protocol.StatusError, protocol.ErrCodeUniqueViolation,
			fmt.Sprintf("ERROR: %v", err), false, details)
	case errors.Is(err, store.ErrSchemaViolation):
		obs.Global.SchemaViolations.Add(1)
		var details map[string]any
		var sErr *store.SchemaViolationError
		if errors.As(err, &sErr) {
			details = map[string]any{"field": sErr.Field, "reason": sErr.Reason}
		}
		h.writeStructuredError(conn, protocol.StatusBadRequest, protocol.ErrCodeSchemaViolation,
			fmt.Sprintf("BAD REQUEST: %v", err), false, details)
	case errors.Is(err, store.ErrReadOnlyReplica):
		obs.Global.ReplicaWritesBlocked.Add(1)
		// Strictly StatusError + ERR_READ_ONLY_REPLICA per v2 blueprint!
		h.writeStructuredError(conn, protocol.StatusError, protocol.ErrCodeReadOnlyReplica,
			fmt.Sprintf("ERROR: %v", err), false, map[string]any{"role": "replica"})
	case errors.Is(err, store.ErrDiskFull) || errors.Is(err, storage.ErrDiskFull):
		h.writeStructuredError(conn, protocol.StatusError, protocol.ErrCodeDiskFull,
			fmt.Sprintf("ERROR: %v", err), false, nil)
	case errors.Is(err, store.ErrResourceExhausted):
		h.writeStructuredError(conn, protocol.StatusError, protocol.ErrCodeResourceExhausted,
			fmt.Sprintf("ERROR: %v", err), false, nil)
	case errors.Is(err, store.ErrTimeout):
		h.writeStructuredError(conn, protocol.StatusError, protocol.ErrCodeTimeout,
			fmt.Sprintf("ERROR: %v", err), true, nil)
	case errors.Is(err, store.ErrKeyExists):
		h.writeStructuredError(conn, protocol.StatusError, protocol.ErrCodeKeyExists,
			fallbackMsg, false, nil)
	case errors.Is(err, store.ErrReadOnlyTx):
		h.writeStructuredError(conn, protocol.StatusBadRequest, protocol.ErrCodeReadOnlyTx,
			fmt.Sprintf("BAD REQUEST: %v", err), false, nil)
	case errors.Is(err, store.ErrQuotaExceeded):
		var details map[string]any
		var qErr *store.QuotaExceededError
		if errors.As(err, &qErr) {
			details = map[string]any{
				"resource": qErr.Resource,
				"reason":   qErr.Reason,
			}
			if qErr.Limit > 0 {
				details["current"] = qErr.Current
				details["limit"] = qErr.Limit
			}
		}
		h.writeStructuredError(conn, protocol.StatusError, protocol.ErrCodeQuotaExceeded,
			fmt.Sprintf("ERROR: %v", err), false, details)
	case errors.Is(err, store.ErrRateLimited):
		h.writeStructuredError(conn, protocol.StatusError, protocol.ErrCodeRateLimited,
			fmt.Sprintf("ERROR: %v", err), true, nil)
	case errors.Is(err, store.ErrTenantSuspended):
		retryable := true
		var details map[string]any
		var tsErr *store.TenantSuspendedError
		if errors.As(err, &tsErr) {
			retryable = tsErr.Retryable
			if tsErr.Reason != "" {
				details = map[string]any{"reason": tsErr.Reason}
			}
		}
		h.writeStructuredError(conn, protocol.StatusError, protocol.ErrCodeTenantSuspended,
			fmt.Sprintf("ERROR: %v", err), retryable, details)
	case errors.Is(err, store.ErrFencedPrimary):
		h.writeStructuredError(conn, protocol.StatusError, protocol.ErrCodeFencedPrimary,
			fmt.Sprintf("ERROR: %v", err), true, nil)
	case errors.Is(err, store.ErrSyncQuorumUnavailable):
		h.writeStructuredError(conn, protocol.StatusError, protocol.ErrCodeSyncQuorumUnavailable,
			fmt.Sprintf("ERROR: %v", err), true, nil)
	case errors.Is(err, store.ErrInvalidUpdateOp):
		h.writeStructuredError(conn, protocol.StatusBadRequest, protocol.ErrCodeInvalidUpdateOp,
			fmt.Sprintf("BAD REQUEST: %v", err), false, nil)
	case errors.Is(err, store.ErrInvalidUpdatePath):
		h.writeStructuredError(conn, protocol.StatusBadRequest, protocol.ErrCodeInvalidUpdatePath,
			fmt.Sprintf("BAD REQUEST: %v", err), false, nil)
	case errors.Is(err, store.ErrTypeMismatch):
		h.writeStructuredError(conn, protocol.StatusBadRequest, protocol.ErrCodeTypeMismatch,
			fmt.Sprintf("BAD REQUEST: %v", err), false, nil)
	case errors.Is(err, store.ErrNumericOverflow):
		h.writeStructuredError(conn, protocol.StatusBadRequest, protocol.ErrCodeNumericOverflow,
			fmt.Sprintf("BAD REQUEST: %v", err), false, nil)
	case errors.Is(err, store.ErrImmutableField):
		h.writeStructuredError(conn, protocol.StatusBadRequest, protocol.ErrCodeImmutableField,
			fmt.Sprintf("BAD REQUEST: %v", err), false, nil)
	case errors.Is(err, store.ErrResumeTokenExpired):
		var details map[string]any
		var rtErr *store.ResumeTokenExpiredError
		if errors.As(err, &rtErr) && rtErr.CurrentResumeToken != "" {
			details = map[string]any{"current_resume_token": rtErr.CurrentResumeToken}
		}
		h.writeStructuredError(conn, protocol.StatusError, protocol.ErrCodeResumeTokenExpired,
			fmt.Sprintf("ERROR: %v", err), false, details)
	case errors.Is(err, store.ErrReplicaLagExceeded):
		var details map[string]any
		if eng := store.GetEngine(); eng != nil {
			details = map[string]any{"last_lsn": eng.LastLSN()}
		}
		h.writeStructuredError(conn, protocol.StatusError, protocol.ErrCodeReplicaLagExceeded,
			fmt.Sprintf("ERROR: %v", err), true, details)
	default:
		obs.Global.TotalErrors.Add(1)
		h.writeResponse(conn, fallbackStatus, fallbackMsg, nil)
	}
}

// checkWritableOrRespond rejects mutations cleanly on read-only replicas or ENOSPC before touching collections.
func (h *ConnectionHandler) checkWritableOrRespond(conn net.Conn) bool {
	eng := store.GetEngine()
	if eng == nil {
		h.writeResponse(conn, protocol.StatusError, "ERROR: Storage engine unavailable.", nil)
		return false
	}
	if err := eng.CheckWritable(); err != nil {
		h.writeMappedStoreError(conn, protocol.StatusError, fmt.Sprintf("ERROR: %v", err), err)
		return false
	}
	return true
}

// =========================================================================
// PROTOCOL V2 COMMAND HANDLERS (OPCODES 28..37)
// =========================================================================

// handleHello (CmdHello = 28) negotiates mandatory protocol v3 and capabilities (allowed pre-authentication).
func (h *ConnectionHandler) handleHello(r io.Reader, conn net.Conn) {
	payload, err := protocol.ReadHelloCommand(r)
	if err != nil {
		recordWireError(r, err)
		h.writeStructuredError(conn, protocol.StatusBadCommand, protocol.ErrCodeBadCommand, "Invalid HELLO command format", false, nil)
		return
	}
	var ch protocol.ClientHello
	if len(payload) == 0 {
		h.writeStructuredError(conn, protocol.StatusBadRequest, protocol.ErrCodeBadCommand, "HELLO payload is required (protocol_version=3)", false, nil)
		return
	}
	if uErr := bson.Unmarshal(payload, &ch); uErr != nil {
		h.writeStructuredError(conn, protocol.StatusBadRequest, protocol.ErrCodeBadCommand, "Invalid HELLO BSON payload", false, nil)
		return
	}
	if ch.ProtocolVersion != 3 {
		h.writeStructuredError(conn, protocol.StatusBadRequest, protocol.ErrCodeBadCommand,
			fmt.Sprintf("Unsupported protocol_version %d (server requires protocol_version=3)", ch.ProtocolVersion), false, nil)
		return
	}
	if db := strings.TrimSpace(ch.Database); db != "" && db != "default" {
		h.writeStructuredError(conn, protocol.StatusBadRequest, protocol.ErrCodeBadCommand,
			fmt.Sprintf("Unsupported database '%s' (only 'default' is available on this instance)", db), false, nil)
		return
	}

	supported := make(map[string]bool, len(protocol.ServerCapabilitiesV3))
	for _, c := range protocol.ServerCapabilitiesV3 {
		supported[c] = true
	}
	if h.Capabilities == nil {
		h.Capabilities = make(map[string]bool, len(protocol.ServerCapabilitiesV3))
	} else {
		clear(h.Capabilities)
	}
	var negotiated []string
	if len(ch.Capabilities) == 0 {
		for _, c := range protocol.ServerCapabilitiesV3 {
			h.Capabilities[c] = true
			negotiated = append(negotiated, c)
		}
	} else {
		for _, req := range ch.Capabilities {
			if supported[req] && !h.Capabilities[req] {
				h.Capabilities[req] = true
				negotiated = append(negotiated, req)
			}
		}
	}
	h.ProtocolVersion = 3

	role := string(store.RolePrimary)
	clusterID := ""
	var term uint64 = 1
	if eng := store.GetEngine(); eng != nil {
		role = string(eng.Role())
		clusterID = eng.ClusterID()
		term = eng.Term()
	}

	sh := protocol.ServerHello{
		ProtocolVersion: 3,
		ServerVersion:   "3.3.0",
		Role:            role,
		ClusterID:       clusterID,
		Term:            term,
		Capabilities:    negotiated,
	}
	respBytes, err := bson.Marshal(sh)
	if err != nil {
		h.writeResponse(conn, protocol.StatusError, "Failed to marshal ServerHello", nil)
		return
	}
	h.writeResponse(conn, protocol.StatusOk, "OK: LunaDB v3.3.0 ready", respBytes)
}

// HandleIndexCreateEx (CmdIndexCreateEx = 29) creates a v2 index (UNIQUE, composite ASC/DESC, covering, multikey, partial, TTL).
func (h *ConnectionHandler) HandleIndexCreateEx(r io.Reader, conn net.Conn) {
	colName, specBytes, err := protocol.ReadIndexCreateExCommand(r)
	if err != nil {
		recordWireError(r, err)
		h.writeResponse(conn, protocol.StatusBadCommand, "Invalid INDEX_CREATE_EX command format", nil)
		return
	}
	if err := ValidateUserCollectionName(colName); err != nil {
		h.writeResponse(conn, protocol.StatusBadRequest, err.Error(), nil)
		return
	}
	if !h.hasPermission(colName, globalconst.PermissionWrite) {
		h.writeResponse(conn, protocol.StatusUnauthorized, fmt.Sprintf("UNAUTHORIZED: No write permission for '%s'", colName), nil)
		return
	}
	if !h.checkWritableOrRespond(conn) {
		return
	}
	var spec store.IndexSpec
	if err := bson.Unmarshal(specBytes, &spec); err != nil {
		h.writeResponse(conn, protocol.StatusBadRequest, "Invalid IndexSpec BSON format", nil)
		return
	}
	colStore, exists := h.CollectionManager.GetCollectionIfExists(colName)
	if !exists {
		var oErr error
		colStore, oErr = h.CollectionManager.CreateCollection(colName)
		if oErr != nil {
			h.writeMappedStoreError(conn, protocol.StatusError, fmt.Sprintf("ERROR: Failed to open collection '%s': %v", colName, oErr), oErr)
			return
		}
	}
	created, cErr := colStore.CreateIndexEx(context.Background(), spec)
	if cErr != nil {
		if errors.Is(cErr, store.ErrInvalidIndexField) {
			h.writeResponse(conn, protocol.StatusBadRequest, cErr.Error(), nil)
			return
		}
		h.writeMappedStoreError(conn, protocol.StatusError, fmt.Sprintf("ERROR: Failed to create index: %v", cErr), cErr)
		return
	}
	outBytes, _ := bson.Marshal(created)
	h.writeResponse(conn, protocol.StatusOk, fmt.Sprintf("OK: Index '%s' created on '%s'.", created.Name, colName), outBytes)
}

// HandleCollectionSchemaSet (CmdCollectionSchemaSet = 30) sets or clears optional BSON schema validation on a collection.
func (h *ConnectionHandler) HandleCollectionSchemaSet(r io.Reader, conn net.Conn) {
	colName, schemaBytes, err := protocol.ReadCollectionSchemaSetCommand(r)
	if err != nil {
		recordWireError(r, err)
		h.writeResponse(conn, protocol.StatusBadCommand, "Invalid SCHEMA_SET command format", nil)
		return
	}
	if err := ValidateUserCollectionName(colName); err != nil {
		h.writeResponse(conn, protocol.StatusBadRequest, err.Error(), nil)
		return
	}
	if !h.hasPermission(colName, globalconst.PermissionWrite) {
		h.writeResponse(conn, protocol.StatusUnauthorized, fmt.Sprintf("UNAUTHORIZED: No write permission for '%s'", colName), nil)
		return
	}
	if !h.checkWritableOrRespond(conn) {
		return
	}
	var schema *store.CollectionSchema
	if len(schemaBytes) > 0 {
		var s store.CollectionSchema
		if err := bson.Unmarshal(schemaBytes, &s); err != nil {
			h.writeResponse(conn, protocol.StatusBadRequest, "Invalid CollectionSchema BSON format", nil)
			return
		}
		schema = &s
	}
	colStore, exists := h.CollectionManager.GetCollectionIfExists(colName)
	if !exists {
		var oErr error
		colStore, oErr = h.CollectionManager.CreateCollection(colName)
		if oErr != nil {
			h.writeMappedStoreError(conn, protocol.StatusError, fmt.Sprintf("ERROR: Failed to open collection '%s': %v", colName, oErr), oErr)
			return
		}
	}
	if err := colStore.SetSchema(schema); err != nil {
		h.writeMappedStoreError(conn, protocol.StatusBadRequest, fmt.Sprintf("ERROR: %v", err), err)
		return
	}
	if schema == nil {
		h.writeResponse(conn, protocol.StatusOk, fmt.Sprintf("OK: Schema cleared on collection '%s'.", colName), nil)
		return
	}
	h.writeResponse(conn, protocol.StatusOk, fmt.Sprintf("OK: Schema set on collection '%s'.", colName), nil)
}

// handleCollectionSchemaGet (CmdCollectionSchemaGet = 31) returns the configured BSON schema for a collection.
func (h *ConnectionHandler) handleCollectionSchemaGet(r io.Reader, conn net.Conn) {
	colName, err := protocol.ReadCollectionSchemaGetCommand(r)
	if err != nil {
		recordWireError(r, err)
		h.writeResponse(conn, protocol.StatusBadCommand, "Invalid SCHEMA_GET command format", nil)
		return
	}
	if err := ValidateUserCollectionName(colName); err != nil {
		h.writeResponse(conn, protocol.StatusBadRequest, err.Error(), nil)
		return
	}
	if !h.hasPermission(colName, globalconst.PermissionRead) {
		h.writeResponse(conn, protocol.StatusUnauthorized, fmt.Sprintf("UNAUTHORIZED: No read permission for '%s'", colName), nil)
		return
	}
	colStore, exists := h.CollectionManager.GetCollectionIfExists(colName)
	if !exists {
		h.writeResponse(conn, protocol.StatusNotFound, fmt.Sprintf("NOT FOUND: Collection '%s' does not exist.", colName), nil)
		return
	}
	schema := colStore.GetSchema()
	if schema == nil {
		h.writeResponse(conn, protocol.StatusNotFound, fmt.Sprintf("NOT FOUND: No schema configured on '%s'.", colName), nil)
		return
	}
	outBytes, err := bson.Marshal(schema)
	if err != nil {
		h.writeResponse(conn, protocol.StatusError, "Failed to marshal schema", nil)
		return
	}
	h.writeResponse(conn, protocol.StatusOk, "OK: Collection schema retrieved.", outBytes)
}

// handleBeginEx (CmdBeginEx = 32) begins a Snapshot Isolation transaction with explicit TxOptions.
func (h *ConnectionHandler) handleBeginEx(r io.Reader, conn net.Conn) {
	optsBytes, err := protocol.ReadBeginExCommand(r)
	if err != nil {
		recordWireError(r, err)
		h.writeResponse(conn, protocol.StatusBadCommand, "Invalid BEGIN_EX command format", nil)
		return
	}
	if h.CurrentTransactionID != "" {
		h.writeResponse(conn, protocol.StatusError, "ERROR: A transaction is already in progress.", nil)
		return
	}
	var wireOpts struct {
		ReadOnly      bool  `bson:"read_only,omitempty"`
		TimeoutMs     int64 `bson:"timeout_ms,omitempty"`
		MaxWriteBytes int64 `bson:"max_write_bytes,omitempty"`
	}
	if len(optsBytes) > 0 {
		if err := bson.Unmarshal(optsBytes, &wireOpts); err != nil {
			h.writeResponse(conn, protocol.StatusBadRequest, "Invalid TxOptions BSON format", nil)
			return
		}
	}
	if wireOpts.TimeoutMs < 0 {
		h.writeResponse(conn, protocol.StatusBadRequest, "BAD REQUEST: timeout_ms cannot be negative", nil)
		return
	}
	if wireOpts.MaxWriteBytes < 0 || wireOpts.MaxWriteBytes > int64(store.DefaultMaxTxWriteSetBytes) {
		h.writeStructuredError(conn, protocol.StatusBadRequest, protocol.ErrCodeResourceExhausted,
			fmt.Sprintf("BAD REQUEST: max_write_bytes (%d) must be between 0 and %d", wireOpts.MaxWriteBytes, store.DefaultMaxTxWriteSetBytes),
			false, map[string]any{"max_allowed_bytes": store.DefaultMaxTxWriteSetBytes})
		return
	}
	txOpts := store.TxOptions{
		ReadOnly:        wireOpts.ReadOnly,
		TimeoutMs:       wireOpts.TimeoutMs,
		MaxWriteSetSize: int(wireOpts.MaxWriteBytes),
	}
	txID, err := h.TransactionManager.BeginEx(txOpts)
	if err != nil {
		h.writeMappedStoreError(conn, protocol.StatusError, fmt.Sprintf("ERROR: Could not start transaction: %v", err), err)
		return
	}
	h.CurrentTransactionID = txID
	h.writeResponse(conn, protocol.StatusOk, "OK: Transaction started.", []byte(txID))
}

// handleAuthToken (CmdAuthToken = 33) authenticates a connection in O(1) using an HMAC-SHA256 session token (allowed pre-auth).
func (h *ConnectionHandler) handleAuthToken(r io.Reader, conn net.Conn) {
	remoteAddr := remoteAddrString(conn)
	clientHost := extractClientHost(conn)

	token, err := protocol.ReadAuthTokenCommand(r)
	if err != nil {
		recordWireError(r, err)
		h.writeResponse(conn, protocol.StatusBadCommand, "Invalid AUTH_TOKEN command format", nil)
		return
	}
	// Roll back any active transaction before re-authentication to prevent cross-identity TX inheritance (P1-05).
	if h.CurrentTransactionID != "" && h.TransactionManager != nil {
		_ = h.TransactionManager.Rollback(h.CurrentTransactionID)
		h.CurrentTransactionID = ""
	}
	now := time.Now()
	if isAuthRateLimited(clientHost, "_token_", now) {
		h.writeStructuredError(conn, protocol.StatusUnauthorized, protocol.ErrCodeAuthInvalid,
			"Authentication failed: Too many failed attempts.", false, nil)
		return
	}
	info, expTime, vErr := VerifySessionTokenWithExpiry(h.CollectionManager, token, h.IsLocalhostConn)
	if vErr != nil {
		recordAuthFailure(clientHost, "_token_", now)
		obs.Global.AuthFailures.Add(1)
		h.writeStructuredError(conn, protocol.StatusUnauthorized, protocol.ErrCodeAuthInvalid,
			"Authentication failed: Invalid or expired session token.", false, nil)
		return
	}

	clearAuthFailures(clientHost, "_token_")
	clearAuthFailures(clientHost, info.Username)
	h.IsAuthenticated = true
	h.AuthenticatedUser = info.Username
	h.IsRoot = info.IsRoot
	h.AuthViaToken = true
	h.AuthenticatedPasswordHash = ""
	h.TokenExpiresAt = expTime
	h.Permissions = copyPermissionsMap(h.Permissions, info.Permissions)
	h.AuthGeneration = currentAuthGeneration()
	obs.Global.AuthTokenSuccesses.Add(1)
	slog.Info("User authenticated via Fast-Auth token", "username", info.Username, "remote_addr", remoteAddr)
	h.writeResponse(conn, protocol.StatusOk, fmt.Sprintf("OK: Authenticated as '%s' via token.", info.Username), nil)
}

// handleTokenIssue (CmdTokenIssue = 34) issues a signed HMAC-SHA256 session token for the authenticated user.
func (h *ConnectionHandler) handleTokenIssue(r io.Reader, conn net.Conn) {
	ttlSeconds, err := protocol.ReadTokenIssueCommand(r)
	if err != nil {
		recordWireError(r, err)
		h.writeResponse(conn, protocol.StatusBadCommand, "Invalid TOKEN_ISSUE command format", nil)
		return
	}
	token, exp, tErr := IssueSessionToken(h.AuthenticatedUser, ttlSeconds)
	if tErr != nil {
		h.writeResponse(conn, protocol.StatusError, fmt.Sprintf("ERROR: Failed to issue token: %v", tErr), nil)
		return
	}
	outBytes, _ := bson.Marshal(bson.M{
		"token":      token,
		"username":   h.AuthenticatedUser,
		"expires_at": exp.UTC(),
	})
	h.writeResponse(conn, protocol.StatusOk, "OK: Session token issued.", outBytes)
}

// HandleAnalyze (CmdAnalyze = 35) computes and persists _stats optimizer statistics for a collection.
func (h *ConnectionHandler) HandleAnalyze(r io.Reader, conn net.Conn) {
	colName, err := protocol.ReadAnalyzeCommand(r)
	if err != nil {
		recordWireError(r, err)
		h.writeResponse(conn, protocol.StatusBadCommand, "Invalid ANALYZE command format", nil)
		return
	}
	if err := ValidateUserCollectionName(colName); err != nil {
		h.writeResponse(conn, protocol.StatusBadRequest, err.Error(), nil)
		return
	}
	if !h.hasPermission(colName, globalconst.PermissionWrite) {
		h.writeResponse(conn, protocol.StatusUnauthorized, fmt.Sprintf("UNAUTHORIZED: No write permission for '%s'", colName), nil)
		return
	}
	if !h.checkWritableOrRespond(conn) {
		return
	}
	colStore, exists := h.CollectionManager.GetCollectionIfExists(colName)
	if !exists {
		h.writeResponse(conn, protocol.StatusNotFound, fmt.Sprintf("NOT FOUND: Collection '%s' does not exist.", colName), nil)
		return
	}
	analyzed, aErr := colStore.Analyze(context.Background())
	if aErr != nil {
		h.writeMappedStoreError(conn, protocol.StatusError, fmt.Sprintf("ERROR: ANALYZE failed: %v", aErr), aErr)
		return
	}
	outBytes, _ := bson.Marshal(bson.M{
		"collection":          colName,
		"analyzed_indexes":    analyzed,
		"estimated_doc_count": int64(colStore.EstimatedDocCount()),
	})
	h.writeResponse(conn, protocol.StatusOk, fmt.Sprintf("OK: Analyzed %d indexes on '%s'.", analyzed, colName), outBytes)
}

// HandleCompact (CmdCompact = 36) triggers manual Pebble LSM compaction on a collection or the full DB (root only).
func (h *ConnectionHandler) HandleCompact(r io.Reader, conn net.Conn) {
	colName, err := protocol.ReadCompactCommand(r)
	if err != nil {
		recordWireError(r, err)
		h.writeResponse(conn, protocol.StatusBadCommand, "Invalid COMPACT command format", nil)
		return
	}
	if !h.IsRoot {
		h.writeResponse(conn, protocol.StatusUnauthorized, "UNAUTHORIZED: Only root can trigger compaction.", nil)
		return
	}
	eng := store.GetEngine()
	if eng == nil {
		h.writeResponse(conn, protocol.StatusError, "ERROR: Storage engine unavailable.", nil)
		return
	}
	st, err := eng.Storage()
	if err != nil {
		h.writeResponse(conn, protocol.StatusError, fmt.Sprintf("ERROR: %v", err), nil)
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	if colName == "" {
		if err := st.CompactRange(ctx, []byte{0x00}, []byte{0xFF}); err != nil {
			h.writeResponse(conn, protocol.StatusError, fmt.Sprintf("ERROR: Full compaction failed: %v", err), nil)
			return
		}
		eng.RefreshDiskBytes()
		h.writeResponse(conn, protocol.StatusOk, "OK: Full database compaction completed.", nil)
		return
	}
	if err := ValidateUserCollectionName(colName); err != nil {
		h.writeResponse(conn, protocol.StatusBadRequest, err.Error(), nil)
		return
	}
	colStore, exists := h.CollectionManager.GetCollectionIfExists(colName)
	if !exists {
		h.writeResponse(conn, protocol.StatusNotFound, fmt.Sprintf("NOT FOUND: Collection '%s' does not exist.", colName), nil)
		return
	}
	colID := colStore.CollectionID()
	dStart, dEnd := storage.CollectionDataRange(colID)
	if err := st.CompactRange(ctx, dStart, dEnd); err != nil {
		h.writeResponse(conn, protocol.StatusError, fmt.Sprintf("ERROR: Compaction failed: %v", err), nil)
		return
	}
	iStart, iEnd := storage.CollectionIndexRange(storage.NSIndex, colID)
	_ = st.CompactRange(ctx, iStart, iEnd)
	ciStart, ciEnd := storage.CollectionIndexRange(storage.NSIndexCI, colID)
	_ = st.CompactRange(ctx, ciStart, ciEnd)
	rStart, rEnd := storage.CollectionIndexRange(storage.NSRollup, colID)
	_ = st.CompactRange(ctx, rStart, rEnd)
	eng.RefreshDiskBytes()

	h.writeResponse(conn, protocol.StatusOk, fmt.Sprintf("OK: Compaction completed for collection '%s'.", colName), nil)
}

// handleReplStream (CmdReplStream = 37) transitions an authorized replica connection into WAL streaming mode.
// Returns true if the connection was taken over by replication streaming (so HandleConnection exits cleanly).
func (h *ConnectionHandler) handleReplStream(r io.Reader, conn net.Conn) bool {
	fromLSN, replicaID, err := protocol.ReadReplStreamCommand(r)
	if err != nil {
		recordWireError(r, err)
		h.writeResponse(conn, protocol.StatusBadCommand, "Invalid REPL_STREAM command format", nil)
		return false
	}
	if !h.IsRoot && !h.hasPermission(globalconst.SystemCollectionName, globalconst.PermissionWrite) {
		h.writeResponse(conn, protocol.StatusUnauthorized, "UNAUTHORIZED: Replication streaming requires root or _system write permission.", nil)
		return false
	}
	if h.ReplStreamer == nil {
		h.writeResponse(conn, protocol.StatusError, "ERROR: Replication streaming is not enabled on this server.", nil)
		return false
	}
	eng := store.GetEngine()
	if eng != nil && eng.IsReplica() {
		h.writeMappedStoreError(conn, protocol.StatusError, "ERROR: Cannot stream WAL from a replica node.", store.ErrReadOnlyReplica)
		return false
	}

	h.writeResponse(conn, protocol.StatusOk, "OK: Replication stream started.", nil)
	if h.writeErr != nil {
		return true
	}
	streamConn := h.detachBufferedConn(conn)
	if sErr := h.ReplStreamer(streamConn, fromLSN, replicaID); sErr != nil {
		slog.Warn("Replication stream ended with error", "replica_id", replicaID, "error", sErr)
	}
	return true
}

func currentEngineLSN() uint64 {
	if eng := store.GetEngine(); eng != nil {
		return eng.LastLSN()
	}
	return 0
}

func (h *ConnectionHandler) formatMutationMessage(baseMsg string, _ uint64) string {
	return baseMsg
}

func (h *ConnectionHandler) commitLSNDataOrNil(lsn uint64) []byte {
	if lsn == 0 {
		lsn = currentEngineLSN()
	}
	if lsn > 0 {
		b, err := bson.Marshal(bson.M{"commit_lsn": int64(lsn)})
		if err == nil {
			return b
		}
	}
	return nil
}

// HandleCollectionItemMutate (CmdCollectionItemMutate = 38) executes a single-RTT atomic conditional
// in-place update or upsert (FindOneAndUpdate semantics) with full MVCC TX Read-Your-Own-Writes support.
func (h *ConnectionHandler) HandleCollectionItemMutate(r io.Reader, conn net.Conn) {
	collectionName, key, reqBytes, err := protocol.ReadCollectionItemMutateCommand(r)
	if err != nil {
		recordWireError(r, err)
		h.writeResponse(conn, protocol.StatusBadCommand, "Invalid ITEM_MUTATE command format", nil)
		return
	}

	if err := ValidateUserCollectionName(collectionName); err != nil {
		h.writeResponse(conn, protocol.StatusBadRequest, err.Error(), nil)
		return
	}
	if len(key) > store.MaxKeySize || len(reqBytes) == 0 {
		h.writeResponse(conn, protocol.StatusBadRequest, "Invalid key or empty mutate request payload", nil)
		return
	}
	if !h.hasPermission(collectionName, globalconst.PermissionWrite) {
		h.writeResponse(conn, protocol.StatusUnauthorized, fmt.Sprintf("UNAUTHORIZED: No write permission for '%s'", collectionName), nil)
		return
	}

	rawReq := bson.Raw(reqBytes)
	if err := rawReq.Validate(); err != nil {
		h.writeResponse(conn, protocol.StatusBadRequest, "Invalid mutate BSON payload", nil)
		return
	}
	if err := store.ValidateNoDuplicateBSONKeys(reqBytes); err != nil {
		var svErr *store.SchemaViolationError
		if errors.As(err, &svErr) && svErr.Rule == "type" {
			err = fmt.Errorf("%w: %v", store.ErrInvalidUpdateOp, err)
		}
		h.writeMappedStoreError(conn, protocol.StatusBadRequest, fmt.Sprintf("BAD REQUEST: %v", err), err)
		return
	}

	var updateRaw []byte
	if updVal, lErr := rawReq.LookupErr("update"); lErr == nil && updVal.Type == bsontype.EmbeddedDocument {
		updateRaw = updVal.Document()
	} else if patchVal, pErr := rawReq.LookupErr("patch"); pErr == nil && patchVal.Type == bsontype.EmbeddedDocument {
		updateRaw = patchVal.Document()
	}
	if len(updateRaw) == 0 {
		h.writeStructuredError(conn, protocol.StatusBadRequest, protocol.ErrCodeInvalidUpdateOp,
			"BAD REQUEST: mutate request requires an 'update' embedded BSON document", false, nil)
		return
	}

	var wireOpts struct {
		Condition      map[string]any `bson:"condition"`
		Upsert         bool           `bson:"upsert"`
		ReturnDocument string         `bson:"return_document"`
	}
	if err := bson.Unmarshal(reqBytes, &wireOpts); err != nil {
		h.writeResponse(conn, protocol.StatusBadRequest, "Invalid mutate options BSON format", nil)
		return
	}
	if key == "" && !wireOpts.Upsert {
		h.writeResponse(conn, protocol.StatusBadRequest, "Key cannot be empty unless upsert is true", nil)
		return
	}
	retMode := strings.ToLower(strings.TrimSpace(wireOpts.ReturnDocument))
	if retMode == "" {
		retMode = "after"
	} else if retMode != "after" && retMode != "before" && retMode != "none" {
		h.writeStructuredError(conn, protocol.StatusBadRequest, protocol.ErrCodeInvalidUpdateOp,
			fmt.Sprintf("BAD REQUEST: invalid return_document '%s'", wireOpts.ReturnDocument), false, nil)
		return
	}

	uPlan, cErr := store.CompileUpdateSpec(updateRaw)
	if cErr != nil {
		h.writeMappedStoreError(conn, protocol.StatusBadRequest, fmt.Sprintf("BAD REQUEST: %v", cErr), cErr)
		return
	}

	writeMutateOK := func(res store.MutateResult) {
		docMap := bson.D{
			{Key: "matched", Value: res.Matched},
			{Key: "modified", Value: res.Modified},
			{Key: "upserted", Value: res.Upserted},
			{Key: "exists", Value: res.Exists},
			{Key: "key", Value: res.Key},
		}
		if res.CommitLSN > 0 {
			docMap = append(docMap, bson.E{Key: "commit_lsn", Value: int64(res.CommitLSN)})
		}
		if len(res.Document) > 0 {
			docMap = append(docMap, bson.E{Key: "document", Value: bson.RawValue{Type: bsontype.EmbeddedDocument, Value: res.Document}})
		}
		outBytes, mErr := bson.Marshal(docMap)
		if mErr != nil {
			h.writeResponse(conn, protocol.StatusError, "Failed to encode mutate response", nil)
			return
		}
		h.writeResponse(conn, protocol.StatusOk, h.formatMutationMessage(fmt.Sprintf("OK: Mutate processed on '%s'", collectionName), res.CommitLSN), outBytes)
	}

	// Active MVCC Transaction path (Read-Your-Own-Writes)
	if h.CurrentTransactionID != "" {
		candidateKey := key
		if candidateKey == "" {
			candidateKey = uuid.New().String()
		}
		existingVal, exists, effErr := h.TransactionManager.GetEffectiveValue(h.CurrentTransactionID, collectionName, candidateKey)
		if effErr != nil {
			h.writeMappedStoreError(conn, protocol.StatusError, "ERROR: "+effErr.Error(), effErr)
			return
		}
		if len(wireOpts.Condition) > 0 {
			var condTarget bson.Raw
			if exists {
				condTarget = bson.Raw(existingVal)
			} else {
				emptyDoc, _ := bson.Marshal(bson.D{})
				condTarget = bson.Raw(emptyDoc)
			}
			condOK, condErr := store.MatchesCondition(condTarget, wireOpts.Condition)
			if condErr != nil {
				h.writeMappedStoreError(conn, protocol.StatusBadRequest, fmt.Sprintf("BAD REQUEST: %v", condErr), condErr)
				return
			}
			if !condOK {
				writeMutateOK(store.MutateResult{Matched: false, Exists: exists, Key: candidateKey})
				return
			}
		}
		if !exists && !wireOpts.Upsert {
			writeMutateOK(store.MutateResult{Matched: false, Exists: false, Key: candidateKey})
			return
		}

		now := time.Now().UTC()
		nextVal, _, applyErr := uPlan.Apply(existingVal, candidateKey, now, !exists)
		if applyErr != nil {
			h.writeMappedStoreError(conn, protocol.StatusBadRequest, fmt.Sprintf("BAD REQUEST: %v", applyErr), applyErr)
			return
		}
		if colStore, exists := h.CollectionManager.GetCollectionIfExists(collectionName); exists {
			if colSchema := colStore.GetSchema(); colSchema != nil {
				if sErr := store.ValidateDocumentSchema(collectionName, nextVal, colSchema); sErr != nil {
					h.writeMappedStoreError(conn, protocol.StatusBadRequest, fmt.Sprintf("BAD REQUEST: %v", sErr), sErr)
					return
				}
			}
		}

		var txOp store.WriteOperation
		if !exists {
			txOp = store.WriteOperation{
				Collection: collectionName,
				Key:        candidateKey,
				Value:      nextVal,
				OpType:     store.OpTypeSet,
			}
		} else {
			txOp = store.WriteOperation{
				Collection: collectionName,
				Key:        candidateKey,
				Value:      updateRaw,
				OpType:     store.OpTypeMutate,
			}
		}
		if rErr := h.TransactionManager.RecordWrite(h.CurrentTransactionID, txOp); rErr != nil {
			h.writeMappedStoreError(conn, protocol.StatusError, "ERROR: Failed to record mutate in transaction: "+rErr.Error(), rErr)
			return
		}

		var retDoc []byte
		switch retMode {
		case "after":
			retDoc = nextVal
		case "before":
			if exists {
				retDoc = existingVal
			}
		}
		writeMutateOK(store.MutateResult{
			Matched:  exists,
			Modified: !exists || !bytes.Equal(existingVal, nextVal),
			Upserted: !exists,
			Exists:   exists,
			Key:      candidateKey,
			Document: retDoc,
		})
		return
	}

	if !h.checkWritableOrRespond(conn) {
		return
	}
	colStore, exists := h.CollectionManager.GetCollectionIfExists(collectionName)
	if !exists {
		if !wireOpts.Upsert {
			writeMutateOK(store.MutateResult{Matched: false, Exists: false, Key: key})
			return
		}
		var cErr error
		colStore, cErr = h.CollectionManager.CreateCollection(collectionName)
		if cErr != nil {
			h.writeMappedStoreError(conn, protocol.StatusError, fmt.Sprintf("ERROR: Failed to open collection '%s': %v", collectionName, cErr), cErr)
			return
		}
	}
	res, mutErr := colStore.Mutate(key, store.MutateOptions{
		Update:         uPlan,
		Condition:      wireOpts.Condition,
		Upsert:         wireOpts.Upsert,
		ReturnDocument: retMode,
	})
	if mutErr != nil {
		h.writeMappedStoreError(conn, protocol.StatusError, fmt.Sprintf("ERROR: Mutate failed on key '%s': %v", key, mutErr), mutErr)
		return
	}
	writeMutateOK(res)
}

