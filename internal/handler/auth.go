package handler

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode"

	"go.mongodb.org/mongo-driver/bson"
	"golang.org/x/crypto/bcrypt"

	"lunadb/internal/globalconst"
	"lunadb/internal/protocol"
	"lunadb/internal/storage"
	"lunadb/internal/store"
)

const (
	MaxBcryptPasswordBytes      = 72
	MaxCollectionNameLen        = 255
	authRateWindow              = 30 * time.Second
	authBlockDuration           = 5 * time.Second
	authMaxFailuresPerPair      = 10
	authMaxFailuresPerIPTotal   = 100
	maxAuthRateMapEntries       = 16384
)

type authPairKey struct {
	ip   string
	user string
}

type authAttemptState struct {
	failures    int
	windowStart time.Time
	blockedTill time.Time
	seq         uint64
}

var (
	// dummyBcryptHash is a precomputed valid cost-10 bcrypt hash ensuring constant-time verification
	// on unknown users without burning ~80ms of CPU inside package init() on every cold start.
	dummyBcryptHash = []byte("$2a$10$N9qo8uLOickgx2ZMRZoMyeIjZAgcfl7p92ldGxad68LJZdL17lhWy")

	// globalAuthGeneration increments on every user mutation to invalidate/refresh active sessions in O(1)
	// and is durably persisted in Pebble (NSMeta/MetaSequence/"auth_generation") so revoked tokens never resurrect across restarts.
	globalAuthGeneration uint64 = 1
	lastSyncedAuthEngine atomic.Pointer[store.Engine]
	authGenPersistMu     sync.Mutex

	// disableRemoteRoot blocks all root logins over TCP/TLS even from 127.0.0.1 / ::1 in managed deployments.
	disableRemoteRoot atomic.Bool

	authRateMu          sync.Mutex
	authRateSeq         uint64
	authPairFailuresMap = make(map[authPairKey]*authAttemptState)
	authIPFailuresMap   = make(map[string]*authAttemptState)
)

// SetDisableRemoteRoot enables or disables unconditional rejection of root logins over TCP/TLS.
func SetDisableRemoteRoot(disabled bool) {
	disableRemoteRoot.Store(disabled)
	BumpAuthGeneration()
}

// IsRemoteRootDisabled reports whether root logins over TCP/TLS are completely disabled.
func IsRemoteRootDisabled() bool {
	return disableRemoteRoot.Load()
}

func authGenerationMetaKey() []byte {
	return storage.EncodeMetaKey(storage.MetaSequence, []byte("auth_generation"))
}

func clusterTokenSecretMetaKey() []byte {
	return storage.EncodeMetaKey(storage.MetaSequence, []byte("cluster_token_secret"))
}

// SyncAuthGenerationFromDisk loads the persisted auth generation and cluster HMAC token secret from Pebble into memory.
func SyncAuthGenerationFromDisk() uint64 {
	eng := store.GetEngine()
	if eng == nil {
		return atomic.LoadUint64(&globalAuthGeneration)
	}
	authGenPersistMu.Lock()
	defer authGenPersistMu.Unlock()

	st, err := eng.Storage()
	if err == nil && st != nil {
		if raw, found, gErr := st.Get(context.Background(), authGenerationMetaKey()); gErr == nil && found && len(raw) == 8 {
			diskGen := binary.BigEndian.Uint64(raw)
			if eng.IsReplica() {
				if diskGen == 0 {
					diskGen = 1
				}
				if prev := atomic.SwapUint64(&globalAuthGeneration, diskGen); prev != diskGen {
					clearAuthVerifyCache()
				}
			} else {
				for {
					cur := atomic.LoadUint64(&globalAuthGeneration)
					if diskGen <= cur {
						break
					}
					if atomic.CompareAndSwapUint64(&globalAuthGeneration, cur, diskGen) {
						clearAuthVerifyCache()
						break
					}
				}
			}
		} else if eng.IsReplica() {
			if prev := atomic.SwapUint64(&globalAuthGeneration, 1); prev != 1 {
				clearAuthVerifyCache()
			}
		}

		if !isTokenSecretExplicit() {
			if rawSec, foundSec, sErr := st.Get(context.Background(), clusterTokenSecretMetaKey()); sErr == nil && foundSec && len(rawSec) == 32 {
				setClusterTokenSecretFromDisk(rawSec)
			} else if !eng.IsReplica() {
				curSec := getTokenSecret()
				if len(curSec) == 32 {
					if tb, bErr := eng.NewTrackedBatch(false); bErr == nil {
						tb.SetSkipFencing(true)
						var genBuf [8]byte
						binary.BigEndian.PutUint64(genBuf[:], atomic.LoadUint64(&globalAuthGeneration))
						_ = tb.Set(authGenerationMetaKey(), genBuf[:])
						_ = tb.Set(clusterTokenSecretMetaKey(), curSec)
						_ = tb.Commit(context.Background())
						_ = tb.Close()
					}
				}
			}
		}
	}
	lastSyncedAuthEngine.Store(eng)
	return atomic.LoadUint64(&globalAuthGeneration)
}

// SyncReplicaAuthState synchronizes a replica's in-memory auth generation and cluster HMAC secret
// directly from replicated Pebble metadata without bumping generation ahead of the primary.
func SyncReplicaAuthState() {
	SyncAuthGenerationFromDisk()
	clearAuthVerifyCache()
}

func currentAuthGeneration() uint64 {
	eng := store.GetEngine()
	if eng != nil {
		if lastSyncedAuthEngine.Load() != eng {
			return SyncAuthGenerationFromDisk()
		}
		if eng.IsReplica() {
			if st, err := eng.Storage(); err == nil && st != nil {
				var diskGen uint64
				_, _ = st.View(context.Background(), authGenerationMetaKey(), func(val []byte) error {
					if len(val) == 8 {
						diskGen = binary.BigEndian.Uint64(val)
					}
					return nil
				})
				if diskGen > atomic.LoadUint64(&globalAuthGeneration) {
					for {
						cur := atomic.LoadUint64(&globalAuthGeneration)
						if diskGen <= cur {
							break
						}
						if atomic.CompareAndSwapUint64(&globalAuthGeneration, cur, diskGen) {
							clearAuthVerifyCache()
							break
						}
					}
				}
			}
		}
	}
	return atomic.LoadUint64(&globalAuthGeneration)
}

func persistAuthGeneration(gen uint64) {
	eng := store.GetEngine()
	if eng == nil || eng.IsReplica() {
		return
	}
	authGenPersistMu.Lock()
	defer authGenPersistMu.Unlock()

	if st, err := eng.Storage(); err == nil && st != nil {
		if raw, found, gErr := st.Get(context.Background(), authGenerationMetaKey()); gErr == nil && found && len(raw) == 8 {
			if diskGen := binary.BigEndian.Uint64(raw); diskGen >= gen {
				for {
					cur := atomic.LoadUint64(&globalAuthGeneration)
					if diskGen <= cur || atomic.CompareAndSwapUint64(&globalAuthGeneration, cur, diskGen) {
						break
					}
				}
				return
			}
		}
	}

	tb, err := eng.NewTrackedBatch(false)
	if err != nil {
		return
	}
	tb.SetSkipFencing(true)
	defer tb.Close()
	var buf [8]byte
	binary.BigEndian.PutUint64(buf[:], gen)
	if err := tb.Set(authGenerationMetaKey(), buf[:]); err != nil {
		return
	}
	if err := tb.Commit(context.Background()); err != nil {
		slog.Warn("Failed to persist bumped auth generation to Pebble", "gen", gen, "error", err)
		return
	}
	lastSyncedAuthEngine.Store(eng)
}

// ResetAuthGenerationForProcessRestartTest simulates a fresh process startup (resetting in-memory generation
// so the next operation reloads the persisted generation from Pebble). Used exclusively in unit tests.
func ResetAuthGenerationForProcessRestartTest() {
	authGenPersistMu.Lock()
	atomic.StoreUint64(&globalAuthGeneration, 1)
	lastSyncedAuthEngine.Store(nil)
	authGenPersistMu.Unlock()
	clearAuthVerifyCache()
}

// BumpAuthGeneration notifies all active connections to revalidate user/permissions against _system,
// persists the new monotonic generation in Pebble, and clears the bcrypt verification LRU cache.
func BumpAuthGeneration() {
	base := currentAuthGeneration()
	var next uint64
	for {
		cur := atomic.LoadUint64(&globalAuthGeneration)
		target := cur + 1
		if base+1 > target {
			target = base + 1
		}
		if atomic.CompareAndSwapUint64(&globalAuthGeneration, cur, target) {
			next = target
			break
		}
	}
	clearAuthVerifyCache()
	persistAuthGeneration(next)
}

// ResetAuthRateLimiter clears all authentication rate-limiter buckets (used in tests).
func ResetAuthRateLimiter() {
	authRateMu.Lock()
	clear(authPairFailuresMap)
	clear(authIPFailuresMap)
	authRateSeq = 0
	authRateMu.Unlock()
}

func extractClientHost(conn net.Conn) string {
	if conn == nil || conn.RemoteAddr() == nil {
		return "local"
	}
	addr := conn.RemoteAddr().String()
	if host, _, err := net.SplitHostPort(addr); err == nil {
		return host
	}
	return addr
}

func isStateExpired(st *authAttemptState, now time.Time) bool {
	return now.Sub(st.windowStart) > authRateWindow && (st.blockedTill.IsZero() || !now.Before(st.blockedTill))
}

func isAuthRateLimited(host, username string, now time.Time) bool {
	authRateMu.Lock()
	defer authRateMu.Unlock()

	if ipSt, ok := authIPFailuresMap[host]; ok {
		if !ipSt.blockedTill.IsZero() && now.Before(ipSt.blockedTill) {
			return true
		}
		if isStateExpired(ipSt, now) {
			delete(authIPFailuresMap, host)
		}
	}

	if username != "" {
		pk := authPairKey{ip: host, user: username}
		if pSt, ok := authPairFailuresMap[pk]; ok {
			if !pSt.blockedTill.IsZero() && now.Before(pSt.blockedTill) {
				return true
			}
			if isStateExpired(pSt, now) {
				delete(authPairFailuresMap, pk)
			}
		}
	}
	return false
}

func ensureBoundedPairMapLocked(now time.Time) {
	if len(authPairFailuresMap) < maxAuthRateMapEntries {
		return
	}
	for k, v := range authPairFailuresMap {
		if isStateExpired(v, now) {
			delete(authPairFailuresMap, k)
		}
	}
	for len(authPairFailuresMap) >= maxAuthRateMapEntries {
		var oldestKey authPairKey
		var oldestSeq uint64 = ^uint64(0)
		found := false
		for k, v := range authPairFailuresMap {
			if !found || v.seq < oldestSeq {
				oldestKey = k
				oldestSeq = v.seq
				found = true
			}
		}
		if !found {
			break
		}
		delete(authPairFailuresMap, oldestKey)
	}
}

func ensureBoundedIPMapLocked(now time.Time) {
	if len(authIPFailuresMap) < maxAuthRateMapEntries {
		return
	}
	for k, v := range authIPFailuresMap {
		if isStateExpired(v, now) {
			delete(authIPFailuresMap, k)
		}
	}
	for len(authIPFailuresMap) >= maxAuthRateMapEntries {
		var oldestKey string
		var oldestSeq uint64 = ^uint64(0)
		found := false
		for k, v := range authIPFailuresMap {
			if !found || v.seq < oldestSeq {
				oldestKey = k
				oldestSeq = v.seq
				found = true
			}
		}
		if !found {
			break
		}
		delete(authIPFailuresMap, oldestKey)
	}
}

func recordAuthFailure(host, username string, now time.Time) {
	authRateMu.Lock()
	defer authRateMu.Unlock()

	if username != "" {
		pk := authPairKey{ip: host, user: username}
		pSt, exists := authPairFailuresMap[pk]
		if !exists || now.Sub(pSt.windowStart) > authRateWindow {
			ensureBoundedPairMapLocked(now)
			authRateSeq++
			authPairFailuresMap[pk] = &authAttemptState{
				failures:    1,
				windowStart: now,
				seq:         authRateSeq,
			}
		} else {
			pSt.failures++
			authRateSeq++
			pSt.seq = authRateSeq
			if pSt.failures >= authMaxFailuresPerPair {
				pSt.blockedTill = now.Add(authBlockDuration)
			}
		}
	}

	ipSt, exists := authIPFailuresMap[host]
	if !exists || now.Sub(ipSt.windowStart) > authRateWindow {
		ensureBoundedIPMapLocked(now)
		authRateSeq++
		authIPFailuresMap[host] = &authAttemptState{
			failures:    1,
			windowStart: now,
			seq:         authRateSeq,
		}
	} else {
		ipSt.failures++
		authRateSeq++
		ipSt.seq = authRateSeq
		if ipSt.failures >= authMaxFailuresPerIPTotal {
			ipSt.blockedTill = now.Add(authBlockDuration)
		}
	}
}

func clearAuthFailures(host, username string) {
	authRateMu.Lock()
	if username != "" {
		delete(authPairFailuresMap, authPairKey{ip: host, user: username})
	}
	authRateMu.Unlock()
}

// IsReservedCollectionName indica si el nombre pertenece al espacio reservado interno del motor ('_*').
func IsReservedCollectionName(name string) bool {
	return strings.HasPrefix(name, "_")
}

// ValidateUserCollectionName valida que una colección sea apta para operaciones CRUD/DDL/Query/Lookup de usuario.
func ValidateUserCollectionName(name string) error {
	if name == "" {
		return errors.New("collection name cannot be empty")
	}
	if len(name) > MaxCollectionNameLen {
		return fmt.Errorf("collection name exceeds maximum length (%d)", MaxCollectionNameLen)
	}
	if IsReservedCollectionName(name) {
		return fmt.Errorf("collection '%s' is reserved for internal system use", name)
	}
	for _, r := range name {
		if r == 0 || unicode.IsControl(r) {
			return errors.New("collection name contains invalid control characters")
		}
	}
	return nil
}

// ValidateUsername valida el formato de un nombre de usuario.
func ValidateUsername(username string) error {
	if username == "" {
		return errors.New("username cannot be empty")
	}
	if len(username) > 128 {
		return errors.New("username exceeds maximum length (128)")
	}
	for _, r := range username {
		if r == 0 || unicode.IsControl(r) || unicode.IsSpace(r) {
			return errors.New("username contains invalid whitespace or control characters")
		}
	}
	return nil
}

// ValidatePermissionsMap valida estrictamente las claves y valores ("read" / "write") de un mapa de permisos RBAC.
func ValidatePermissionsMap(perms map[string]string) error {
	for col, level := range perms {
		if col == "" {
			return errors.New("permission collection key cannot be empty")
		}
		if col != "*" && col != globalconst.SystemCollectionName {
			if err := ValidateUserCollectionName(col); err != nil {
				return fmt.Errorf("invalid collection '%s' in permissions: %w", col, err)
			}
		}
		if level != globalconst.PermissionRead && level != globalconst.PermissionWrite {
			return fmt.Errorf("invalid permission level '%s' for '%s': must be 'read' or 'write'", level, col)
		}
	}
	return nil
}

func copyPermissionsMap(dst, src map[string]string) map[string]string {
	if dst == nil {
		dst = make(map[string]string, len(src))
	} else {
		clear(dst)
	}
	for k, v := range src {
		dst[k] = v
	}
	return dst
}

// refreshAuthenticatedSession sincroniza los permisos en caché si globalAuthGeneration cambió,
// verifica expiración de Bearer tokens sobre sockets persistentes y devuelve false si la sesión expiró o fue revocada.
func (h *ConnectionHandler) refreshAuthenticatedSession() bool {
	if !h.IsAuthenticated || h.AuthenticatedUser == "" || h.CollectionManager == nil {
		return false
	}

	if !h.TokenExpiresAt.IsZero() && time.Now().After(h.TokenExpiresAt) {
		h.IsAuthenticated = false
		h.IsRoot = false
		h.TokenExpiresAt = time.Time{}
		clear(h.Permissions)
		return false
	}

	currGen := currentAuthGeneration()
	if h.AuthGeneration == currGen {
		return true
	}
	// Generation-bound Fast-Auth Bearer tokens are revoked cluster-wide when BumpAuthGeneration() fires!
	if h.AuthViaToken {
		h.IsAuthenticated = false
		h.IsRoot = false
		h.AuthViaToken = false
		h.TokenExpiresAt = time.Time{}
		clear(h.Permissions)
		return false
	}

	sysCol, ok := h.CollectionManager.GetCollectionIfExists(globalconst.SystemCollectionName)
	if !ok || sysCol == nil {
		h.IsAuthenticated = false
		h.IsRoot = false
		clear(h.Permissions)
		return false
	}
	userDataBytes, found := sysCol.Get(globalconst.UserPrefix + h.AuthenticatedUser)
	if !found {
		h.IsAuthenticated = false
		h.IsRoot = false
		clear(h.Permissions)
		return false
	}

	var storedUserInfo UserInfo
	if err := bson.Unmarshal(userDataBytes, &storedUserInfo); err != nil {
		h.IsAuthenticated = false
		h.IsRoot = false
		clear(h.Permissions)
		return false
	}

	if storedUserInfo.IsRoot && (!h.IsLocalhostConn || disableRemoteRoot.Load()) {
		h.IsAuthenticated = false
		h.IsRoot = false
		clear(h.Permissions)
		return false
	}
	if h.AuthenticatedPasswordHash != "" && storedUserInfo.PasswordHash != h.AuthenticatedPasswordHash {
		h.IsAuthenticated = false
		h.IsRoot = false
		h.AuthenticatedPasswordHash = ""
		clear(h.Permissions)
		return false
	}

	h.IsRoot = storedUserInfo.IsRoot
	h.Permissions = copyPermissionsMap(h.Permissions, storedUserInfo.Permissions)
	h.AuthGeneration = currGen
	return true
}

// hasPermission verifica si el usuario autenticado posee el nivel requerido sobre collectionName.
// El comodín "*" NUNCA otorga permisos sobre colecciones internas con prefijo '_' (ej. _system, _catalog, _idx_*).
func (h *ConnectionHandler) hasPermission(collectionName string, requiredLevel string) bool {
	if !h.sessionCheckedThisCmd {
		if !h.refreshAuthenticatedSession() {
			return false
		}
	}

	// Ningún usuario (ni siquiera root) puede operar colecciones internas del motor distintas a _system.
	if IsReservedCollectionName(collectionName) && collectionName != globalconst.SystemCollectionName {
		return false
	}

	if h.IsRoot {
		return true
	}

	level, specificFound := h.Permissions[collectionName]

	// El comodín "*" solo aplica a colecciones de usuario, jamás a _system ni colecciones internas '_*'.
	if !specificFound && !IsReservedCollectionName(collectionName) {
		level, specificFound = h.Permissions["*"]
	}

	if !specificFound {
		return false
	}

	if requiredLevel == globalconst.PermissionRead && level == globalconst.PermissionWrite {
		return true
	}

	return level == requiredLevel
}

// handleAuthenticate procesa CmdAuthenticate con protección anti-timing, anti-oráculo de root y rate-limiting por IP.
func (h *ConnectionHandler) handleAuthenticate(r io.Reader, conn net.Conn) {
	// TODO(security): Evaluar integración opcional con proveedores OAuth2/OIDC, MFA y detección de contraseñas filtradas para entornos corporativos.
	remoteAddr := remoteAddrString(conn)
	clientHost := extractClientHost(conn)

	username, password, err := protocol.ReadAuthenticateCommand(r)
	if err != nil {
		recordWireError(r, err)
		slog.Error("Failed to read AUTH command", "remote_addr", remoteAddr, "error", err)
		h.writeResponse(conn, protocol.StatusBadCommand, "Invalid AUTH command format", nil)
		return
	}

	// Roll back any active transaction before re-authentication to prevent cross-identity TX inheritance (P1-05).
	if h.CurrentTransactionID != "" && h.TransactionManager != nil {
		_ = h.TransactionManager.Rollback(h.CurrentTransactionID)
		h.CurrentTransactionID = ""
	}

	now := time.Now()
	if isAuthRateLimited(clientHost, username, now) {
		slog.Warn("Authentication rate limit exceeded", "username", username, "remote_addr", remoteAddr)
		h.writeResponse(conn, protocol.StatusUnauthorized, "Authentication failed: Too many failed attempts. Try again shortly.", nil)
		return
	}

	if username == "" || password == "" {
		h.writeResponse(conn, protocol.StatusBadRequest, "Username and password cannot be empty.", nil)
		return
	}

	storedUserInfo, vErr := VerifyPasswordCredentials(h.CollectionManager, username, password, h.IsLocalhostConn, clientHost)
	if vErr != nil {
		slog.Warn("Authentication failed", "username", username, "remote_addr", remoteAddr)
		h.writeStructuredError(conn, protocol.StatusUnauthorized, protocol.ErrCodeAuthInvalid,
			"Authentication failed: Invalid username or password.", false, nil)
		return
	}

	h.IsAuthenticated = true
	h.AuthenticatedUser = username
	h.IsRoot = storedUserInfo.IsRoot
	h.AuthViaToken = false
	h.AuthenticatedPasswordHash = storedUserInfo.PasswordHash
	h.TokenExpiresAt = time.Time{}
	h.Permissions = copyPermissionsMap(h.Permissions, storedUserInfo.Permissions)
	h.AuthGeneration = currentAuthGeneration()

	slog.Info("User authenticated successfully", "username", username, "remote_addr", remoteAddr)
	h.writeResponse(conn, protocol.StatusOk, fmt.Sprintf("OK: Authenticated as '%s'.", username), nil)
}

// HandleChangeUserPassword procesa CmdChangeUserPassword de forma atómica y revoca/refresca sesiones.
func (h *ConnectionHandler) HandleChangeUserPassword(r io.Reader, conn net.Conn) {
	remoteAddr := remoteAddrString(conn)

	targetUsername, newPassword, err := protocol.ReadChangeUserPasswordCommand(r)
	if err != nil {
		recordWireError(r, err)
		slog.Error("Failed to read CHANGE_USER_PASSWORD command payload", "remote_addr", remoteAddr, "error", err)
		h.writeResponse(conn, protocol.StatusBadCommand, "Invalid CHANGE_USER_PASSWORD command format", nil)
		return
	}

	if !h.IsRoot && !h.hasPermission(globalconst.SystemCollectionName, globalconst.PermissionWrite) {
		slog.Warn("Unauthorized password change attempt", "user", h.AuthenticatedUser, "target_user", targetUsername, "remote_addr", remoteAddr)
		h.writeResponse(conn, protocol.StatusUnauthorized, "UNAUTHORIZED: Insufficient privileges to change passwords.", nil)
		return
	}

	if err := ValidateUsername(targetUsername); err != nil || newPassword == "" {
		h.writeResponse(conn, protocol.StatusBadRequest, "Target username and new password must be valid and non-empty.", nil)
		return
	}

	if !h.IsRoot && targetUsername == "root" {
		slog.Warn("Non-root attempted to change root password", "user", h.AuthenticatedUser, "remote_addr", remoteAddr)
		h.writeResponse(conn, protocol.StatusUnauthorized, "UNAUTHORIZED: Only root can change root password.", nil)
		return
	}

	newHashedPassword, hashErr := HashPassword(newPassword)
	if hashErr != nil {
		h.writeResponse(conn, protocol.StatusBadRequest, fmt.Sprintf("Invalid password: %v", hashErr), nil)
		return
	}

	if !h.checkWritableOrRespond(conn) {
		return
	}
	sysCol, ok := h.CollectionManager.GetCollectionIfExists(globalconst.SystemCollectionName)
	if !ok || sysCol == nil {
		h.writeResponse(conn, protocol.StatusError, "ERROR: System catalog unavailable.", nil)
		return
	}
	targetUserKey := globalconst.UserPrefix + targetUsername

	_, patchErr := sysCol.Patch(targetUserKey, func(existing []byte) ([]byte, error) {
		var storedUserInfo UserInfo
		if err := bson.Unmarshal(existing, &storedUserInfo); err != nil {
			return nil, fmt.Errorf("invalid stored user data: %w", err)
		}
		if !h.IsRoot && storedUserInfo.IsRoot {
			return nil, errCannotModifyRoot
		}
		storedUserInfo.PasswordHash = newHashedPassword
		return bson.Marshal(storedUserInfo)
	})
	if patchErr != nil {
		if errors.Is(patchErr, errCannotModifyRoot) {
			h.writeResponse(conn, protocol.StatusUnauthorized, "UNAUTHORIZED: Only root can change root password.", nil)
			return
		}
		if errors.Is(patchErr, store.ErrKeyNotFound) {
			h.writeResponse(conn, protocol.StatusNotFound, fmt.Sprintf("NOT FOUND: User '%s' does not exist.", targetUsername), nil)
			return
		}
		slog.Error("Failed to update user password", "target_user", targetUsername, "error", patchErr)
		h.writeMappedStoreError(conn, protocol.StatusError, "Internal server error: Failed to persist updated user data.", patchErr)
		return
	}

	BumpAuthGeneration()
	slog.Info("User password changed successfully", "admin_user", h.AuthenticatedUser, "target_user", targetUsername)
	h.writeResponse(conn, protocol.StatusOk, fmt.Sprintf("OK: Password for user '%s' updated successfully.", targetUsername), nil)
}

// HashPassword hashes a password using bcrypt validating length bounds explicitly.
func HashPassword(password string) (string, error) {
	if password == "" {
		return "", errors.New("password cannot be empty")
	}
	raw := []byte(password)
	if len(raw) > MaxBcryptPasswordBytes {
		return "", fmt.Errorf("password exceeds maximum length of %d bytes", MaxBcryptPasswordBytes)
	}
	hashed, err := bcrypt.GenerateFromPassword(raw, bcrypt.DefaultCost)
	if err != nil {
		return "", err
	}
	return string(hashed), nil
}

// ValidateBcryptHash verifies that a pre-hashed password string is a structurally valid $2a$ / $2b$ bcrypt digest.
func ValidateBcryptHash(hash string) error {
	if len(hash) != 60 {
		return fmt.Errorf("bcrypt hash must be 60 characters (got %d)", len(hash))
	}
	if !strings.HasPrefix(hash, "$2a$") && !strings.HasPrefix(hash, "$2b$") {
		return errors.New("bcrypt hash must start with '$2a$' or '$2b$'")
	}
	cost, err := bcrypt.Cost([]byte(hash))
	if err != nil {
		return fmt.Errorf("invalid bcrypt hash structure: %w", err)
	}
	if cost < bcrypt.MinCost || cost > bcrypt.MaxCost {
		return fmt.Errorf("bcrypt cost %d out of bounds [%d..%d]", cost, bcrypt.MinCost, bcrypt.MaxCost)
	}
	return nil
}
