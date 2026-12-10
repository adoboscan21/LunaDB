package handler

import (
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
	"lunadb/internal/store"
)

const (
	MaxBcryptPasswordBytes = 72
	MaxCollectionNameLen   = 255
	authRateWindow         = 30 * time.Second
	authMaxFailuresPerIP   = 10
)

var (
	// dummyBcryptHash garantiza tiempo constante (~bcrypt cost) cuando el usuario consultado no existe.
	dummyBcryptHash []byte

	// globalAuthGeneration se incrementa en cada mutación de usuario para invalidar/refrescar sesiones activas en O(1).
	globalAuthGeneration uint64 = 1

	authRateMu      sync.Mutex
	authFailuresMap = make(map[string]*ipAuthAttemptState)
)

type ipAuthAttemptState struct {
	failures    int
	windowStart time.Time
	blockedTill time.Time
}

func init() {
	hash, err := bcrypt.GenerateFromPassword([]byte("lunadb-constant-time-dummy-secret"), bcrypt.DefaultCost)
	if err != nil {
		panic(fmt.Sprintf("failed to initialize dummy bcrypt hash: %v", err))
	}
	dummyBcryptHash = hash
}

// BumpAuthGeneration notifica a todas las conexiones activas que deben revalidar usuario/permisos contra _system.
func BumpAuthGeneration() {
	atomic.AddUint64(&globalAuthGeneration, 1)
}

// ResetAuthRateLimiter limpia el estado del limitador de intentos fallidos (útil en tests).
func ResetAuthRateLimiter() {
	authRateMu.Lock()
	clear(authFailuresMap)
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

func isAuthRateLimited(host string, now time.Time) bool {
	authRateMu.Lock()
	defer authRateMu.Unlock()

	st, exists := authFailuresMap[host]
	if !exists {
		return false
	}
	if !st.blockedTill.IsZero() && now.Before(st.blockedTill) {
		return true
	}
	if now.Sub(st.windowStart) > authRateWindow {
		delete(authFailuresMap, host)
	}
	return false
}

func recordAuthFailure(host string, now time.Time) {
	authRateMu.Lock()
	defer authRateMu.Unlock()

	// Limpieza oportunista si el mapa crece demasiado.
	if len(authFailuresMap) > 4096 {
		for k, v := range authFailuresMap {
			if now.Sub(v.windowStart) > authRateWindow && now.After(v.blockedTill) {
				delete(authFailuresMap, k)
			}
		}
	}

	st, exists := authFailuresMap[host]
	if !exists || now.Sub(st.windowStart) > authRateWindow {
		authFailuresMap[host] = &ipAuthAttemptState{
			failures:    1,
			windowStart: now,
		}
		return
	}
	st.failures++
	if st.failures >= authMaxFailuresPerIP {
		st.blockedTill = now.Add(5 * time.Second)
	}
}

func clearAuthFailures(host string) {
	authRateMu.Lock()
	delete(authFailuresMap, host)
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
// devolviendo false si el usuario fue eliminado o corrompido.
func (h *ConnectionHandler) refreshAuthenticatedSession() bool {
	if !h.IsAuthenticated || h.AuthenticatedUser == "" || h.CollectionManager == nil {
		return false
	}

	currGen := atomic.LoadUint64(&globalAuthGeneration)
	if h.AuthGeneration == currGen {
		return true
	}

	sysCol := h.CollectionManager.GetCollection(globalconst.SystemCollectionName)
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

	if storedUserInfo.IsRoot && !h.IsLocalhostConn {
		h.IsAuthenticated = false
		h.IsRoot = false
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
	if !h.refreshAuthenticatedSession() {
		return false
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

	now := time.Now()
	if isAuthRateLimited(clientHost, now) {
		slog.Warn("Authentication rate limit exceeded", "remote_addr", remoteAddr)
		h.writeResponse(conn, protocol.StatusUnauthorized, "Authentication failed: Too many failed attempts. Try again shortly.", nil)
		return
	}

	if username == "" || password == "" {
		h.writeResponse(conn, protocol.StatusBadRequest, "Username and password cannot be empty.", nil)
		return
	}
	if len([]byte(password)) > MaxBcryptPasswordBytes {
		recordAuthFailure(clientHost, now)
		h.writeResponse(conn, protocol.StatusUnauthorized, "Authentication failed: Invalid username or password.", nil)
		return
	}

	sysCol := h.CollectionManager.GetCollection(globalconst.SystemCollectionName)
	userKey := globalconst.UserPrefix + username

	hashToCompare := dummyBcryptHash
	var storedUserInfo UserInfo
	userValid := false

	if userDataBytes, found := sysCol.Get(userKey); found {
		if err := bson.Unmarshal(userDataBytes, &storedUserInfo); err == nil && storedUserInfo.PasswordHash != "" {
			hashToCompare = []byte(storedUserInfo.PasswordHash)
			userValid = true
		} else {
			slog.Error("Corrupted user record encountered during authentication", "username", username, "remote_addr", remoteAddr)
		}
	}

	// Siempre ejecutamos bcrypt para mantener tiempo constante independientemente de si el usuario existe o si es root remoto.
	bcryptErr := bcrypt.CompareHashAndPassword(hashToCompare, []byte(password))
	rootRemoteBlocked := userValid && storedUserInfo.IsRoot && !h.IsLocalhostConn

	if !userValid || bcryptErr != nil || rootRemoteBlocked {
		recordAuthFailure(clientHost, now)
		slog.Warn("Authentication failed", "username", username, "remote_addr", remoteAddr, "root_remote_blocked", rootRemoteBlocked)
		// Mensaje unificado para impedir enumeración de usuarios y eliminar el oráculo remoto de contraseña root (P1-10).
		h.writeResponse(conn, protocol.StatusUnauthorized, "Authentication failed: Invalid username or password.", nil)
		return
	}

	clearAuthFailures(clientHost)

	h.IsAuthenticated = true
	h.AuthenticatedUser = username
	h.IsRoot = storedUserInfo.IsRoot
	h.Permissions = copyPermissionsMap(h.Permissions, storedUserInfo.Permissions)
	h.AuthGeneration = atomic.LoadUint64(&globalAuthGeneration)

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

	if !h.IsRoot {
		slog.Warn("Unauthorized password change attempt", "user", h.AuthenticatedUser, "target_user", targetUsername, "remote_addr", remoteAddr)
		h.writeResponse(conn, protocol.StatusUnauthorized, "UNAUTHORIZED: Only root can change passwords.", nil)
		return
	}

	if err := ValidateUsername(targetUsername); err != nil || newPassword == "" {
		h.writeResponse(conn, protocol.StatusBadRequest, "Target username and new password must be valid and non-empty.", nil)
		return
	}

	newHashedPassword, hashErr := HashPassword(newPassword)
	if hashErr != nil {
		h.writeResponse(conn, protocol.StatusBadRequest, fmt.Sprintf("Invalid password: %v", hashErr), nil)
		return
	}

	sysCol := h.CollectionManager.GetCollection(globalconst.SystemCollectionName)
	targetUserKey := globalconst.UserPrefix + targetUsername

	_, patchErr := sysCol.Patch(targetUserKey, func(existing []byte) ([]byte, error) {
		var storedUserInfo UserInfo
		if err := bson.Unmarshal(existing, &storedUserInfo); err != nil {
			return nil, fmt.Errorf("invalid stored user data: %w", err)
		}
		storedUserInfo.PasswordHash = newHashedPassword
		return bson.Marshal(storedUserInfo)
	})
	if patchErr != nil {
		if errors.Is(patchErr, store.ErrKeyNotFound) {
			h.writeResponse(conn, protocol.StatusNotFound, fmt.Sprintf("NOT FOUND: User '%s' does not exist.", targetUsername), nil)
			return
		}
		slog.Error("Failed to update user password", "target_user", targetUsername, "error", patchErr)
		h.writeResponse(conn, protocol.StatusError, "Internal server error: Failed to persist updated user data.", nil)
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
