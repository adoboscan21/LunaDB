package handler

import (
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"

	"go.mongodb.org/mongo-driver/bson"

	"lunadb/internal/globalconst"
	"lunadb/internal/protocol"
	"lunadb/internal/store"
)

var errCannotModifyRoot = errors.New("cannot modify root user")

// HandleUserCreate procesa CmdUserCreate validando permisos, formato y unicidad atómica sin TOCTOU.
func (h *ConnectionHandler) HandleUserCreate(r io.Reader, conn net.Conn) {
	remoteAddr := remoteAddrString(conn)

	// Siempre consumir el frame de la red primero para mantener el stream TCP sincronizado.
	username, password, permissionsBSON, err := protocol.ReadUserCreateCommand(r)
	if err != nil {
		recordWireError(r, err)
		slog.Error("Failed to read USER_CREATE command payload", "error", err, "remote_addr", remoteAddr)
		h.writeResponse(conn, protocol.StatusBadCommand, "Invalid USER_CREATE command format", nil)
		return
	}

	if !h.hasPermission(globalconst.SystemCollectionName, globalconst.PermissionWrite) {
		slog.Warn("Unauthorized user creation attempt", "user", h.AuthenticatedUser, "remote_addr", remoteAddr)
		h.writeResponse(conn, protocol.StatusUnauthorized, "UNAUTHORIZED: You do not have permission to create users.", nil)
		return
	}

	if err := ValidateUsername(username); err != nil {
		h.writeResponse(conn, protocol.StatusBadRequest, err.Error(), nil)
		return
	}
	if password == "" {
		h.writeResponse(conn, protocol.StatusBadRequest, "Username and password cannot be empty", nil)
		return
	}

	var permissions map[string]string
	if err := bson.Unmarshal(permissionsBSON, &permissions); err != nil {
		h.writeResponse(conn, protocol.StatusBadRequest, "Invalid permissions BSON format", nil)
		return
	}
	if err := ValidatePermissionsMap(permissions); err != nil {
		h.writeResponse(conn, protocol.StatusBadRequest, err.Error(), nil)
		return
	}

	hashedPassword, err := HashPassword(password)
	if err != nil {
		h.writeResponse(conn, protocol.StatusBadRequest, fmt.Sprintf("Invalid password: %v", err), nil)
		return
	}

	newUser := UserInfo{
		Username:     username,
		PasswordHash: hashedPassword,
		IsRoot:       false,
		Permissions:  permissions,
	}

	userBytes, err := bson.Marshal(newUser)
	if err != nil {
		slog.Error("Failed to serialize new user data", "username", username, "error", err)
		h.writeResponse(conn, protocol.StatusError, "Failed to serialize user data", nil)
		return
	}

	if !h.checkWritableOrRespond(conn) {
		return
	}
	sysCol, ok := h.CollectionManager.GetCollectionIfExists(globalconst.SystemCollectionName)
	if !ok || sysCol == nil {
		var cErr error
		sysCol, cErr = h.CollectionManager.CreateCollection(globalconst.SystemCollectionName)
		if cErr != nil {
			h.writeMappedStoreError(conn, protocol.StatusError, "Failed to open system catalog", cErr)
			return
		}
	}
	userKey := globalconst.UserPrefix + username

	// Inserción atómica MustNotExist: elimina la condición de carrera TOCTOU en creación concurrente de usuarios.
	if err := sysCol.Insert(userKey, userBytes); err != nil {
		if errors.Is(err, store.ErrKeyExists) {
			slog.Warn("User creation failed: user already exists", "username", username, "admin_user", h.AuthenticatedUser)
			h.writeMappedStoreError(conn, protocol.StatusError, fmt.Sprintf("User '%s' already exists", username), err)
			return
		}
		slog.Error("Failed to persist new user", "username", username, "error", err)
		h.writeMappedStoreError(conn, protocol.StatusError, "Failed to save user data", err)
		return
	}

	BumpAuthGeneration()
	slog.Info("User created successfully", "admin_user", h.AuthenticatedUser, "new_user", username)
	h.writeResponse(conn, protocol.StatusOk, fmt.Sprintf("User '%s' created successfully", username), nil)
}

// HandleUserUpdate procesa CmdUserUpdate verificando integridad del registro antes de validar IsRoot y actualizando atómicamente.
func (h *ConnectionHandler) HandleUserUpdate(r io.Reader, conn net.Conn) {
	remoteAddr := remoteAddrString(conn)

	username, permissionsBSON, err := protocol.ReadUserUpdateCommand(r)
	if err != nil {
		recordWireError(r, err)
		slog.Error("Failed to read USER_UPDATE command payload", "error", err, "remote_addr", remoteAddr)
		h.writeResponse(conn, protocol.StatusBadCommand, "Invalid USER_UPDATE command format", nil)
		return
	}

	if !h.hasPermission(globalconst.SystemCollectionName, globalconst.PermissionWrite) {
		slog.Warn("Unauthorized user update attempt", "user", h.AuthenticatedUser, "remote_addr", remoteAddr)
		h.writeResponse(conn, protocol.StatusUnauthorized, "UNAUTHORIZED: You do not have permission to update users.", nil)
		return
	}

	if err := ValidateUsername(username); err != nil {
		h.writeResponse(conn, protocol.StatusBadRequest, err.Error(), nil)
		return
	}

	var newPermissions map[string]string
	if err := bson.Unmarshal(permissionsBSON, &newPermissions); err != nil {
		h.writeResponse(conn, protocol.StatusBadRequest, "Invalid permissions BSON format", nil)
		return
	}
	if err := ValidatePermissionsMap(newPermissions); err != nil {
		h.writeResponse(conn, protocol.StatusBadRequest, err.Error(), nil)
		return
	}

	if !h.checkWritableOrRespond(conn) {
		return
	}
	sysCol, ok := h.CollectionManager.GetCollectionIfExists(globalconst.SystemCollectionName)
	if !ok || sysCol == nil {
		h.writeResponse(conn, protocol.StatusError, "System catalog unavailable", nil)
		return
	}
	userKey := globalconst.UserPrefix + username

	_, patchErr := sysCol.Patch(userKey, func(existing []byte) ([]byte, error) {
		var userInfo UserInfo
		if err := bson.Unmarshal(existing, &userInfo); err != nil {
			return nil, fmt.Errorf("corrupted stored user record: %w", err)
		}
		if userInfo.IsRoot || username == "root" {
			return nil, errCannotModifyRoot
		}
		userInfo.Permissions = newPermissions
		return bson.Marshal(userInfo)
	})

	if patchErr != nil {
		switch {
		case errors.Is(patchErr, store.ErrKeyNotFound):
			h.writeResponse(conn, protocol.StatusNotFound, fmt.Sprintf("User '%s' not found", username), nil)
		case errors.Is(patchErr, errCannotModifyRoot):
			slog.Warn("User update failed: attempt to modify root user", "target_user", username, "admin_user", h.AuthenticatedUser)
			h.writeResponse(conn, protocol.StatusUnauthorized, "Cannot modify root user's permissions via this command.", nil)
		default:
			slog.Error("Failed to persist updated user permissions", "username", username, "error", patchErr)
			h.writeMappedStoreError(conn, protocol.StatusError, "Failed to update user data", patchErr)
		}
		return
	}

	BumpAuthGeneration()
	slog.Info("User permissions updated successfully", "admin_user", h.AuthenticatedUser, "target_user", username)
	h.writeResponse(conn, protocol.StatusOk, fmt.Sprintf("Permissions for user '%s' updated successfully", username), nil)
}

// HandleUserDelete procesa CmdUserDelete fallando en cerrado si el registro está corrupto y revocando sesiones activas.
func (h *ConnectionHandler) HandleUserDelete(r io.Reader, conn net.Conn) {
	remoteAddr := remoteAddrString(conn)

	username, err := protocol.ReadUserDeleteCommand(r)
	if err != nil {
		recordWireError(r, err)
		slog.Error("Failed to read USER_DELETE command payload", "error", err, "remote_addr", remoteAddr)
		h.writeResponse(conn, protocol.StatusBadCommand, "Invalid USER_DELETE command format", nil)
		return
	}

	if !h.hasPermission(globalconst.SystemCollectionName, globalconst.PermissionWrite) {
		slog.Warn("Unauthorized user delete attempt", "user", h.AuthenticatedUser, "remote_addr", remoteAddr)
		h.writeResponse(conn, protocol.StatusUnauthorized, "UNAUTHORIZED: You do not have permission to delete users.", nil)
		return
	}

	if err := ValidateUsername(username); err != nil {
		h.writeResponse(conn, protocol.StatusBadRequest, err.Error(), nil)
		return
	}
	if username == "root" {
		h.writeResponse(conn, protocol.StatusUnauthorized, "Cannot delete root user.", nil)
		return
	}

	if !h.checkWritableOrRespond(conn) {
		return
	}
	sysCol, ok := h.CollectionManager.GetCollectionIfExists(globalconst.SystemCollectionName)
	if !ok || sysCol == nil {
		h.writeResponse(conn, protocol.StatusError, "System catalog unavailable", nil)
		return
	}
	userKey := globalconst.UserPrefix + username

	userData, found := sysCol.Get(userKey)
	if !found {
		slog.Warn("User delete failed: user not found", "target_user", username, "admin_user", h.AuthenticatedUser)
		h.writeResponse(conn, protocol.StatusNotFound, fmt.Sprintf("User '%s' not found", username), nil)
		return
	}

	var userInfo UserInfo
	if err := bson.Unmarshal(userData, &userInfo); err != nil {
		slog.Error("Refusing to delete corrupted user record", "target_user", username, "error", err)
		h.writeResponse(conn, protocol.StatusError, "Internal server error: Invalid stored user data.", nil)
		return
	}

	if userInfo.IsRoot {
		slog.Warn("User delete failed: attempt to delete root user", "target_user", username, "admin_user", h.AuthenticatedUser)
		h.writeResponse(conn, protocol.StatusUnauthorized, "Cannot delete root user.", nil)
		return
	}

	if err := sysCol.Delete(userKey); err != nil {
		if errors.Is(err, store.ErrKeyNotFound) {
			h.writeResponse(conn, protocol.StatusNotFound, fmt.Sprintf("User '%s' not found", username), nil)
			return
		}
		slog.Error("Failed to delete user from disk", "username", username, "error", err)
		h.writeMappedStoreError(conn, protocol.StatusError, "Failed to delete user", err)
		return
	}

	BumpAuthGeneration()
	slog.Info("User deleted successfully", "admin_user", h.AuthenticatedUser, "deleted_user", username)
	h.writeResponse(conn, protocol.StatusOk, fmt.Sprintf("User '%s' deleted successfully", username), nil)
}
