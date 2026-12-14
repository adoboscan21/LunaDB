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

// HandleCollectionCreate procesa CmdCollectionCreate validando nombres reservados y permisos.
func (h *ConnectionHandler) HandleCollectionCreate(r io.Reader, conn net.Conn) {
	remoteAddr := remoteAddrString(conn)

	collectionName, err := protocol.ReadCollectionCreateCommand(r)
	if err != nil {
		recordWireError(r, err)
		slog.Error("Failed to read CREATE_COLLECTION command payload", "error", err, "remote_addr", remoteAddr)
		h.writeResponse(conn, protocol.StatusBadCommand, "Invalid CREATE_COLLECTION command format", nil)
		return
	}

	if err := ValidateUserCollectionName(collectionName); err != nil {
		h.writeResponse(conn, protocol.StatusBadRequest, err.Error(), nil)
		return
	}

	if !h.hasPermission(collectionName, globalconst.PermissionWrite) {
		slog.Warn("Unauthorized collection create attempt", "user", h.AuthenticatedUser, "collection", collectionName)
		h.writeResponse(conn, protocol.StatusUnauthorized, fmt.Sprintf("UNAUTHORIZED: You do not have write permission for collection '%s'", collectionName), nil)
		return
	}

	if !h.checkWritableOrRespond(conn) {
		return
	}

	if h.CollectionManager.CollectionExists(collectionName) {
		h.writeResponse(conn, protocol.StatusBadRequest, fmt.Sprintf("ERROR: Collection '%s' already exists.", collectionName), nil)
		return
	}

	if _, err := h.CollectionManager.CreateCollection(collectionName); err != nil {
		h.writeMappedStoreError(conn, protocol.StatusError, fmt.Sprintf("ERROR: Failed to create collection '%s': %v", collectionName, err), err)
		return
	}

	slog.Info("Collection created", "user", h.AuthenticatedUser, "collection", collectionName)
	h.writeResponse(conn, protocol.StatusOk, fmt.Sprintf("OK: Collection '%s' created.", collectionName), nil)
}

// HandleCollectionDelete procesa CmdCollectionDelete impidiendo el borrado de colecciones internas.
func (h *ConnectionHandler) HandleCollectionDelete(r io.Reader, conn net.Conn) {
	remoteAddr := remoteAddrString(conn)

	collectionName, err := protocol.ReadCollectionDeleteCommand(r)
	if err != nil {
		recordWireError(r, err)
		slog.Error("Failed to read DELETE_COLLECTION command payload", "error", err, "remote_addr", remoteAddr)
		h.writeResponse(conn, protocol.StatusBadCommand, "Invalid DELETE_COLLECTION command format", nil)
		return
	}

	if err := ValidateUserCollectionName(collectionName); err != nil {
		h.writeResponse(conn, protocol.StatusBadRequest, err.Error(), nil)
		return
	}

	if !h.hasPermission(collectionName, globalconst.PermissionWrite) {
		slog.Warn("Unauthorized collection delete attempt", "user", h.AuthenticatedUser, "collection", collectionName)
		h.writeResponse(conn, protocol.StatusUnauthorized, fmt.Sprintf("UNAUTHORIZED: You do not have write permission for collection '%s'", collectionName), nil)
		return
	}

	if !h.checkWritableOrRespond(conn) {
		return
	}

	if !h.CollectionManager.CollectionExists(collectionName) {
		h.writeResponse(conn, protocol.StatusNotFound, fmt.Sprintf("NOT FOUND: Collection '%s' does not exist for deletion", collectionName), nil)
		return
	}

	if err := h.CollectionManager.DeleteCollection(collectionName); err != nil {
		slog.Error("Failed to delete collection", "collection", collectionName, "error", err)
		h.writeMappedStoreError(conn, protocol.StatusError, fmt.Sprintf("Failed to delete collection: %v", err), err)
		return
	}

	slog.Info("Collection deleted", "user", h.AuthenticatedUser, "collection", collectionName)
	h.writeResponse(conn, protocol.StatusOk, fmt.Sprintf("OK: Collection '%s' deleted.", collectionName), nil)
}

// handleCollectionList lista únicamente colecciones de usuario accesibles (excluyendo '_system' y buckets internos).
func (h *ConnectionHandler) handleCollectionList(_ io.Reader, conn net.Conn) {
	allCollectionNames := h.CollectionManager.ListCollections()
	accessibleCollections := make([]string, 0, len(allCollectionNames))

	for _, name := range allCollectionNames {
		if IsReservedCollectionName(name) {
			continue
		}
		if h.hasPermission(name, globalconst.PermissionRead) {
			accessibleCollections = append(accessibleCollections, name)
		}
	}

	bsonData, err := bson.Marshal(bson.M{"list": accessibleCollections})
	if err != nil {
		slog.Error("Failed to marshal collection names to BSON", "error", err)
		h.writeResponse(conn, protocol.StatusError, "Failed to marshal collection names", nil)
		return
	}

	h.writeResponse(conn, protocol.StatusOk, "OK: Accessible collections listed", bsonData)
}

// HandleCollectionIndexCreate procesa CmdCollectionIndexCreate ejecutando backfill atómico en disco.
func (h *ConnectionHandler) HandleCollectionIndexCreate(r io.Reader, conn net.Conn) {
	remoteAddr := remoteAddrString(conn)

	collectionName, fieldName, err := protocol.ReadCollectionIndexCreateCommand(r)
	if err != nil {
		recordWireError(r, err)
		slog.Error("Failed to read CREATE_INDEX command payload", "error", err, "remote_addr", remoteAddr)
		h.writeResponse(conn, protocol.StatusBadCommand, "Invalid CREATE_COLLECTION_INDEX command format", nil)
		return
	}

	if err := ValidateUserCollectionName(collectionName); err != nil {
		h.writeResponse(conn, protocol.StatusBadRequest, err.Error(), nil)
		return
	}
	if fieldName == "" {
		h.writeResponse(conn, protocol.StatusBadRequest, "Field name cannot be empty", nil)
		return
	}

	if !h.hasPermission(collectionName, globalconst.PermissionWrite) {
		slog.Warn("Unauthorized index create attempt", "user", h.AuthenticatedUser, "collection", collectionName, "field", fieldName)
		h.writeResponse(conn, protocol.StatusUnauthorized, fmt.Sprintf("UNAUTHORIZED: You do not have write permission for collection '%s'", collectionName), nil)
		return
	}

	if !h.CollectionManager.CollectionExists(collectionName) {
		h.writeResponse(conn, protocol.StatusNotFound, fmt.Sprintf("NOT FOUND: Collection '%s' does not exist", collectionName), nil)
		return
	}

	colStore := h.CollectionManager.GetCollection(collectionName)
	if err := colStore.CreateIndex(fieldName); err != nil {
		slog.Error("Failed to create index", "collection", collectionName, "field", fieldName, "error", err)
		if errors.Is(err, store.ErrInvalidIndexField) {
			h.writeResponse(conn, protocol.StatusBadRequest, err.Error(), nil)
			return
		}
		h.writeMappedStoreError(conn, protocol.StatusError, fmt.Sprintf("Failed to create index: %v", err), err)
		return
	}

	slog.Info("Index created on collection", "user", h.AuthenticatedUser, "collection", collectionName, "field", fieldName)
	h.writeResponse(conn, protocol.StatusOk, fmt.Sprintf("OK: Index for field '%s' on collection '%s' created and backfilled.", fieldName, collectionName), nil)
}

// HandleCollectionIndexDelete procesa CmdCollectionIndexDelete.
func (h *ConnectionHandler) HandleCollectionIndexDelete(r io.Reader, conn net.Conn) {
	remoteAddr := remoteAddrString(conn)

	collectionName, fieldName, err := protocol.ReadCollectionIndexDeleteCommand(r)
	if err != nil {
		recordWireError(r, err)
		slog.Error("Failed to read DELETE_INDEX command payload", "error", err, "remote_addr", remoteAddr)
		h.writeResponse(conn, protocol.StatusBadCommand, "Invalid DELETE_COLLECTION_INDEX command format", nil)
		return
	}

	if err := ValidateUserCollectionName(collectionName); err != nil {
		h.writeResponse(conn, protocol.StatusBadRequest, err.Error(), nil)
		return
	}
	if fieldName == "" {
		h.writeResponse(conn, protocol.StatusBadRequest, "Field name cannot be empty", nil)
		return
	}

	if !h.hasPermission(collectionName, globalconst.PermissionWrite) {
		slog.Warn("Unauthorized index delete attempt", "user", h.AuthenticatedUser, "collection", collectionName, "field", fieldName)
		h.writeResponse(conn, protocol.StatusUnauthorized, fmt.Sprintf("UNAUTHORIZED: You do not have write permission for collection '%s'", collectionName), nil)
		return
	}

	if !h.CollectionManager.CollectionExists(collectionName) {
		h.writeResponse(conn, protocol.StatusNotFound, fmt.Sprintf("NOT FOUND: Collection '%s' does not exist", collectionName), nil)
		return
	}

	colStore := h.CollectionManager.GetCollection(collectionName)
	if err := colStore.DeleteIndex(fieldName); err != nil {
		slog.Error("Failed to delete index", "collection", collectionName, "field", fieldName, "error", err)
		if errors.Is(err, store.ErrInvalidIndexField) {
			h.writeResponse(conn, protocol.StatusBadRequest, err.Error(), nil)
			return
		}
		h.writeMappedStoreError(conn, protocol.StatusError, fmt.Sprintf("Failed to delete index: %v", err), err)
		return
	}

	slog.Info("Index deleted from collection", "user", h.AuthenticatedUser, "collection", collectionName, "field", fieldName)
	h.writeResponse(conn, protocol.StatusOk, fmt.Sprintf("OK: Index for field '%s' on collection '%s' deleted.", fieldName, collectionName), nil)
}

// handleCollectionIndexList procesa CmdCollectionIndexList.
func (h *ConnectionHandler) handleCollectionIndexList(r io.Reader, conn net.Conn) {
	remoteAddr := remoteAddrString(conn)

	collectionName, err := protocol.ReadCollectionIndexListCommand(r)
	if err != nil {
		recordWireError(r, err)
		slog.Error("Failed to read LIST_INDEXES command payload", "error", err, "remote_addr", remoteAddr)
		h.writeResponse(conn, protocol.StatusBadCommand, "Invalid LIST_COLLECTION_INDEXES command format", nil)
		return
	}

	if err := ValidateUserCollectionName(collectionName); err != nil {
		h.writeResponse(conn, protocol.StatusBadRequest, err.Error(), nil)
		return
	}

	if !h.hasPermission(collectionName, globalconst.PermissionRead) {
		slog.Warn("Unauthorized index list attempt", "user", h.AuthenticatedUser, "collection", collectionName)
		h.writeResponse(conn, protocol.StatusUnauthorized, fmt.Sprintf("UNAUTHORIZED: You do not have read permission for collection '%s'", collectionName), nil)
		return
	}

	if !h.CollectionManager.CollectionExists(collectionName) {
		h.writeResponse(conn, protocol.StatusNotFound, fmt.Sprintf("NOT FOUND: Collection '%s' does not exist", collectionName), nil)
		return
	}

	colStore := h.CollectionManager.GetCollection(collectionName)
	indexedFields := colStore.ListIndexes()
	indexSpecs := colStore.ListIndexSpecs()

	bsonResponse, err := bson.Marshal(bson.M{"list": indexedFields, "specs": indexSpecs})
	if err != nil {
		slog.Error("Failed to marshal index list", "collection", collectionName, "error", err)
		h.writeResponse(conn, protocol.StatusError, "Failed to marshal index list", nil)
		return
	}

	h.writeResponse(conn, protocol.StatusOk, fmt.Sprintf("OK: Indexes for collection '%s' retrieved.", collectionName), bsonResponse)
}
