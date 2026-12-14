package handler

import (
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"

	"lunadb/internal/globalconst"
	"lunadb/internal/protocol"
	"lunadb/internal/store"
)

func isExpectedTxCommitError(err error) bool {
	return errors.Is(err, store.ErrMVCCConflict) ||
		errors.Is(err, store.ErrKeyExists) ||
		errors.Is(err, store.ErrUniqueViolation) ||
		errors.Is(err, store.ErrSchemaViolation) ||
		errors.Is(err, store.ErrInvalidUpdateOp) ||
		errors.Is(err, store.ErrInvalidUpdatePath) ||
		errors.Is(err, store.ErrTypeMismatch) ||
		errors.Is(err, store.ErrNumericOverflow) ||
		errors.Is(err, store.ErrImmutableField)
}

// handleBegin starts a new transaction for the current connection.
func (h *ConnectionHandler) handleBegin(_ io.Reader, conn net.Conn) {
	if h.CurrentTransactionID != "" {
		h.writeResponse(conn, protocol.StatusError, "ERROR: A transaction is already in progress.", nil)
		return
	}

	txID, err := h.TransactionManager.Begin()
	if err != nil {
		slog.Error("Failed to begin new transaction", "error", err, "remote_addr", remoteAddrString(conn))
		h.writeMappedStoreError(conn, protocol.StatusError, fmt.Sprintf("ERROR: Could not start a new transaction: %v", err), err)
		return
	}

	h.CurrentTransactionID = txID
	slog.Info("Transaction started", "txID", txID, "user", h.AuthenticatedUser)
	h.writeResponse(conn, protocol.StatusOk, "OK: Transaction started.", []byte(txID))
}

// HandleCommit commits the current connection's MVCC Snapshot Isolation transaction after re-validating write RBAC.
func (h *ConnectionHandler) HandleCommit(_ io.Reader, conn net.Conn) {
	if h.CurrentTransactionID == "" {
		h.writeResponse(conn, protocol.StatusError, "ERROR: No transaction in progress to commit.", nil)
		return
	}

	txID := h.CurrentTransactionID
	h.CurrentTransactionID = ""

	for _, col := range h.TransactionManager.WriteSetCollections(txID) {
		if !h.hasPermission(col, globalconst.PermissionWrite) {
			_ = h.TransactionManager.Rollback(txID)
			slog.Warn("Transaction commit rejected due to revoked write permission", "txID", txID, "user", h.AuthenticatedUser, "collection", col)
			h.writeResponse(conn, protocol.StatusUnauthorized, fmt.Sprintf("UNAUTHORIZED: No write permission for '%s'", col), nil)
			return
		}
	}

	commitLSN, err := h.TransactionManager.CommitWithLSN(txID)
	if err != nil {
		if isExpectedTxCommitError(err) {
			slog.Debug("Transaction commit rejected due to expected conflict or constraint", "txID", txID, "error", err, "user", h.AuthenticatedUser)
		} else {
			slog.Error("Transaction failed to commit and was rolled back", "txID", txID, "error", err, "user", h.AuthenticatedUser)
		}
		h.writeMappedStoreError(conn, protocol.StatusError, fmt.Sprintf("ERROR: Transaction failed and was rolled back: %v", err), err)
		return
	}

	slog.Info("Transaction committed successfully", "txID", txID, "commit_lsn", commitLSN, "user", h.AuthenticatedUser)
	h.writeResponse(conn, protocol.StatusOk, h.formatMutationMessage("OK: Transaction committed successfully.", commitLSN), h.commitLSNDataOrNil(commitLSN))
}

// handleRollback explicitly cancels the current connection's transaction.
func (h *ConnectionHandler) handleRollback(_ io.Reader, conn net.Conn) {
	if h.CurrentTransactionID == "" {
		h.writeResponse(conn, protocol.StatusError, "ERROR: No transaction in progress to roll back.", nil)
		return
	}

	txID := h.CurrentTransactionID
	h.CurrentTransactionID = ""

	if err := h.TransactionManager.Rollback(txID); err != nil {
		slog.Error("Error during transaction rollback", "txID", txID, "error", err, "user", h.AuthenticatedUser)
		h.writeResponse(conn, protocol.StatusError, fmt.Sprintf("ERROR: An error occurred during rollback: %v", err), nil)
		return
	}

	slog.Info("Transaction rolled back by user", "txID", txID, "user", h.AuthenticatedUser)
	h.writeResponse(conn, protocol.StatusOk, "OK: Transaction rolled back successfully.", nil)
}
