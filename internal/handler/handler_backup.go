package handler

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"time"

	"lunadb/internal/globalconst"
	"lunadb/internal/protocol"
	"lunadb/internal/store"
)

var backupSeqCounter uint64

// handleBackup genera un backup unificado consistente bajo barrera global con nombre único sin colisiones.
func (h *ConnectionHandler) handleBackup(_ io.Reader, conn net.Conn) {
	remoteAddr := remoteAddrString(conn)

	if !h.IsRoot {
		slog.Warn("Unauthorized backup attempt", "user", h.AuthenticatedUser, "remote_addr", remoteAddr)
		h.writeResponse(conn, protocol.StatusUnauthorized, "UNAUTHORIZED: Only root can trigger a manual backup.", nil)
		return
	}

	slog.Info("Unified backup initiated", "user", h.AuthenticatedUser, "remote_addr", remoteAddr)

	eng := store.GetEngine()
	if eng != nil && eng.ObjectStore() != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Minute)
		defer cancel()
		s3Key, _, err := store.CreateBackupToS3(ctx, eng.ObjectStore(), eng.BackupEncryptionKey())
		if err != nil {
			slog.Error("Online S3/R2 streaming backup failed", "user", h.AuthenticatedUser, "error", err)
			h.writeResponse(conn, protocol.StatusError, fmt.Sprintf("ERROR: S3 backup failed: %v", err), nil)
			return
		}
		slog.Info("Online S3/R2 streaming backup completed", "user", h.AuthenticatedUser, "s3_key", s3Key)
		h.writeResponse(conn, protocol.StatusOk, fmt.Sprintf("OK: Backup completed successfully. Uploaded to 's3://%s/%s'.", eng.ObjectStore().Bucket(), s3Key), nil)
		return
	}

	baseBackupDir := globalconst.BackupsDirName
	if err := os.MkdirAll(baseBackupDir, 0750); err != nil {
		slog.Error("Failed to create backups directory", "error", err)
		h.writeResponse(conn, protocol.StatusError, "ERROR: Failed to create backups directory.", nil)
		return
	}

	now := time.Now().UTC()
	seq := atomic.AddUint64(&backupSeqCounter, 1)
	var encKey []byte
	if eng != nil {
		encKey = eng.BackupEncryptionKey()
	}
	ext := ".tar.zst"
	if len(encKey) > 0 {
		ext = ".tar.zst.enc"
	}
	backupName := fmt.Sprintf("lunadb_backup_%s_%06d_%d%s", now.Format("20060102_150405"), now.Nanosecond()/1000, seq, ext)
	backupFilePath := filepath.Join(baseBackupDir, backupName)

	if _, err := store.CreateEncryptedOrPlainLocalBackup(backupFilePath, encKey); err != nil {
		slog.Error("Online backup failed", "user", h.AuthenticatedUser, "error", err)
		_ = os.Remove(backupFilePath)
		h.writeResponse(conn, protocol.StatusError, fmt.Sprintf("ERROR: Backup failed: %v", err), nil)
		return
	}

	slog.Info("Online backup completed successfully", "user", h.AuthenticatedUser, "file", backupName)
	h.writeResponse(conn, protocol.StatusOk, fmt.Sprintf("OK: Backup completed successfully. Saved as '%s'.", backupName), nil)
}

// HandleRestore restaura desde un backup validando estrictamente fronteras de directorio, archivos y coordinación global.
func (h *ConnectionHandler) HandleRestore(r io.Reader, conn net.Conn) {
	remoteAddr := remoteAddrString(conn)

	// Siempre consumir el nombre del backup del stream TCP primero para evitar desincronización si no es root.
	rawBackupName, err := protocol.ReadRestoreCommand(r)
	if err != nil {
		recordWireError(r, err)
		slog.Error("Failed to read RESTORE command payload", "remote_addr", remoteAddr, "error", err)
		h.writeResponse(conn, protocol.StatusBadCommand, "Invalid RESTORE command format.", nil)
		return
	}

	if !h.IsRoot {
		slog.Warn("Unauthorized restore attempt", "user", h.AuthenticatedUser, "remote_addr", remoteAddr)
		h.writeResponse(conn, protocol.StatusUnauthorized, "UNAUTHORIZED: Only root can trigger a restore.", nil)
		return
	}

	// Support online restore directly from S3/R2 when prefix "s3://" is specified and S3 object store is configured.
	if strings.HasPrefix(rawBackupName, "s3://") {
		eng := store.GetEngine()
		if eng == nil || eng.ObjectStore() == nil {
			h.writeResponse(conn, protocol.StatusBadRequest, "ERROR: S3 object storage is not configured on this server.", nil)
			return
		}
		if h.CurrentTransactionID != "" && h.TransactionManager != nil {
			_ = h.TransactionManager.Rollback(h.CurrentTransactionID)
			h.CurrentTransactionID = ""
		}
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Minute)
		defer cancel()
		if err := store.RestoreBackupFromS3(ctx, eng.ObjectStore(), rawBackupName, store.RestoreOptions{}); err != nil {
			slog.Error("S3 online restore failed", "s3_uri", rawBackupName, "error", err)
			h.writeResponse(conn, protocol.StatusError, fmt.Sprintf("ERROR: S3 restore failed: %v", err), nil)
			return
		}
		BumpAuthGeneration()
		h.writeResponse(conn, protocol.StatusOk, fmt.Sprintf("OK: Restore from '%s' completed successfully. Database reloaded and ready.", rawBackupName), nil)
		return
	}

	if rawBackupName == "" ||
		rawBackupName == "." ||
		rawBackupName == ".." ||
		strings.ContainsAny(rawBackupName, `/\:`+"\x00") ||
		filepath.Base(rawBackupName) != rawBackupName {
		h.writeResponse(conn, protocol.StatusBadRequest, "Invalid or unsafe backup filename.", nil)
		return
	}

	absBackupsDir, err := filepath.Abs(globalconst.BackupsDirName)
	if err != nil {
		h.writeResponse(conn, protocol.StatusError, "ERROR: Failed to resolve backups directory.", nil)
		return
	}
	absBackupFile, err := filepath.Abs(filepath.Join(absBackupsDir, rawBackupName))
	if err != nil {
		h.writeResponse(conn, protocol.StatusBadRequest, "Invalid backup path.", nil)
		return
	}
	if !strings.HasPrefix(absBackupFile, absBackupsDir+string(filepath.Separator)) {
		h.writeResponse(conn, protocol.StatusBadRequest, "Backup path escapes backups directory boundary.", nil)
		return
	}

	info, statErr := os.Stat(absBackupFile)
	if os.IsNotExist(statErr) {
		h.writeResponse(conn, protocol.StatusNotFound, fmt.Sprintf("ERROR: Backup file '%s' not found.", rawBackupName), nil)
		return
	}
	if statErr != nil {
		h.writeResponse(conn, protocol.StatusError, "ERROR: Failed to access backup file.", nil)
		return
	}
	if info.IsDir() {
		h.writeResponse(conn, protocol.StatusBadRequest, "Invalid backup target: path is a directory.", nil)
		return
	}

	slog.Warn("DESTRUCTIVE ACTION: Online Restore initiated", "user", h.AuthenticatedUser, "backup_name", rawBackupName, "remote_addr", remoteAddr)

	if h.CurrentTransactionID != "" && h.TransactionManager != nil {
		_ = h.TransactionManager.Rollback(h.CurrentTransactionID)
		h.CurrentTransactionID = ""
	}

	// RestoreBackup validates the archive SHA-256 manifest, aborts active transactions,
	// atomically replaces the Pebble data directory, and reloads CollectionManager.
	if err := store.RestoreBackup(absBackupFile, store.RestoreOptions{}); err != nil {
		slog.Error("Restore failed", "backup_name", rawBackupName, "error", err)
		h.writeResponse(conn, protocol.StatusError, fmt.Sprintf("ERROR: Restore failed: %v", err), nil)
		return
	}

	BumpAuthGeneration()
	slog.Info("Restore completed successfully", "backup_name", rawBackupName, "user", h.AuthenticatedUser)
	msg := fmt.Sprintf("OK: Restore from file '%s' completed successfully. Database reloaded and ready.", rawBackupName)
	h.writeResponse(conn, protocol.StatusOk, msg, nil)
}
