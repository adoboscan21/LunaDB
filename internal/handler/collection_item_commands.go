package handler

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"time"

	"github.com/google/uuid"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/bsontype"

	"lunadb/internal/globalconst"
	"lunadb/internal/protocol"
	"lunadb/internal/store"
)

// HandleCollectionItemSet procesa CmdCollectionItemSet validando RBAC y nombre de colección ANTES de tocar el motor
// y ejecutando inserción atómica MustNotExist sin TOCTOU.
func (h *ConnectionHandler) HandleCollectionItemSet(r io.Reader, conn net.Conn) {
	collectionName, key, value, err := protocol.ReadCollectionItemSetCommand(r)
	if err != nil {
		recordWireError(r, err)
		slog.Error("Failed to read COLLECTION_ITEM_SET command payload", "error", err)
		h.writeResponse(conn, protocol.StatusBadCommand, "Invalid COLLECTION_ITEM_SET command format", nil)
		return
	}

	if err := ValidateUserCollectionName(collectionName); err != nil {
		h.writeResponse(conn, protocol.StatusBadRequest, err.Error(), nil)
		return
	}
	if len(value) == 0 {
		h.writeResponse(conn, protocol.StatusBadRequest, "Collection name or value cannot be empty", nil)
		return
	}
	if len(key) > store.MaxKeySize {
		h.writeResponse(conn, protocol.StatusBadRequest, "Key exceeds maximum allowed size", nil)
		return
	}

	// Validación RBAC estrictamente ANTES de abrir/crear buckets o consultar existencia de claves (P0-03).
	if !h.hasPermission(collectionName, globalconst.PermissionWrite) {
		h.writeResponse(conn, protocol.StatusUnauthorized, fmt.Sprintf("UNAUTHORIZED: No write permission for '%s'", collectionName), nil)
		return
	}

	if colStore, exists := h.CollectionManager.GetCollectionIfExists(collectionName); exists {
		if colSchema := colStore.GetSchema(); colSchema != nil {
			if err := store.ValidateNoDuplicateBSONKeysForSchema(collectionName, value, colSchema); err != nil {
				h.writeMappedStoreError(conn, protocol.StatusBadRequest, fmt.Sprintf("BAD REQUEST: %v", err), err)
				return
			}
		}
	}

	var data bson.M
	if err := bson.Unmarshal(value, &data); err != nil || data == nil {
		h.writeResponse(conn, protocol.StatusBadRequest, "Invalid value. Must be a BSON object.", nil)
		return
	}

	// Lógica Transaccional
	if h.CurrentTransactionID != "" {
		if key == "" {
			key = uuid.New().String()
		}
		data[globalconst.ID] = key
		finalValueForTx, err := bson.Marshal(data)
		if err != nil {
			h.writeResponse(conn, protocol.StatusError, "Failed to marshal BSON document", nil)
			return
		}
		op := store.WriteOperation{
			Collection: collectionName,
			Key:        key,
			Value:      finalValueForTx,
			OpType:     store.OpTypeSet,
		}
		if err := h.TransactionManager.RecordWrite(h.CurrentTransactionID, op); err != nil {
			h.writeMappedStoreError(conn, protocol.StatusError, "ERROR: Failed to record in transaction: "+err.Error(), err)
			return
		}
		txRespBytes, err := bson.Marshal(bson.D{
			{Key: "document", Value: bson.RawValue{Type: bsontype.EmbeddedDocument, Value: finalValueForTx}},
		})
		if err != nil {
			h.writeResponse(conn, protocol.StatusError, "Failed to marshal transaction response envelope", nil)
			return
		}
		h.writeResponse(conn, protocol.StatusOk, "OK: Operation queued in transaction.", txRespBytes)
		return
	}

	if !h.checkWritableOrRespond(conn) {
		return
	}

	colStore, exists := h.CollectionManager.GetCollectionIfExists(collectionName)
	if !exists {
		var cErr error
		colStore, cErr = h.CollectionManager.CreateCollection(collectionName)
		if cErr != nil {
			h.writeMappedStoreError(conn, protocol.StatusError, fmt.Sprintf("ERROR: Failed to open collection '%s': %v", collectionName, cErr), cErr)
			return
		}
	}
	now := time.Now().UTC()
	data[globalconst.UPDATED_AT] = now
	if _, exists := data[globalconst.CREATED_AT]; !exists {
		data[globalconst.CREATED_AT] = now
	}

	autoKey := key == ""
	maxAttempts := 1
	if autoKey {
		maxAttempts = 5
	}

	var finalValue []byte
	for attempt := 0; attempt < maxAttempts; attempt++ {
		candidateKey := key
		if autoKey {
			candidateKey = uuid.New().String()
		}
		data[globalconst.ID] = candidateKey
		var marshalErr error
		finalValue, marshalErr = bson.Marshal(data)
		if marshalErr != nil {
			h.writeResponse(conn, protocol.StatusError, "Failed to serialize document", nil)
			return
		}

		insErr := colStore.Insert(candidateKey, finalValue)
		if insErr == nil {
			key = candidateKey
			lsn := currentEngineLSN()
			respDoc := bson.D{
				{Key: "document", Value: bson.RawValue{Type: bsontype.EmbeddedDocument, Value: finalValue}},
			}
			if lsn > 0 {
				respDoc = append(respDoc, bson.E{Key: "commit_lsn", Value: int64(lsn)})
			}
			respBytes, mErr := bson.Marshal(respDoc)
			if mErr != nil {
				h.writeResponse(conn, protocol.StatusError, "Failed to serialize set response envelope", nil)
				return
			}
			slog.Info("Item set in collection", "user", h.AuthenticatedUser, "collection", collectionName, "key", key)
			h.writeResponse(conn, protocol.StatusOk, fmt.Sprintf("OK: Key '%s' set in collection '%s'", key, collectionName), respBytes)
			return
		}
		if errors.Is(insErr, store.ErrKeyExists) {
			if autoKey {
				continue
			}
			h.writeMappedStoreError(conn, protocol.StatusError, fmt.Sprintf("ERROR: Key '%s' already exists in collection '%s'. Use 'update'.", candidateKey, collectionName), insErr)
			return
		}
		h.writeMappedStoreError(conn, protocol.StatusError, fmt.Sprintf("ERROR: Failed to store key '%s': %v", candidateKey, insErr), insErr)
		return
	}

	h.writeResponse(conn, protocol.StatusError, "Failed to generate a unique ID", nil)
}

type updateManyPayload struct {
	ID    string   `bson:"_id"`
	Patch bson.Raw `bson:"patch"`
}

// HandleCollectionItemUpdateMany procesa múltiples actualizaciones validando integridad y errores.
func (h *ConnectionHandler) HandleCollectionItemUpdateMany(r io.Reader, conn net.Conn) {
	collectionName, value, err := protocol.ReadCollectionItemUpdateManyCommand(r)
	if err != nil {
		recordWireError(r, err)
		h.writeResponse(conn, protocol.StatusBadCommand, "Invalid UPDATE_MANY command format", nil)
		return
	}

	if err := ValidateUserCollectionName(collectionName); err != nil {
		h.writeResponse(conn, protocol.StatusBadRequest, err.Error(), nil)
		return
	}
	if !h.hasPermission(collectionName, globalconst.PermissionWrite) {
		h.writeResponse(conn, protocol.StatusUnauthorized, "UNAUTHORIZED", nil)
		return
	}
	if !h.checkWritableOrRespond(conn) {
		return
	}

	var colStore store.DataStore
	if cs, exists := h.CollectionManager.GetCollectionIfExists(collectionName); exists {
		colStore = cs
		if colSchema := cs.GetSchema(); colSchema != nil {
			if err := store.ValidateNoDuplicateBSONKeysForSchema(collectionName, value, colSchema); err != nil {
				h.writeMappedStoreError(conn, protocol.StatusBadRequest, fmt.Sprintf("BAD REQUEST: %v", err), err)
				return
			}
		}
	}

	var payload struct {
		Array []updateManyPayload `bson:"array"`
	}
	if err := bson.Unmarshal(value, &payload); err != nil {
		h.writeResponse(conn, protocol.StatusBadRequest, "Invalid BSON array format", nil)
		return
	}
	if len(payload.Array) > int(protocol.MaxDeleteKeysCount) {
		h.writeResponse(conn, protocol.StatusBadRequest, fmt.Sprintf("Update batch exceeds maximum allowed limit (%d)", protocol.MaxDeleteKeysCount), nil)
		return
	}

	if h.CurrentTransactionID == "" && colStore == nil {
		h.writeResponse(conn, protocol.StatusNotFound, fmt.Sprintf("NOT FOUND: Collection '%s' does not exist", collectionName), nil)
		return
	}

	now := time.Now().UTC()
	patchesByID := make(map[string][]*store.UpdatePlan, len(payload.Array))
	var failedKeys []string
	var txOpsToRecord []store.WriteOperation
	var txSimDocs map[string][]byte
	if h.CurrentTransactionID != "" {
		txSimDocs = make(map[string][]byte, len(payload.Array))
	}

	// Validate and compile every item BEFORE recording any TX ops so partial errors never poison the transaction.
	for _, p := range payload.Array {
		if p.ID == "" || len(p.ID) > store.MaxKeySize || len(p.Patch) == 0 {
			failedKeys = append(failedKeys, p.ID)
			continue
		}
		uPlan, compileErr := store.CompileUpdateSpec([]byte(p.Patch))
		if compileErr != nil {
			h.writeMappedStoreError(conn, protocol.StatusBadRequest, fmt.Sprintf("BAD REQUEST: %v", compileErr), compileErr)
			return
		}

		if h.CurrentTransactionID != "" {
			existingValue, found := txSimDocs[p.ID]
			if !found {
				var effErr error
				existingValue, found, effErr = h.TransactionManager.GetEffectiveValue(h.CurrentTransactionID, collectionName, p.ID)
				if effErr != nil || !found {
					failedKeys = append(failedKeys, p.ID)
					continue
				}
			}
			nextVal, _, applyErr := uPlan.Apply(existingValue, p.ID, now, false)
			if applyErr != nil {
				h.writeMappedStoreError(conn, protocol.StatusBadRequest, fmt.Sprintf("BAD REQUEST: %v", applyErr), applyErr)
				return
			}
			txSimDocs[p.ID] = nextVal
			txOpsToRecord = append(txOpsToRecord, store.WriteOperation{Collection: collectionName, Key: p.ID, Value: []byte(p.Patch), OpType: store.OpTypeMutate})
			continue
		}

		patchesByID[p.ID] = append(patchesByID[p.ID], uPlan)
	}

	if h.CurrentTransactionID != "" {
		for _, op := range txOpsToRecord {
			if err := h.TransactionManager.RecordWrite(h.CurrentTransactionID, op); err != nil {
				h.writeMappedStoreError(conn, protocol.StatusError, "ERROR: Failed to record update in transaction: "+err.Error(), err)
				return
			}
		}
		h.writeResponse(conn, protocol.StatusOk, fmt.Sprintf("OK: %d ops queued.", len(txOpsToRecord)), nil)
		return
	}

	updatedCount := 0
	if len(patchesByID) > 0 {
		patchFns := make(map[string]func(existing []byte) ([]byte, error), len(patchesByID))
		for id, planList := range patchesByID {
			docID := id
			pList := planList
			patchFns[id] = func(existing []byte) ([]byte, error) {
				cur := existing
				for _, pl := range pList {
					var pErr error
					cur, _, pErr = pl.Apply(cur, docID, now, false)
					if pErr != nil {
						return nil, pErr
					}
				}
				return cur, nil
			}
		}
		var diskFailedKeys []string
		var updateErr error
		updatedCount, diskFailedKeys, updateErr = colStore.PatchMany(patchFns)
		failedKeys = append(failedKeys, diskFailedKeys...)
		if updateErr != nil {
			h.writeMappedStoreError(conn, protocol.StatusError, fmt.Sprintf("ERROR: Bulk update failed: %v", updateErr), updateErr)
			return
		}
	}

	lsn := currentEngineLSN()
	msg := h.formatMutationMessage(fmt.Sprintf("OK: %d items updated. %d failed.", updatedCount, len(failedKeys)), lsn)
	var responseData []byte
	if len(failedKeys) > 0 {
		respObj := bson.M{"failed_keys": failedKeys}
		if lsn > 0 {
			respObj["commit_lsn"] = int64(lsn)
		}
		var mErr error
		responseData, mErr = bson.Marshal(respObj)
		if mErr != nil {
			h.writeResponse(conn, protocol.StatusError, "Failed to serialize failed keys response", nil)
			return
		}
	} else {
		responseData = h.commitLSNDataOrNil(lsn)
	}
	h.writeResponse(conn, protocol.StatusOk, msg, responseData)
}

// handleCollectionItemGet procesa CmdCollectionItemGet sin crear colecciones inexistentes y soportando Read-Your-Own-Writes en TX.
func (h *ConnectionHandler) handleCollectionItemGet(r io.Reader, conn net.Conn) {
	collectionName, key, err := protocol.ReadCollectionItemGetCommand(r)
	if err != nil {
		recordWireError(r, err)
		h.writeResponse(conn, protocol.StatusBadCommand, "Invalid GET command format", nil)
		return
	}

	if err := ValidateUserCollectionName(collectionName); err != nil {
		h.writeResponse(conn, protocol.StatusBadRequest, err.Error(), nil)
		return
	}
	if key == "" {
		h.writeResponse(conn, protocol.StatusBadRequest, "Key cannot be empty", nil)
		return
	}

	if !h.hasPermission(collectionName, globalconst.PermissionRead) {
		h.writeResponse(conn, protocol.StatusUnauthorized, "UNAUTHORIZED", nil)
		return
	}

	if h.CurrentTransactionID != "" {
		val, found, effErr := h.TransactionManager.GetEffectiveValue(h.CurrentTransactionID, collectionName, key)
		if effErr != nil {
			h.writeResponse(conn, protocol.StatusError, "ERROR: "+effErr.Error(), nil)
			return
		}
		if found {
			h.writeResponse(conn, protocol.StatusOk, "OK", val)
		} else {
			h.writeResponse(conn, protocol.StatusNotFound, "NOT FOUND", nil)
		}
		return
	}

	colStore, exists := h.CollectionManager.GetCollectionIfExists(collectionName)
	if !exists {
		h.writeResponse(conn, protocol.StatusNotFound, "NOT FOUND", nil)
		return
	}

	var (
		bufferedEncoded bool
		payloadCopy     []byte
		encodeErr       error
	)
	found, vErr := colStore.GetView(context.Background(), nil, key, func(payload []byte) error {
		// Never flush/write to net.Conn while holding Pebble's engine RLock & closer.
		if _, limErr := protocol.CheckUint32Limit(len(payload), protocol.MaxBytesLen, "response payload"); limErr == nil && h.bw != nil && 11+len(payload) <= h.bw.Available() {
			encodeErr = protocol.WriteResponse(h.bw, protocol.StatusOk, "OK", payload)
			bufferedEncoded = encodeErr == nil
			return encodeErr
		}
		payloadCopy = make([]byte, len(payload))
		copy(payloadCopy, payload)
		return nil
	})
	if vErr != nil {
		if encodeErr != nil {
			h.writeErr = encodeErr
			return
		}
		h.writeMappedStoreError(conn, protocol.StatusError, fmt.Sprintf("ERROR: Failed to read key '%s': %v", key, vErr), vErr)
		return
	}
	if !found {
		h.writeResponse(conn, protocol.StatusNotFound, "NOT FOUND", nil)
		return
	}
	if bufferedEncoded {
		h.flushBufferedResponse(conn)
		return
	}
	h.writeResponse(conn, protocol.StatusOk, "OK", payloadCopy)
}

// handleCollectionItemGetMany procesa CmdCollectionItemGetMany (40) en un único snapshot ordenado sin bson.Unmarshal.
func (h *ConnectionHandler) handleCollectionItemGetMany(r io.Reader, conn net.Conn) {
	collectionName, keys, err := protocol.ReadCollectionItemGetManyCommand(r)
	if err != nil {
		recordWireError(r, err)
		h.writeResponse(conn, protocol.StatusBadCommand, "Invalid MGET command format", nil)
		return
	}

	if err := ValidateUserCollectionName(collectionName); err != nil {
		h.writeResponse(conn, protocol.StatusBadRequest, err.Error(), nil)
		return
	}
	if !h.hasPermission(collectionName, globalconst.PermissionRead) {
		h.writeResponse(conn, protocol.StatusUnauthorized, "UNAUTHORIZED", nil)
		return
	}

	for _, k := range keys {
		if k == "" {
			h.writeResponse(conn, protocol.StatusBadRequest, "Key cannot be empty", nil)
			return
		}
		if len(k) > store.MaxKeySize {
			h.writeResponse(conn, protocol.StatusBadRequest, fmt.Sprintf("Key exceeds maximum size of %d bytes", store.MaxKeySize), nil)
			return
		}
	}

	// Deduplicate preserving caller's original request order.
	uniqueKeys := make([]string, 0, len(keys))
	keyToIdx := make(map[string]int, len(keys))
	for _, k := range keys {
		if _, seen := keyToIdx[k]; seen {
			continue
		}
		keyToIdx[k] = len(uniqueKeys)
		uniqueKeys = append(uniqueKeys, k)
	}

	maxRespBytes := int64(protocol.MaxBytesLen) - 4096
	if maxQueryMem, _, _ := GetQueryRuntimeConfig(); maxQueryMem > 0 && maxQueryMem < maxRespBytes {
		maxRespBytes = maxQueryMem
	}
	var estRespBytes int64

	type rawSpan struct {
		off   int
		ln    int
		found bool
	}

	spans := make([]rawSpan, len(uniqueKeys))
	arena := make([]byte, 0, min(len(uniqueKeys)*128, 256*1024))

	if h.CurrentTransactionID != "" {
		for i, k := range uniqueKeys {
			val, found, effErr := h.TransactionManager.GetEffectiveValue(h.CurrentTransactionID, collectionName, k)
			if effErr != nil {
				h.writeMappedStoreError(conn, protocol.StatusError, "ERROR: "+effErr.Error(), effErr)
				return
			}
			if found {
				estRespBytes += int64(len(k) + len(val) + 32)
				if estRespBytes > maxRespBytes {
					h.writeMappedStoreError(conn, protocol.StatusError, "ERROR: MGET response exceeded memory/frame limit", store.ErrResourceExhausted)
					return
				}
				off := len(arena)
				arena = append(arena, val...)
				spans[i] = rawSpan{off: off, ln: len(val), found: true}
			} else {
				estRespBytes += int64(len(k) + 8)
			}
		}
	} else {
		colStore, exists := h.CollectionManager.GetCollectionIfExists(collectionName)
		if exists {
			mErr := colStore.GetManyOrdered(context.Background(), nil, uniqueKeys, func(k string, payloadView []byte) error {
				idx, ok := keyToIdx[k]
				if !ok {
					return nil
				}
				estRespBytes += int64(len(k) + len(payloadView) + 32)
				if estRespBytes > maxRespBytes {
					return fmt.Errorf("%w: MGET response exceeded memory/frame limit", store.ErrResourceExhausted)
				}
				off := len(arena)
				arena = append(arena, payloadView...)
				spans[idx] = rawSpan{off: off, ln: len(payloadView), found: true}
				return nil
			})
			if mErr != nil {
				h.writeMappedStoreError(conn, protocol.StatusError, fmt.Sprintf("ERROR: MGET failed: %v", mErr), mErr)
				return
			}
		}
	}

	results := make(bson.A, 0, len(uniqueKeys))
	missing := make(bson.A, 0)
	for i, k := range uniqueKeys {
		sp := spans[i]
		if sp.found {
			results = append(results, bson.D{
				{Key: globalconst.ID, Value: k},
				{Key: "doc", Value: bson.RawValue{Type: bsontype.EmbeddedDocument, Value: arena[sp.off : sp.off+sp.ln]}},
			})
		} else {
			missing = append(missing, k)
		}
	}

	respBytes, mErr := bson.Marshal(bson.D{
		{Key: "results", Value: results},
		{Key: "missing", Value: missing},
	})
	if mErr != nil {
		h.writeResponse(conn, protocol.StatusError, "Failed to encode MGET response", nil)
		return
	}
	h.writeResponse(conn, protocol.StatusOk, "OK", respBytes)
}

// HandleCollectionItemDelete procesa CmdCollectionItemDelete atómicamente.
func (h *ConnectionHandler) HandleCollectionItemDelete(r io.Reader, conn net.Conn) {
	collectionName, key, err := protocol.ReadCollectionItemDeleteCommand(r)
	if err != nil {
		recordWireError(r, err)
		h.writeResponse(conn, protocol.StatusBadCommand, "Invalid DELETE command format", nil)
		return
	}

	if err := ValidateUserCollectionName(collectionName); err != nil {
		h.writeResponse(conn, protocol.StatusBadRequest, err.Error(), nil)
		return
	}
	if key == "" || len(key) > store.MaxKeySize {
		h.writeResponse(conn, protocol.StatusBadRequest, "Invalid key", nil)
		return
	}

	if !h.hasPermission(collectionName, globalconst.PermissionWrite) {
		h.writeResponse(conn, protocol.StatusUnauthorized, "UNAUTHORIZED", nil)
		return
	}

	if h.CurrentTransactionID != "" {
		op := store.WriteOperation{Collection: collectionName, Key: key, OpType: store.OpTypeDelete}
		if err := h.TransactionManager.RecordWrite(h.CurrentTransactionID, op); err != nil {
			h.writeMappedStoreError(conn, protocol.StatusError, "ERROR: Failed to record: "+err.Error(), err)
			return
		}
		h.writeResponse(conn, protocol.StatusOk, "OK: Delete queued in transaction.", nil)
		return
	}

	if !h.checkWritableOrRespond(conn) {
		return
	}
	colStore, exists := h.CollectionManager.GetCollectionIfExists(collectionName)
	if !exists {
		h.writeResponse(conn, protocol.StatusNotFound, "NOT FOUND", nil)
		return
	}
	if err := colStore.Delete(key); err != nil {
		if errors.Is(err, store.ErrKeyNotFound) {
			h.writeResponse(conn, protocol.StatusNotFound, "NOT FOUND", nil)
			return
		}
		h.writeMappedStoreError(conn, protocol.StatusError, fmt.Sprintf("ERROR: Failed to delete key '%s': %v", key, err), err)
		return
	}

	lsn := currentEngineLSN()
	h.writeResponse(conn, protocol.StatusOk, h.formatMutationMessage(fmt.Sprintf("OK: Key '%s' deleted", key), lsn), h.commitLSNDataOrNil(lsn))
}

// handleCollectionItemList procesa CmdCollectionItemList protegiendo el slice de resultados con sync.Mutex (P0-08).
func (h *ConnectionHandler) handleCollectionItemList(r io.Reader, conn net.Conn) {
	collectionName, err := protocol.ReadCollectionItemListCommand(r)
	if err != nil {
		recordWireError(r, err)
		h.writeResponse(conn, protocol.StatusBadCommand, "Invalid ITEM_LIST command format", nil)
		return
	}

	if err := ValidateUserCollectionName(collectionName); err != nil {
		h.writeResponse(conn, protocol.StatusBadRequest, err.Error(), nil)
		return
	}
	if !h.IsRoot {
		h.writeResponse(conn, protocol.StatusUnauthorized, "UNAUTHORIZED: Only root can list all items.", nil)
		return
	}
	colStore, exists := h.CollectionManager.GetCollectionIfExists(collectionName)
	if !exists {
		h.writeResponse(conn, protocol.StatusNotFound, fmt.Sprintf("NOT FOUND: Collection '%s' does not exist", collectionName), nil)
		return
	}

	budget := newQueryBudget(context.Background(), nil)
	defer budget.Close()
	resultsArray := make([]bson.M, 0)
	var memErr error

	scanErr := colStore.StreamAllContext(budget.ctx, func(k string, vBytes []byte) bool {
		if err := budget.AddMem(int64(len(vBytes)*2 + 128)); err != nil {
			memErr = err
			return false
		}
		var doc bson.M
		if err := bson.Unmarshal(vBytes, &doc); err == nil && doc != nil {
			if _, ok := doc[globalconst.ID]; !ok {
				doc[globalconst.ID] = k
			}
			resultsArray = append(resultsArray, doc)
		}
		return true
	})
	if memErr != nil {
		h.writeMappedStoreError(conn, protocol.StatusError, fmt.Sprintf("ERROR: %v", memErr), memErr)
		return
	}
	if scanErr != nil {
		if errors.Is(scanErr, context.DeadlineExceeded) || errors.Is(scanErr, context.Canceled) {
			scanErr = fmt.Errorf("%w: %v", store.ErrTimeout, scanErr)
		}
		h.writeMappedStoreError(conn, protocol.StatusError, fmt.Sprintf("ERROR: Failed to list items: %v", scanErr), scanErr)
		return
	}

	bsonResponseData, err := bson.Marshal(bson.M{"results": resultsArray})
	if err != nil {
		h.writeResponse(conn, protocol.StatusError, "Failed to serialize items response", nil)
		return
	}
	h.writeResponse(conn, protocol.StatusOk, "OK: Items retrieved", bsonResponseData)
}

// HandleCollectionItemSetMany procesa CmdCollectionItemSetMany validando tipos BSON sin panics (P0-14)
// y garantizando coherencia entre _id y la clave física (P1-16).
func (h *ConnectionHandler) HandleCollectionItemSetMany(r io.Reader, conn net.Conn) {
	collectionName, value, err := protocol.ReadCollectionItemSetManyCommand(r)
	if err != nil {
		recordWireError(r, err)
		h.writeResponse(conn, protocol.StatusBadCommand, "Invalid SET_MANY command format", nil)
		return
	}

	if err := ValidateUserCollectionName(collectionName); err != nil {
		h.writeResponse(conn, protocol.StatusBadRequest, err.Error(), nil)
		return
	}
	if len(value) == 0 {
		h.writeResponse(conn, protocol.StatusBadRequest, "Payload value cannot be empty", nil)
		return
	}
	if !h.hasPermission(collectionName, globalconst.PermissionWrite) {
		h.writeResponse(conn, protocol.StatusUnauthorized, "UNAUTHORIZED", nil)
		return
	}

	rawWrapper := bson.Raw(value)
	if err := rawWrapper.Validate(); err != nil {
		h.writeResponse(conn, protocol.StatusBadRequest, "Invalid BSON wrapper payload", nil)
		return
	}
	rawArray, err := rawWrapper.LookupErr("array")
	if err != nil || rawArray.Type != bsontype.Array {
		h.writeResponse(conn, protocol.StatusBadRequest, "Invalid BSON format: 'array' field must be a BSON array", nil)
		return
	}
	elements, err := rawArray.Array().Elements()
	if err != nil {
		h.writeResponse(conn, protocol.StatusBadRequest, "Invalid BSON array elements", nil)
		return
	}
	if len(elements) > int(protocol.MaxDeleteKeysCount) {
		h.writeResponse(conn, protocol.StatusBadRequest, fmt.Sprintf("Set batch exceeds maximum allowed limit (%d)", protocol.MaxDeleteKeysCount), nil)
		return
	}

	var colSchema *store.CollectionSchema
	if colStore, exists := h.CollectionManager.GetCollectionIfExists(collectionName); exists {
		colSchema = colStore.GetSchema()
	}

	var processedCount, duplicateCount, batchDuplicates, invalidCount int
	now := time.Now().UTC()
	itemsToSet := make(map[string][]byte, len(elements))
	seenInTxBatch := make(map[string]struct{})

	for _, elem := range elements {
		ev := elem.Value()
		if ev.Type != bsontype.EmbeddedDocument {
			invalidCount++
			continue
		}
		doc := ev.Document()
		if err := doc.Validate(); err != nil {
			invalidCount++
			continue
		}
		if colSchema != nil {
			if dupErr := store.ValidateNoDuplicateBSONKeysForSchema(collectionName, doc, colSchema); dupErr != nil {
				h.writeMappedStoreError(conn, protocol.StatusBadRequest, fmt.Sprintf("BAD REQUEST: %v", dupErr), dupErr)
				return
			}
		}

		var key string
		idVal, lookErr := doc.LookupErr(globalconst.ID)
		if lookErr == nil && idVal.Type == bsontype.String {
			key = idVal.StringValue()
		}
		if key == "" {
			key = uuid.New().String()
		}
		if len(key) > store.MaxKeySize {
			invalidCount++
			continue
		}

		newDocBytes, enrichErr := enrichBSONForInsertFast(doc, key, now)
		if enrichErr != nil {
			invalidCount++
			continue
		}

		if h.CurrentTransactionID != "" {
			if _, dup := seenInTxBatch[key]; dup {
				duplicateCount++
				continue
			}
			seenInTxBatch[key] = struct{}{}
			op := store.WriteOperation{Collection: collectionName, Key: key, Value: newDocBytes, OpType: store.OpTypeSet}
			if err := h.TransactionManager.RecordWrite(h.CurrentTransactionID, op); err != nil {
				h.writeMappedStoreError(conn, protocol.StatusError, "ERROR: Failed to record in transaction: "+err.Error(), err)
				return
			}
			processedCount++
		} else {
			if _, alreadyInBatch := itemsToSet[key]; alreadyInBatch {
				batchDuplicates++
				continue
			}
			itemsToSet[key] = newDocBytes
		}
	}

	if h.CurrentTransactionID != "" {
		h.writeResponse(conn, protocol.StatusOk, fmt.Sprintf("OK: %d set ops queued in transaction. %d duplicates skipped. %d invalid.", processedCount, duplicateCount, invalidCount), nil)
		return
	}

	if !h.checkWritableOrRespond(conn) {
		return
	}
	if len(itemsToSet) > 0 {
		colStore, exists := h.CollectionManager.GetCollectionIfExists(collectionName)
		if !exists {
			var cErr error
			colStore, cErr = h.CollectionManager.CreateCollection(collectionName)
			if cErr != nil {
				h.writeMappedStoreError(conn, protocol.StatusError, fmt.Sprintf("ERROR: Failed to open collection '%s': %v", collectionName, cErr), cErr)
				return
			}
		}
		var diskDups int
		var setErr error
		processedCount, diskDups, setErr = colStore.SetMany(itemsToSet)
		if setErr != nil {
			h.writeMappedStoreError(conn, protocol.StatusError, fmt.Sprintf("ERROR: Bulk set failed: %v", setErr), setErr)
			return
		}
		duplicateCount = batchDuplicates + diskDups
	} else {
		duplicateCount = batchDuplicates
	}

	lsn := currentEngineLSN()
	msg := h.formatMutationMessage(fmt.Sprintf("OK: %d items set. %d duplicates skipped. %d invalid.", processedCount, duplicateCount, invalidCount), lsn)
	h.writeResponse(conn, protocol.StatusOk, msg, h.commitLSNDataOrNil(lsn))
}

// HandleCollectionItemDeleteMany procesa CmdCollectionItemDeleteMany validando permisos y colección existente.
func (h *ConnectionHandler) HandleCollectionItemDeleteMany(r io.Reader, conn net.Conn) {
	collectionName, keys, err := protocol.ReadCollectionItemDeleteManyCommand(r)
	if err != nil {
		recordWireError(r, err)
		h.writeResponse(conn, protocol.StatusBadCommand, "Invalid DELETE_MANY command format", nil)
		return
	}

	if err := ValidateUserCollectionName(collectionName); err != nil {
		h.writeResponse(conn, protocol.StatusBadRequest, err.Error(), nil)
		return
	}
	if len(keys) == 0 {
		h.writeResponse(conn, protocol.StatusBadRequest, "Keys array cannot be empty", nil)
		return
	}
	if len(keys) > int(protocol.MaxDeleteKeysCount) {
		h.writeResponse(conn, protocol.StatusBadRequest, fmt.Sprintf("Delete batch exceeds maximum allowed limit (%d)", protocol.MaxDeleteKeysCount), nil)
		return
	}
	if !h.hasPermission(collectionName, globalconst.PermissionWrite) {
		h.writeResponse(conn, protocol.StatusUnauthorized, "UNAUTHORIZED", nil)
		return
	}

	if h.CurrentTransactionID != "" {
		for _, key := range keys {
			op := store.WriteOperation{Collection: collectionName, Key: key, OpType: store.OpTypeDelete}
			if err := h.TransactionManager.RecordWrite(h.CurrentTransactionID, op); err != nil {
				h.writeMappedStoreError(conn, protocol.StatusError, "ERROR: Failed to record delete in transaction: "+err.Error(), err)
				return
			}
		}
		h.writeResponse(conn, protocol.StatusOk, fmt.Sprintf("OK: %d delete ops queued.", len(keys)), nil)
		return
	}

	if !h.checkWritableOrRespond(conn) {
		return
	}
	colStore, exists := h.CollectionManager.GetCollectionIfExists(collectionName)
	if !exists {
		h.writeResponse(conn, protocol.StatusOk, "OK: 0 keys deleted.", nil)
		return
	}
	deletedCount, delErr := colStore.DeleteMany(keys)
	if delErr != nil {
		h.writeMappedStoreError(conn, protocol.StatusError, fmt.Sprintf("ERROR: Bulk delete failed: %v", delErr), delErr)
		return
	}

	lsn := currentEngineLSN()
	h.writeResponse(conn, protocol.StatusOk, h.formatMutationMessage(fmt.Sprintf("OK: %d keys deleted.", deletedCount), lsn), h.commitLSNDataOrNil(lsn))
}

// HandleCollectionUpdateWhere procesa CmdCollectionUpdateWhere por lotes acotados.
func (h *ConnectionHandler) HandleCollectionUpdateWhere(r io.Reader, conn net.Conn) {
	collectionName, queryBSON, patchBSON, err := protocol.ReadCollectionUpdateWhereCommand(r)
	if err != nil {
		recordWireError(r, err)
		h.writeResponse(conn, protocol.StatusBadCommand, "Invalid UPDATE_WHERE command format", nil)
		return
	}

	if err := ValidateUserCollectionName(collectionName); err != nil {
		h.writeResponse(conn, protocol.StatusBadRequest, err.Error(), nil)
		return
	}
	if !h.hasPermission(collectionName, globalconst.PermissionWrite) {
		h.writeResponse(conn, protocol.StatusUnauthorized, "UNAUTHORIZED", nil)
		return
	}
	if !h.checkWritableOrRespond(conn) {
		return
	}
	colStore, exists := h.CollectionManager.GetCollectionIfExists(collectionName)
	if !exists {
		h.writeResponse(conn, protocol.StatusNotFound, fmt.Sprintf("NOT FOUND: Collection '%s' does not exist", collectionName), nil)
		return
	}

	query := queryPool.Get().(*Query)
	defer func() { query.Reset(); queryPool.Put(query) }()
	if err := bson.Unmarshal(queryBSON, query); err != nil {
		h.writeResponse(conn, protocol.StatusBadRequest, "Invalid query BSON format", nil)
		return
	}

	if colSchema := colStore.GetSchema(); colSchema != nil {
		if err := store.ValidateNoDuplicateBSONKeysForSchema(collectionName, patchBSON, colSchema); err != nil {
			h.writeMappedStoreError(conn, protocol.StatusBadRequest, fmt.Sprintf("BAD REQUEST: %v", err), err)
			return
		}
	}

	uPlan, compileErr := store.CompileUpdateSpec(patchBSON)
	if compileErr != nil {
		h.writeMappedStoreError(conn, protocol.StatusBadRequest, fmt.Sprintf("BAD REQUEST: %v", compileErr), compileErr)
		return
	}

	if h.CurrentTransactionID != "" {
		keys, qErr := h.executeQueryForKeys(collectionName, query)
		if qErr != nil {
			h.writeMappedStoreError(conn, protocol.StatusError, fmt.Sprintf("Failed to execute query: %v", qErr), qErr)
			return
		}
		if len(keys) == 0 {
			h.writeResponse(conn, protocol.StatusOk, "OK: 0 items matched the condition.", nil)
			return
		}

		now := time.Now().UTC()
		queued := 0
		for _, key := range keys {
			existingValue, found, effErr := h.TransactionManager.GetEffectiveValue(h.CurrentTransactionID, collectionName, key)
			if effErr != nil || !found {
				continue
			}
			if _, _, applyErr := uPlan.Apply(existingValue, key, now, false); applyErr != nil {
				h.writeMappedStoreError(conn, protocol.StatusBadRequest, fmt.Sprintf("BAD REQUEST: %v", applyErr), applyErr)
				return
			}
			op := store.WriteOperation{Collection: collectionName, Key: key, Value: patchBSON, OpType: store.OpTypeMutate}
			if err := h.TransactionManager.RecordWrite(h.CurrentTransactionID, op); err != nil {
				h.writeMappedStoreError(conn, protocol.StatusError, "ERROR: Failed to record update in transaction: "+err.Error(), err)
				return
			}
			queued++
		}
		h.writeResponse(conn, protocol.StatusOk, fmt.Sprintf("OK: %d update ops queued in transaction.", queued), nil)
		return
	}

	var totalUpdated int
	var failedKeys []string
	matchedAny := false
	const chunkSize = 10000
	now := time.Now().UTC()

	streamErr := h.streamMatchingKeys(collectionName, query, chunkSize, func(chunkKeys []string) error {
		matchedAny = true
		patchFns := make(map[string]func(existing []byte) ([]byte, error), len(chunkKeys))
		for _, key := range chunkKeys {
			docID := key
			patchFns[key] = func(existing []byte) ([]byte, error) {
				out, _, pErr := uPlan.Apply(existing, docID, now, false)
				return out, pErr
			}
		}
		if len(patchFns) > 0 {
			updatedCount, diskFailedKeys, upErr := colStore.PatchMany(patchFns)
			totalUpdated += updatedCount
			failedKeys = append(failedKeys, diskFailedKeys...)
			if upErr != nil {
				return upErr
			}
		}
		return nil
	})
	if streamErr != nil {
		if errors.Is(streamErr, errQueryBadRequest) {
			h.writeResponse(conn, protocol.StatusBadRequest, streamErr.Error(), nil)
			return
		}
		h.writeMappedStoreError(conn, protocol.StatusError, fmt.Sprintf("Failed to execute update where: %v", streamErr), streamErr)
		return
	}
	if !matchedAny {
		h.writeResponse(conn, protocol.StatusOk, "OK: 0 items matched the condition.", nil)
		return
	}

	lsn := currentEngineLSN()
	msg := h.formatMutationMessage(fmt.Sprintf("OK: %d items updated. %d failed.", totalUpdated, len(failedKeys)), lsn)
	h.writeResponse(conn, protocol.StatusOk, msg, h.commitLSNDataOrNil(lsn))
}

// HandleCollectionDeleteWhere procesa CmdCollectionDeleteWhere por lotes acotados.
func (h *ConnectionHandler) HandleCollectionDeleteWhere(r io.Reader, conn net.Conn) {
	collectionName, queryBSON, err := protocol.ReadCollectionDeleteWhereCommand(r)
	if err != nil {
		recordWireError(r, err)
		h.writeResponse(conn, protocol.StatusBadCommand, "Invalid DELETE_WHERE command format", nil)
		return
	}

	if err := ValidateUserCollectionName(collectionName); err != nil {
		h.writeResponse(conn, protocol.StatusBadRequest, err.Error(), nil)
		return
	}
	if !h.hasPermission(collectionName, globalconst.PermissionWrite) {
		h.writeResponse(conn, protocol.StatusUnauthorized, "UNAUTHORIZED", nil)
		return
	}
	if !h.checkWritableOrRespond(conn) {
		return
	}
	colStore, exists := h.CollectionManager.GetCollectionIfExists(collectionName)
	if !exists {
		h.writeResponse(conn, protocol.StatusNotFound, fmt.Sprintf("NOT FOUND: Collection '%s' does not exist", collectionName), nil)
		return
	}

	query := queryPool.Get().(*Query)
	defer func() { query.Reset(); queryPool.Put(query) }()
	if err := bson.Unmarshal(queryBSON, query); err != nil {
		h.writeResponse(conn, protocol.StatusBadRequest, "Invalid query BSON format", nil)
		return
	}

	if h.CurrentTransactionID != "" {
		keys, err := h.executeQueryForKeys(collectionName, query)
		if err != nil {
			if errors.Is(err, errQueryBadRequest) {
				h.writeResponse(conn, protocol.StatusBadRequest, err.Error(), nil)
				return
			}
			h.writeResponse(conn, protocol.StatusError, fmt.Sprintf("Failed to execute query: %v", err), nil)
			return
		}
		if len(keys) == 0 {
			h.writeResponse(conn, protocol.StatusOk, "OK: 0 items matched the condition.", nil)
			return
		}
		for _, key := range keys {
			op := store.WriteOperation{Collection: collectionName, Key: key, OpType: store.OpTypeDelete}
			if err := h.TransactionManager.RecordWrite(h.CurrentTransactionID, op); err != nil {
				h.writeMappedStoreError(conn, protocol.StatusError, "ERROR: Failed to record delete in transaction: "+err.Error(), err)
				return
			}
		}
		h.writeResponse(conn, protocol.StatusOk, fmt.Sprintf("OK: %d delete ops queued in transaction.", len(keys)), nil)
		return
	}

	const chunkSize = 20000
	var totalDeleted int
	matchedAny := false

	streamErr := h.streamMatchingKeys(collectionName, query, chunkSize, func(chunkKeys []string) error {
		matchedAny = true
		delCount, delErr := colStore.DeleteMany(chunkKeys)
		totalDeleted += delCount
		return delErr
	})
	if streamErr != nil {
		if errors.Is(streamErr, errQueryBadRequest) {
			h.writeResponse(conn, protocol.StatusBadRequest, streamErr.Error(), nil)
			return
		}
		h.writeMappedStoreError(conn, protocol.StatusError, fmt.Sprintf("Failed to execute delete where: %v", streamErr), streamErr)
		return
	}
	if !matchedAny {
		h.writeResponse(conn, protocol.StatusOk, "OK: 0 items matched the condition.", nil)
		return
	}

	lsn := currentEngineLSN()
	h.writeResponse(conn, protocol.StatusOk, h.formatMutationMessage(fmt.Sprintf("OK: %d items deleted.", totalDeleted), lsn), h.commitLSNDataOrNil(lsn))
}

func deduplicateBSONValueFast(rv bson.RawValue) (any, error) {
	switch rv.Type {
	case bsontype.EmbeddedDocument:
		subEls, err := rv.Document().Elements()
		if err != nil {
			return nil, err
		}
		subDoc := make(bson.D, 0, len(subEls))
		seen := make(map[string]struct{}, len(subEls))
		for _, el := range subEls {
			k := el.Key()
			if _, dup := seen[k]; dup {
				continue
			}
			seen[k] = struct{}{}
			val, vErr := deduplicateBSONValueFast(el.Value())
			if vErr != nil {
				return nil, vErr
			}
			subDoc = append(subDoc, bson.E{Key: k, Value: val})
		}
		return subDoc, nil
	case bsontype.Array:
		arrVals, err := rv.Array().Values()
		if err != nil {
			return nil, err
		}
		out := make(bson.A, 0, len(arrVals))
		for _, elem := range arrVals {
			val, vErr := deduplicateBSONValueFast(elem)
			if vErr != nil {
				return nil, vErr
			}
			out = append(out, val)
		}
		return out, nil
	default:
		return rv, nil
	}
}

// enrichBSONForInsertFast fuerza siempre _id == id (string), deduplica claves BSON (conservando la primera
// ocurrencia consistente con bson.Raw.LookupErr) e inyecta timestamps verificando errores de BSON.
func enrichBSONForInsertFast(rawDoc bson.Raw, id string, now time.Time) ([]byte, error) {
	elements, err := rawDoc.Elements()
	if err != nil {
		return nil, err
	}
	newDoc := make(bson.D, 0, len(elements)+3)
	seen := make(map[string]struct{}, len(elements)+3)

	hasCreated, hasUpdated := false, false

	// Always pin _id to the exact string key to guarantee 1:1 identity with the physical Pebble document key.
	newDoc = append(newDoc, bson.E{Key: globalconst.ID, Value: id})
	seen[globalconst.ID] = struct{}{}

	for _, elem := range elements {
		key := elem.Key()
		if _, dup := seen[key]; dup {
			continue
		}
		seen[key] = struct{}{}
		if key == globalconst.CREATED_AT {
			hasCreated = true
		}
		if key == globalconst.UPDATED_AT {
			hasUpdated = true
		}
		cleanVal, vErr := deduplicateBSONValueFast(elem.Value())
		if vErr != nil {
			return nil, vErr
		}
		newDoc = append(newDoc, bson.E{Key: key, Value: cleanVal})
	}

	if !hasCreated {
		newDoc = append(newDoc, bson.E{Key: globalconst.CREATED_AT, Value: now})
	}
	if !hasUpdated {
		newDoc = append(newDoc, bson.E{Key: globalconst.UPDATED_AT, Value: now})
	}

	return bson.Marshal(newDoc)
}
