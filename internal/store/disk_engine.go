package store

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.etcd.io/bbolt"
	"go.mongodb.org/mongo-driver/bson"
)

const (
	CatalogBucketName     = "_catalog"
	Prepared2PCBucketName = "_2pc_prepared"
	TxWalBucketName       = "_tx_wal"
	TxWalMetaBucketName   = "_tx_wal_meta"
	txWalLastLSNKey       = "last_lsn"
	MaxBboltKeySize       = 32768
)

// IsInternalBucketName indica si un nombre de bucket pertenece a estructuras internas del motor.
func IsInternalBucketName(name string) bool {
	return name == CatalogBucketName ||
		name == Prepared2PCBucketName ||
		name == TxWalBucketName ||
		name == TxWalMetaBucketName ||
		strings.HasPrefix(name, "_idx_")
}

// GlobalDBs almacena las conexiones a cada una de las particiones (shards) físicas.
var GlobalDBs []*bbolt.DB

// GlobalBatchers almacena los workers de Group Commit, uno por cada partición.
var GlobalBatchers []*WriteBatcher

// GlobalWALDB almacena el registro coordinador persistente para transacciones 2PC multi-shard.
var GlobalWALDB *bbolt.DB

// ShardLocks serializa por partición commits de WriteBatcher, operaciones bulk y fases 2PC en orden determinista.
var ShardLocks []sync.Mutex

// walMu serializa las transiciones de estado y asignación de LSN monotónico en GlobalWALDB.
var walMu sync.Mutex

// walNextLSN almacena el último LSN asignado en el WAL coordinador 2PC (protegido por walMu).
var walNextLSN uint64

// writeFenced bloquea nuevas escrituras cuando falla de forma persistente Fase 2 del 2PC tras WalStateCommitted,
// impidiendo que escrituras posteriores diverjan del WAL antes de un reinicio/recuperación.
var writeFenced atomic.Bool

// IsWriteFenced indica si el motor está cercado en solo lectura tras un fallo persistente de Fase 2 del 2PC.
func IsWriteFenced() bool {
	return writeFenced.Load()
}

func setWriteFenced(fenced bool) {
	writeFenced.Store(fenced)
}

func encodeLSNKey(lsn uint64) []byte {
	var buf [8]byte
	binary.BigEndian.PutUint64(buf[:], lsn)
	return buf[:]
}

func decodeLSNKey(key []byte) (uint64, bool) {
	if len(key) != 8 {
		return 0, false
	}
	return binary.BigEndian.Uint64(key), true
}

// engineMu coordina operaciones globales exclusivas (DDL, Backup, Restore, Init/Close) frente a lecturas/escrituras.
var engineMu sync.RWMutex

// engineOpen indica si el motor de disco se encuentra inicializado y aceptando operaciones.
var engineOpen bool

// TotalShards guarda la cantidad total de particiones configuradas para uso global.
var TotalShards int

var (
	activeManagersMu sync.Mutex
	activeCM         *CollectionManager
	activeTM         *TransactionManager
)

func registerCollectionManager(cm *CollectionManager) {
	activeManagersMu.Lock()
	activeCM = cm
	activeManagersMu.Unlock()
}

func registerTransactionManager(tm *TransactionManager) {
	activeManagersMu.Lock()
	activeTM = tm
	activeManagersMu.Unlock()
}

// EngineMetadata almacena la configuración estática inmutable del motor.
type EngineMetadata struct {
	NumShards int       `json:"num_shards"`
	CreatedAt time.Time `json:"created_at"`
}

// IndexCatalogEntry describe un índice secundario registrado para una colección.
type IndexCatalogEntry struct {
	Field      string `bson:"field"`
	BucketName string `bson:"bucket"`
}

// CollectionCatalogEntry describe la metadata persistente de una colección en _catalog.
type CollectionCatalogEntry struct {
	Name      string              `bson:"name"`
	Indexes   []IndexCatalogEntry `bson:"indexes"`
	CreatedAt time.Time           `bson:"created_at"`
}

func loadCatalogEntryTx(tx *bbolt.Tx, colName string) (*CollectionCatalogEntry, error) {
	b := tx.Bucket([]byte(CatalogBucketName))
	if b == nil {
		return nil, nil
	}
	raw := b.Get([]byte(colName))
	if raw == nil {
		return nil, nil
	}
	var entry CollectionCatalogEntry
	if err := bson.Unmarshal(raw, &entry); err != nil {
		return nil, fmt.Errorf("failed to unmarshal catalog entry for '%s': %w", colName, err)
	}
	return &entry, nil
}

func saveCatalogEntryTx(tx *bbolt.Tx, entry CollectionCatalogEntry) error {
	b, err := tx.CreateBucketIfNotExists([]byte(CatalogBucketName))
	if err != nil {
		return fmt.Errorf("failed to ensure catalog bucket: %w", err)
	}
	raw, err := bson.Marshal(entry)
	if err != nil {
		return fmt.Errorf("failed to marshal catalog entry for '%s': %w", entry.Name, err)
	}
	if err := b.Put([]byte(entry.Name), raw); err != nil {
		return fmt.Errorf("failed to persist catalog entry for '%s': %w", entry.Name, err)
	}
	return nil
}

func deleteCatalogEntryTx(tx *bbolt.Tx, colName string) error {
	b := tx.Bucket([]byte(CatalogBucketName))
	if b == nil {
		return nil
	}
	if err := b.Delete([]byte(colName)); err != nil {
		return fmt.Errorf("failed to delete catalog entry for '%s': %w", colName, err)
	}
	return nil
}

// =========================================================
// ESTRUCTURAS DE 2PC WAL Y MUTACIONES FÍSICAS
// =========================================================

type WalState byte

const (
	WalStatePrepared  WalState = 1
	WalStateCommitted WalState = 2
	WalStateDone      WalState = 3
)

type ShardMutation struct {
	Bucket   []byte `bson:"b"`
	Key      []byte `bson:"k"`
	Value    []byte `bson:"v,omitempty"`
	IsDelete bool   `bson:"del,omitempty"`
}

type ShardPreparedPlan struct {
	ShardID   int             `bson:"shard_id"`
	Mutations []ShardMutation `bson:"mutations"`
}

type WalRecord struct {
	LSN       uint64              `bson:"lsn"`
	TxID      string              `bson:"tx_id"`
	State     WalState            `bson:"state"`
	CreatedAt time.Time           `bson:"created_at"`
	Plans     []ShardPreparedPlan `bson:"plans"`
}

// replayShardPreparedPlanTx limpia de forma idempotente cualquier entrada de índice del documento
// actualmente presente en disco antes de aplicar el plan comprometido del WAL (evita índices fantasma tras crash).
func replayShardPreparedPlanTx(tx *bbolt.Tx, txID string, plan ShardPreparedPlan) error {
	// Recolectar llaves documentales tocadas en este shard.
	type docTarget struct {
		col string
		key []byte
	}
	seenTargets := make(map[string]struct{})
	var targets []docTarget
	for _, m := range plan.Mutations {
		colName := string(m.Bucket)
		if colName == "" || IsInternalBucketName(colName) {
			continue
		}
		dedupKey := colName + "\x00" + string(m.Key)
		if _, seen := seenTargets[dedupKey]; seen {
			continue
		}
		seenTargets[dedupKey] = struct{}{}
		targets = append(targets, docTarget{col: colName, key: append([]byte(nil), m.Key...)})
	}

	// Cachear mapas de índices por colección leídos desde _catalog y buckets canónicos presentes en este shard.
	colIdxMaps := make(map[string]map[string]string)
	getIndexMap := func(colName string) (map[string]string, error) {
		if m, ok := colIdxMaps[colName]; ok {
			return m, nil
		}
		idxMap := make(map[string]string)
		catEntry, err := loadCatalogEntryTx(tx, colName)
		if err != nil {
			return nil, err
		}
		if catEntry != nil {
			for _, idx := range catEntry.Indexes {
				bName := idx.BucketName
				if bName == "" {
					bName = FormatIndexBucketName(colName, idx.Field)
				}
				idxMap[idx.Field] = bName
			}
		}
		// Incluir también cualquier bucket de índice canónico existente en el shard para esta colección.
		_ = tx.ForEach(func(bName []byte, _ *bbolt.Bucket) error {
			if c, f, ok := ParseIndexBucketName(string(bName)); ok && c == colName {
				if _, exists := idxMap[f]; !exists {
					idxMap[f] = string(bName)
				}
			}
			return nil
		})
		colIdxMaps[colName] = idxMap
		return idxMap, nil
	}

	for _, t := range targets {
		colB := tx.Bucket([]byte(t.col))
		if colB == nil {
			continue
		}
		currentBytes := colB.Get(t.key)
		if currentBytes == nil {
			continue
		}
		var currentRec ItemRecord
		if err := UnmarshalRecord(currentBytes, &currentRec); err != nil {
			return fmt.Errorf("2PC replay: failed to decode existing record '%s' in '%s': %w", string(t.key), t.col, err)
		}
		idxMap, err := getIndexMap(t.col)
		if err != nil {
			return err
		}
		if len(idxMap) == 0 {
			continue
		}
		staleDeletes, _, err := computeIndexMutations(string(t.key), currentRec.Value, true, nil, false, idxMap)
		if err != nil {
			return err
		}
		for _, del := range staleDeletes {
			if idxB := tx.Bucket(del.Bucket); idxB != nil {
				if err := idxB.Delete(del.Key); err != nil {
					return fmt.Errorf("2PC replay: failed to clear stale index entry in '%s': %w", del.Bucket, err)
				}
			}
		}
	}

	return applyShardPreparedPlanTx(tx, txID, plan)
}

func applyShardPreparedPlanTx(tx *bbolt.Tx, txID string, plan ShardPreparedPlan) error {
	for _, m := range plan.Mutations {
		if m.IsDelete {
			if b := tx.Bucket(m.Bucket); b != nil {
				if err := b.Delete(m.Key); err != nil {
					return fmt.Errorf("failed to delete key in bucket '%s': %w", m.Bucket, err)
				}
			}
		} else {
			b, err := tx.CreateBucketIfNotExists(m.Bucket)
			if err != nil {
				return fmt.Errorf("failed to ensure bucket '%s': %w", m.Bucket, err)
			}
			if err := b.Put(m.Key, m.Value); err != nil {
				return fmt.Errorf("failed to put key in bucket '%s': %w", m.Bucket, err)
			}
		}
	}
	if prepB := tx.Bucket([]byte(Prepared2PCBucketName)); prepB != nil {
		if err := prepB.Delete([]byte(txID)); err != nil {
			return fmt.Errorf("failed to clear prepared 2PC record '%s': %w", txID, err)
		}
	}
	return nil
}

// computeIndexMutations calcula de forma determinista las entradas de índice a eliminar e insertar
// comparando las llaves binarias codificadas del estado anterior y el nuevo.
func computeIndexMutations(
	docKey string,
	oldRaw []byte,
	hadOld bool,
	newRaw []byte,
	hasNew bool,
	indexBuckets map[string]string,
) (deletes []ShardMutation, puts []ShardMutation, err error) {
	if len(indexBuckets) == 0 {
		return nil, nil, nil
	}

	fields := make([]string, 0, len(indexBuckets))
	for field := range indexBuckets {
		fields = append(fields, field)
	}
	sort.Strings(fields)

	var oldData, newData map[string]any
	if hadOld {
		oldData = extractIndexedValuesWithID(docKey, oldRaw, fields)
	}
	if hasNew {
		newData = extractIndexedValuesWithID(docKey, newRaw, fields)
	}

	for _, field := range fields {
		bucketName := indexBuckets[field]
		var oldVal, newVal any
		var hasOldVal, hasNewVal bool
		var oldIdxKey, newIdxKey []byte
		if hadOld {
			if v, ok := oldData[field]; ok {
				oldVal = v
				hasOldVal = true
				oldIdxKey = encodeIndexKey(v, docKey)
			}
		}
		if hasNew {
			if v, ok := newData[field]; ok {
				newVal = v
				hasNewVal = true
				newIdxKey = encodeIndexKey(v, docKey)
			}
		}
		if len(newIdxKey) > MaxBboltKeySize {
			return nil, nil, fmt.Errorf("%w: index key on field '%s' exceeds %d bytes", ErrInvalidKey, field, MaxBboltKeySize)
		}
		if !bytes.Equal(oldIdxKey, newIdxKey) {
			bBytes := []byte(bucketName)
			if len(oldIdxKey) > 0 && len(oldIdxKey) <= MaxBboltKeySize {
				deletes = append(deletes, ShardMutation{
					Bucket:   bBytes,
					Key:      oldIdxKey,
					IsDelete: true,
				})
			}
			if len(newIdxKey) > 0 {
				puts = append(puts, ShardMutation{
					Bucket:   bBytes,
					Key:      newIdxKey,
					Value:    []byte{},
					IsDelete: false,
				})
			}

			// Mantener sincronizado el índice auxiliar case-folded (_idx_ci_) únicamente cuando el valor
			// canónico cambió y al menos uno de los extremos es string (0 costo en updates de otros campos).
			if ciBucketName, hasCI := CIIndexBucketFromCanonical(bucketName); hasCI {
				var oldCIKey, newCIKey []byte
				if hasOldVal {
					oldCIKey, _ = encodeCIIndexKey(oldVal, docKey)
				}
				if hasNewVal {
					newCIKey, _ = encodeCIIndexKey(newVal, docKey)
				}
				if len(newCIKey) > MaxBboltKeySize {
					return nil, nil, fmt.Errorf("%w: case-insensitive index key on field '%s' exceeds %d bytes", ErrInvalidKey, field, MaxBboltKeySize)
				}
				if !bytes.Equal(oldCIKey, newCIKey) {
					ciBytes := []byte(ciBucketName)
					if len(oldCIKey) > 0 && len(oldCIKey) <= MaxBboltKeySize {
						deletes = append(deletes, ShardMutation{
							Bucket:   ciBytes,
							Key:      oldCIKey,
							IsDelete: true,
						})
					}
					if len(newCIKey) > 0 {
						puts = append(puts, ShardMutation{
							Bucket:   ciBytes,
							Key:      newCIKey,
							Value:    []byte{},
							IsDelete: false,
						})
					}
				}
			}
		}
	}

	return deletes, puts, nil
}

func writeMetadataAtomic(metaPath string, meta EngineMetadata) error {
	newMetaBytes, err := json.MarshalIndent(meta, "", "  ")
	if err != nil {
		return fmt.Errorf("CRITICAL: Failed to marshal system_metadata.json: %w", err)
	}

	dirPath := filepath.Dir(metaPath)
	if err := os.MkdirAll(dirPath, 0750); err != nil {
		return fmt.Errorf("CRITICAL: Failed to ensure metadata directory: %w", err)
	}

	tmpFile, err := os.CreateTemp(dirPath, "system_metadata.*.tmp")
	if err != nil {
		return fmt.Errorf("CRITICAL: Failed to create temporary metadata file: %w", err)
	}
	tmpPath := tmpFile.Name()
	cleanupTmp := true
	defer func() {
		if cleanupTmp {
			_ = os.Remove(tmpPath)
		}
	}()

	if _, err := tmpFile.Write(newMetaBytes); err != nil {
		_ = tmpFile.Close()
		return fmt.Errorf("CRITICAL: Failed to write temporary metadata file: %w", err)
	}
	if err := tmpFile.Sync(); err != nil {
		_ = tmpFile.Close()
		return fmt.Errorf("CRITICAL: Failed to fsync temporary metadata file: %w", err)
	}
	if err := tmpFile.Close(); err != nil {
		return fmt.Errorf("CRITICAL: Failed to close temporary metadata file: %w", err)
	}
	if err := os.Rename(tmpPath, metaPath); err != nil {
		return fmt.Errorf("CRITICAL: Failed to atomically rename system_metadata.json: %w", err)
	}
	cleanupTmp = false
	return nil
}

// InitDiskEngine inicializa las múltiples bases de datos bbolt, el WAL coordinador 2PC y los Batchers,
// ejecutando recuperación automática ante fallos previos.
func InitDiskEngine(basePath string, requestedShards int) error {
	engineMu.Lock()
	defer engineMu.Unlock()

	if engineOpen {
		if err := closeDiskEngineUnlocked(); err != nil {
			return fmt.Errorf("failed to close previous disk engine instance: %w", err)
		}
	}

	slog.Info("Initializing Disk Engine (Sharded bbolt + 2PC WAL)...", "basePath", basePath)

	if requestedShards <= 0 {
		requestedShards = 1
	}

	dirPath := filepath.Dir(basePath)
	if err := os.MkdirAll(dirPath, 0750); err != nil {
		return fmt.Errorf("CRITICAL: Failed to create data directory '%s': %w", dirPath, err)
	}
	metaPath := filepath.Join(dirPath, "system_metadata.json")

	metaBytes, err := os.ReadFile(metaPath)
	if err == nil {
		var meta EngineMetadata
		if err := json.Unmarshal(metaBytes, &meta); err != nil {
			return fmt.Errorf("CRITICAL: Failed to parse system_metadata.json: %w", err)
		}
		if meta.NumShards != requestedShards {
			return fmt.Errorf(
				"CRITICAL FATAL ERROR: Configured NumShards (%d) does not match the immutable static value (%d) recorded in system_metadata.json. "+
					"Changing the number of shards on an existing database will cause irreparable data corruption. Boot aborted",
				requestedShards, meta.NumShards,
			)
		}
		slog.Info("Verified immutable sharding configuration", "shards", meta.NumShards)
		TotalShards = meta.NumShards
	} else if os.IsNotExist(err) {
		slog.Info("First boot detected. Creating immutable sharding configuration...", "shards", requestedShards)
		meta := EngineMetadata{
			NumShards: requestedShards,
			CreatedAt: time.Now().UTC(),
		}
		if err := writeMetadataAtomic(metaPath, meta); err != nil {
			return err
		}
		TotalShards = requestedShards
	} else {
		return fmt.Errorf("CRITICAL: Error accessing system_metadata.json: %w", err)
	}

	openedDBs := make([]*bbolt.DB, 0, TotalShards)
	var openedWAL *bbolt.DB
	cleanupPartial := func() {
		if openedWAL != nil {
			_ = openedWAL.Close()
		}
		for _, db := range openedDBs {
			if db != nil {
				_ = db.Close()
			}
		}
		GlobalDBs = nil
		GlobalBatchers = nil
		GlobalWALDB = nil
		ShardLocks = nil
		TotalShards = 0
		engineOpen = false
		writeFenced.Store(false)
		walMu.Lock()
		walNextLSN = 0
		walMu.Unlock()
	}

	baseName := strings.TrimSuffix(basePath, ".db")
	for i := 0; i < TotalShards; i++ {
		dbPath := fmt.Sprintf("%s_%d.db", baseName, i)
		db, openErr := bbolt.Open(dbPath, 0600, &bbolt.Options{
			Timeout:        5 * time.Second,
			NoFreelistSync: true,
			FreelistType:   bbolt.FreelistMapType,
		})
		if openErr != nil {
			cleanupPartial()
			return fmt.Errorf("failed to open bbolt database shard %d: %w", i, openErr)
		}
		openedDBs = append(openedDBs, db)
	}

	walPath := fmt.Sprintf("%s_tx_wal.db", baseName)
	walDB, walErr := bbolt.Open(walPath, 0600, &bbolt.Options{
		Timeout:        5 * time.Second,
		NoFreelistSync: true,
		FreelistType:   bbolt.FreelistMapType,
	})
	if walErr != nil {
		cleanupPartial()
		return fmt.Errorf("failed to open 2PC coordinator WAL '%s': %w", walPath, walErr)
	}
	openedWAL = walDB

	if err := walDB.Update(func(tx *bbolt.Tx) error {
		if _, bErr := tx.CreateBucketIfNotExists([]byte(TxWalBucketName)); bErr != nil {
			return bErr
		}
		_, bErr := tx.CreateBucketIfNotExists([]byte(TxWalMetaBucketName))
		return bErr
	}); err != nil {
		cleanupPartial()
		return fmt.Errorf("failed to initialize 2PC WAL buckets: %w", err)
	}

	GlobalDBs = openedDBs
	GlobalWALDB = openedWAL
	ShardLocks = make([]sync.Mutex, TotalShards)
	writeFenced.Store(false)

	if err := recover2PCUnlocked(); err != nil {
		cleanupPartial()
		return fmt.Errorf("failed during 2PC crash recovery: %w", err)
	}

	GlobalBatchers = make([]*WriteBatcher, TotalShards)
	for i := 0; i < TotalShards; i++ {
		batcher := NewWriteBatcher(i, GlobalDBs[i])
		GlobalBatchers[i] = batcher
		batcher.Start()
	}

	engineOpen = true
	return nil
}

// recover2PCUnlocked aplica de forma idempotente y en orden estricto de LSN cualquier transacción
// en estado COMMITTED sin finalizar, limpiando índices previos antes de aplicar mutaciones,
// y descarta cualquier transacción huérfana en estado PREPARED tras un fallo eléctrico o caída.
func recover2PCUnlocked() error {
	type walRecoveryItem struct {
		rawKey []byte
		rec    WalRecord
	}

	var items []walRecoveryItem
	var maxLSN uint64

	if err := GlobalWALDB.View(func(tx *bbolt.Tx) error {
		if metaB := tx.Bucket([]byte(TxWalMetaBucketName)); metaB != nil {
			if rawLSN := metaB.Get([]byte(txWalLastLSNKey)); len(rawLSN) == 8 {
				maxLSN = binary.BigEndian.Uint64(rawLSN)
			}
		}
		b := tx.Bucket([]byte(TxWalBucketName))
		if b == nil {
			return nil
		}
		c := b.Cursor()
		for k, v := c.First(); k != nil; k, v = c.Next() {
			var rec WalRecord
			if err := bson.Unmarshal(v, &rec); err != nil {
				return fmt.Errorf("corrupted 2PC WAL entry '%x': %w", k, err)
			}
			if rec.LSN == 0 {
				if keyLSN, ok := decodeLSNKey(k); ok {
					rec.LSN = keyLSN
				}
			}
			if rec.LSN > maxLSN {
				maxLSN = rec.LSN
			}
			if rec.TxID == "" {
				rec.TxID = string(k)
			}
			items = append(items, walRecoveryItem{
				rawKey: append([]byte(nil), k...),
				rec:    rec,
			})
		}
		return nil
	}); err != nil {
		return err
	}

	// Ordenamiento estricto por LSN monotónico (respaldado por CreatedAt y TxID para compatibilidad con entradas legacy).
	sort.Slice(items, func(i, j int) bool {
		if items[i].rec.LSN != items[j].rec.LSN {
			return items[i].rec.LSN < items[j].rec.LSN
		}
		if !items[i].rec.CreatedAt.Equal(items[j].rec.CreatedAt) {
			return items[i].rec.CreatedAt.Before(items[j].rec.CreatedAt)
		}
		return items[i].rec.TxID < items[j].rec.TxID
	})

	for _, item := range items {
		rec := item.rec
		switch rec.State {
		case WalStateCommitted:
			slog.Warn("2PC Recovery: replaying committed transaction in LSN order", "lsn", rec.LSN, "txID", rec.TxID)
			for _, plan := range rec.Plans {
				if plan.ShardID < 0 || plan.ShardID >= TotalShards {
					return fmt.Errorf("invalid shard %d in committed WAL tx '%s'", plan.ShardID, rec.TxID)
				}
				p := plan
				if err := GlobalDBs[p.ShardID].Update(func(tx *bbolt.Tx) error {
					return replayShardPreparedPlanTx(tx, rec.TxID, p)
				}); err != nil {
					return fmt.Errorf("failed to replay committed tx '%s' (lsn=%d) on shard %d: %w", rec.TxID, rec.LSN, p.ShardID, err)
				}
			}
		case WalStatePrepared, WalStateDone:
			slog.Warn("2PC Recovery: discarding incomplete/finished transaction", "lsn", rec.LSN, "txID", rec.TxID, "state", rec.State)
			for i := 0; i < TotalShards; i++ {
				if err := GlobalDBs[i].Update(func(tx *bbolt.Tx) error {
					if prepB := tx.Bucket([]byte(Prepared2PCBucketName)); prepB != nil {
						return prepB.Delete([]byte(rec.TxID))
					}
					return nil
				}); err != nil {
					return fmt.Errorf("failed to purge prepared state for tx '%s' on shard %d: %w", rec.TxID, i, err)
				}
			}
		}

		// Marcar DONE -> purgar entrada completada del WAL y preservar last_lsn monotónico.
		rawKeyCopy := item.rawKey
		if err := GlobalWALDB.Update(func(tx *bbolt.Tx) error {
			if metaB, err := tx.CreateBucketIfNotExists([]byte(TxWalMetaBucketName)); err == nil {
				if err := metaB.Put([]byte(txWalLastLSNKey), encodeLSNKey(maxLSN)); err != nil {
					return err
				}
			} else {
				return err
			}
			b := tx.Bucket([]byte(TxWalBucketName))
			if b == nil {
				return nil
			}
			return b.Delete(rawKeyCopy)
		}); err != nil {
			return fmt.Errorf("failed to finalize WAL entry '%s': %w", rec.TxID, err)
		}
	}

	walMu.Lock()
	walNextLSN = maxLSN
	walMu.Unlock()

	// Limpiar cualquier registro _2pc_prepared huérfano que no haya llegado siquiera al WAL coordinador.
	for i := 0; i < TotalShards; i++ {
		if err := GlobalDBs[i].Update(func(tx *bbolt.Tx) error {
			prepB := tx.Bucket([]byte(Prepared2PCBucketName))
			if prepB == nil {
				return nil
			}
			var orphanKeys [][]byte
			c := prepB.Cursor()
			for k, _ := c.First(); k != nil; k, _ = c.Next() {
				orphanKeys = append(orphanKeys, append([]byte(nil), k...))
			}
			for _, ok := range orphanKeys {
				if err := prepB.Delete(ok); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			return fmt.Errorf("failed to sweep orphan prepared records on shard %d: %w", i, err)
		}
	}

	return nil
}

// CloseDiskEngine drena todos los workers de escritura esperando su confirmación y cierra los archivos físicos.
func CloseDiskEngine() error {
	engineMu.Lock()
	defer engineMu.Unlock()
	return closeDiskEngineUnlocked()
}

func closeDiskEngineUnlocked() error {
	if !engineOpen && len(GlobalDBs) == 0 && GlobalWALDB == nil {
		return nil
	}

	slog.Info("Closing Sharded Disk Engine...")
	engineOpen = false
	var firstErr error

	// 1. Drenar y esperar el cierre completo de cada WriteBatcher ANTES de cerrar bbolt.
	for i := range GlobalBatchers {
		if GlobalBatchers[i] != nil {
			GlobalBatchers[i].Close()
		}
	}

	// 2. Cerrar WAL coordinador 2PC.
	if GlobalWALDB != nil {
		if err := GlobalWALDB.Close(); err != nil {
			firstErr = err
		}
		GlobalWALDB = nil
	}

	// 3. Cerrar todas las particiones físicas.
	for i := range GlobalDBs {
		if GlobalDBs[i] != nil {
			if err := GlobalDBs[i].Close(); err != nil && firstErr == nil {
				firstErr = err
			}
			GlobalDBs[i] = nil
		}
	}

	GlobalDBs = nil
	GlobalBatchers = nil
	ShardLocks = nil
	TotalShards = 0
	writeFenced.Store(false)
	walMu.Lock()
	walNextLSN = 0
	walMu.Unlock()

	return firstErr
}

// =========================================================
// WRITE BATCHER (GROUP COMMIT ATÓMICO SECUENCIAL)
// =========================================================

type DocOpKind byte

const (
	DocOpUpsert DocOpKind = iota + 1
	DocOpInsert
	DocOpUpdate
	DocOpPatch
	DocOpDelete
)

type BatchOp struct {
	Collection   []byte
	Key          []byte
	Value        []byte
	PatchFn      func(existing []byte) ([]byte, error)
	Kind         DocOpKind
	IndexBuckets map[string]string
	Now          time.Time

	ResultValue []byte
	Done        chan error
}

type WriteBatcher struct {
	shardID int
	db      *bbolt.DB
	ops     chan *BatchOp
	sendMu  sync.RWMutex
	closed  bool
	wg      sync.WaitGroup
}

// NewWriteBatcher crea un agrupador de escrituras asignado a una partición física específica.
func NewWriteBatcher(shardID int, db *bbolt.DB) *WriteBatcher {
	return &WriteBatcher{
		shardID: shardID,
		db:      db,
		ops:     make(chan *BatchOp, 50000),
	}
}

// Start inicia la gorutina de Group Commit adaptativo:
// - En reposo (tráfico secuencial o tras >2ms sin actividad), la escritura entra de inmediato (0ms de espera).
// - Bajo contención concurrente activa (lote previo >= 2 dentro de los últimos 2ms), aplica un micro-linger
//   acotado (400µs, terminando anticipadamente al alcanzar el tamaño del lote previo) para evitar burbujas [1, K-1]
//   y maximizar la coalescencia de fsyncs entre workers concurrentes.
func (wb *WriteBatcher) Start() {
	wb.wg.Add(1)
	go func() {
		defer wb.wg.Done()

		const (
			initialCap       = 128
			maxRetainCap     = 4096
			maxBatch         = 50000
			activeWindow     = 2 * time.Millisecond
			concurrentLinger = 400 * time.Microsecond
		)
		batch := make([]*BatchOp, 0, initialCap)
		var timer *time.Timer
		lastBatchSize := 0
		var lastFlushEnd time.Time

		stopTimer := func() {
			if timer != nil {
				if !timer.Stop() {
					select {
					case <-timer.C:
					default:
					}
				}
			}
		}

		flush := func() {
			n := len(batch)
			if n == 0 {
				return
			}
			wb.commitBatch(batch)
			lastBatchSize = n
			lastFlushEnd = time.Now()
			clear(batch)
			if cap(batch) > maxRetainCap {
				batch = make([]*BatchOp, 0, initialCap)
			} else {
				batch = batch[:0]
			}
		}

		drainReady := func() bool {
			for len(batch) < maxBatch {
				select {
				case next, nextOk := <-wb.ops:
					if !nextOk {
						return false
					}
					batch = append(batch, next)
				default:
					return true
				}
			}
			return true
		}

		for {
			op, ok := <-wb.ops
			if !ok {
				stopTimer()
				return
			}
			batch = append(batch, op)

			if !drainReady() {
				stopTimer()
				flush()
				return
			}

			// Solo aplicar micro-linger si el shard está bajo concurrencia activa reciente y aún faltan
			// escritores de la ola anterior por regresar del round-trip de red.
			if lastBatchSize >= 2 && len(batch) < lastBatchSize && time.Since(lastFlushEnd) <= activeWindow {
				if timer == nil {
					timer = time.NewTimer(concurrentLinger)
				} else {
					timer.Reset(concurrentLinger)
				}
			lingerLoop:
				for len(batch) < lastBatchSize && len(batch) < maxBatch {
					select {
					case next, nextOk := <-wb.ops:
						if !nextOk {
							stopTimer()
							flush()
							return
						}
						batch = append(batch, next)
					case <-timer.C:
						break lingerLoop
					}
				}
				stopTimer()
				if !drainReady() {
					flush()
					return
				}
			}

			flush()
		}
	}()
}

// Close rechaza nuevos envíos, drena todas las operaciones pendientes y espera a que el fsync finalice.
func (wb *WriteBatcher) Close() {
	wb.sendMu.Lock()
	if !wb.closed {
		wb.closed = true
		close(wb.ops)
	}
	wb.sendMu.Unlock()
	wb.wg.Wait()
}

// SubmitOp encola de forma segura una mutación documental atómica y espera confirmación de fsync.
func (wb *WriteBatcher) SubmitOp(op *BatchOp) error {
	if writeFenced.Load() {
		return ErrWriteFenced
	}
	if op.Done == nil {
		op.Done = make(chan error, 1)
	}

	wb.sendMu.RLock()
	if wb.closed {
		wb.sendMu.RUnlock()
		return ErrEngineClosed
	}
	wb.ops <- op
	wb.sendMu.RUnlock()

	return <-op.Done
}

var errBatchNoOp = errors.New("batch had no physical mutations")

// commitBatch valida y aplica secuencialmente cada operación sobre el estado vivo de la transacción bbolt,
// garantizando consistencia intra-batch, mantenimiento exacto de índices y propagación total de errores.
func (wb *WriteBatcher) commitBatch(batch []*BatchOp) {
	ShardLocks[wb.shardID].Lock()
	defer ShardLocks[wb.shardID].Unlock()

	var validationErrors map[*BatchOp]error
	setValErr := func(op *BatchOp, err error) {
		if validationErrors == nil {
			validationErrors = make(map[*BatchOp]error, 4)
		}
		validationErrors[op] = err
	}

	mutated := false

	txErr := wb.db.Update(func(tx *bbolt.Tx) error {
		for _, op := range batch {
			if len(op.Collection) == 0 {
				setValErr(op, ErrInvalidCollection)
				continue
			}
			if len(op.Key) == 0 || len(op.Key) > MaxBboltKeySize {
				setValErr(op, ErrInvalidKey)
				continue
			}

			b := tx.Bucket(op.Collection)
			var existingBytes []byte
			if b != nil {
				existingBytes = b.Get(op.Key)
			}
			exists := existingBytes != nil

			switch op.Kind {
			case DocOpInsert:
				if exists {
					setValErr(op, fmt.Errorf("%w: key '%s' in collection '%s'", ErrKeyExists, op.Key, op.Collection))
					continue
				}
			case DocOpUpdate, DocOpPatch, DocOpDelete:
				if !exists {
					setValErr(op, fmt.Errorf("%w: key '%s' in collection '%s'", ErrKeyNotFound, op.Key, op.Collection))
					continue
				}
			case DocOpUpsert:
				// Permitido exista o no.
			default:
				setValErr(op, fmt.Errorf("unknown document operation kind: %d", op.Kind))
				continue
			}

			var oldRec ItemRecord
			if exists {
				if err := UnmarshalRecord(existingBytes, &oldRec); err != nil {
					setValErr(op, fmt.Errorf("failed to decode existing record '%s': %w", op.Key, err))
					continue
				}
			}

			docKey := string(op.Key)

			if op.Kind == DocOpDelete {
				idxDeletes, _, idxErr := computeIndexMutations(docKey, oldRec.Value, true, nil, false, op.IndexBuckets)
				if idxErr != nil {
					setValErr(op, idxErr)
					continue
				}
				if err := b.Delete(op.Key); err != nil {
					return fmt.Errorf("failed to delete key '%s': %w", docKey, err)
				}
				for _, m := range idxDeletes {
					if idxB := tx.Bucket(m.Bucket); idxB != nil {
						if err := idxB.Delete(m.Key); err != nil {
							return fmt.Errorf("failed to delete index entry in '%s': %w", m.Bucket, err)
						}
					}
				}
				mutated = true
				continue
			}

			targetValue := op.Value
			if op.Kind == DocOpPatch {
				if op.PatchFn == nil {
					setValErr(op, errors.New("missing patch function"))
					continue
				}
				patchedVal, pErr := op.PatchFn(oldRec.Value)
				if pErr != nil {
					setValErr(op, pErr)
					continue
				}
				targetValue = patchedVal
			}

			now := op.Now
			if now.IsZero() {
				now = time.Now().UTC()
			}
			createdAt := now
			newVersion := uint64(1)
			if exists {
				if !oldRec.CreatedAt.IsZero() {
					createdAt = oldRec.CreatedAt
				}
				newVersion = oldRec.Version + 1
			}

			recBytes, mErr := MarshalRecord(ItemRecord{
				Value:     targetValue,
				CreatedAt: createdAt,
				Version:   newVersion,
			})
			if mErr != nil {
				setValErr(op, mErr)
				continue
			}

			idxDeletes, idxPuts, idxErr := computeIndexMutations(docKey, oldRec.Value, exists, targetValue, true, op.IndexBuckets)
			if idxErr != nil {
				setValErr(op, idxErr)
				continue
			}

			// Mutación física inmediata en tx para que las siguientes operaciones del mismo batch vean el nuevo estado.
			if b == nil {
				var cErr error
				b, cErr = tx.CreateBucketIfNotExists(op.Collection)
				if cErr != nil {
					return fmt.Errorf("failed to create collection bucket '%s': %w", op.Collection, cErr)
				}
			}
			if err := b.Put(op.Key, recBytes); err != nil {
				return fmt.Errorf("failed to write key '%s': %w", docKey, err)
			}
			for _, m := range idxDeletes {
				if idxB := tx.Bucket(m.Bucket); idxB != nil {
					if err := idxB.Delete(m.Key); err != nil {
						return fmt.Errorf("failed to delete old index key in '%s': %w", m.Bucket, err)
					}
				}
			}
			for _, m := range idxPuts {
				idxB, cErr := tx.CreateBucketIfNotExists(m.Bucket)
				if cErr != nil {
					return fmt.Errorf("failed to ensure index bucket '%s': %w", m.Bucket, cErr)
				}
				if err := idxB.Put(m.Key, m.Value); err != nil {
					return fmt.Errorf("failed to insert index key in '%s': %w", m.Bucket, err)
				}
			}

			mutated = true
			if op.Kind == DocOpPatch {
				op.ResultValue = targetValue
			}
		}
		if !mutated {
			return errBatchNoOp
		}
		return nil
	})
	if errors.Is(txErr, errBatchNoOp) {
		txErr = nil
	}

	for _, op := range batch {
		if validationErrors != nil {
			if valErr, hasErr := validationErrors[op]; hasErr {
				op.ResultValue = nil
				op.Done <- valErr
				continue
			}
		}
		if txErr != nil {
			op.ResultValue = nil
		}
		op.Done <- txErr
	}
}
