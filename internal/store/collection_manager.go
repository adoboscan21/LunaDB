package store

import (
	"bytes"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"sync"
	"time"

	"go.etcd.io/bbolt"
	"go.mongodb.org/mongo-driver/bson"

	"lunadb/internal/globalconst"
)

// CollectionManager administra las colecciones activas y su catálogo persistente en todos los shards.
type CollectionManager struct {
	collections map[string]DataStore
	mu          sync.RWMutex
}

// NewCollectionManager crea una nueva instancia del administrador de colecciones.
func NewCollectionManager() *CollectionManager {
	cm := &CollectionManager{
		collections: make(map[string]DataStore),
	}
	registerCollectionManager(cm)
	return cm
}

// GetCollection obtiene una colección existente por nombre, o la inicializa de forma atómica con su catálogo.
func (cm *CollectionManager) GetCollection(name string) DataStore {
	cm.mu.RLock()
	col, found := cm.collections[name]
	cm.mu.RUnlock()
	if found {
		return col
	}

	engineMu.Lock()
	defer engineMu.Unlock()

	cm.mu.Lock()
	defer cm.mu.Unlock()

	if col, found = cm.collections[name]; found {
		return col
	}

	newCol, err := newDiskStoreUnlocked(name)
	if err != nil {
		slog.Error("Failed to initialize disk store for collection", "name", name, "error", err)
		return newCol
	}

	cm.collections[name] = newCol
	slog.Info("Collection opened/created in sharded disk engine", "name", name)
	return newCol
}

// DeleteCollection elimina una colección y únicamente sus índices propios de todos los shards bajo barrera global.
func (cm *CollectionManager) DeleteCollection(name string) error {
	if name == "" {
		return ErrInvalidCollection
	}

	engineMu.Lock()
	defer engineMu.Unlock()

	if !engineOpen {
		return ErrEngineClosed
	}
	if writeFenced.Load() {
		return ErrWriteFenced
	}

	cm.mu.Lock()
	defer cm.mu.Unlock()

	// Recolectar nombres exactos de buckets de índice registrados en RAM (si estaba cargada).
	knownIndexBuckets := make(map[string]struct{})
	if existing, ok := cm.collections[name]; ok {
		if ds, isDS := existing.(*DiskStore); isDS {
			for _, bName := range ds.indexes.Snapshot() {
				knownIndexBuckets[bName] = struct{}{}
			}
		}
	}

	canonicalPrefix := fmt.Appendf(nil, "_idx_%d:%s_", len(name), name)
	ciPrefix := fmt.Appendf(nil, "_idx_ci_%d:%s_", len(name), name)

	for i := 0; i < TotalShards; i++ {
		err := GlobalDBs[i].Update(func(tx *bbolt.Tx) error {
			// 1. Leer el catálogo del shard para incluir cualquier bucket de índice registrado (incluidos legacy migrados).
			catEntry, catErr := loadCatalogEntryTx(tx, name)
			if catErr != nil {
				return catErr
			}
			shardIdxBuckets := make(map[string]struct{}, len(knownIndexBuckets))
			for bName := range knownIndexBuckets {
				shardIdxBuckets[bName] = struct{}{}
				if ciB, okCI := CIIndexBucketFromCanonical(bName); okCI {
					shardIdxBuckets[ciB] = struct{}{}
				}
			}
			if catEntry != nil {
				for _, idx := range catEntry.Indexes {
					if idx.BucketName != "" {
						shardIdxBuckets[idx.BucketName] = struct{}{}
						if ciB, okCI := CIIndexBucketFromCanonical(idx.BucketName); okCI {
							shardIdxBuckets[ciB] = struct{}{}
						}
					}
				}
			}

			// 2. Escanear también buckets con los prefijos canónicos biyectivos _idx_<len>:<name>_ y _idx_ci_<len>:<name>_
			// copiando los bytes del nombre ANTES de ejecutar DeleteBucket (evita corrupción de slices mmap).
			var bucketsToDelete [][]byte
			_ = tx.ForEach(func(bName []byte, _ *bbolt.Bucket) error {
				bStr := string(bName)
				if _, listed := shardIdxBuckets[bStr]; listed || bytes.HasPrefix(bName, canonicalPrefix) || bytes.HasPrefix(bName, ciPrefix) {
					nameCopy := append([]byte(nil), bName...)
					bucketsToDelete = append(bucketsToDelete, nameCopy)
				}
				return nil
			})

			if err := tx.DeleteBucket([]byte(name)); err != nil && !errors.Is(err, bbolt.ErrBucketNotFound) {
				return fmt.Errorf("failed to delete collection bucket '%s': %w", name, err)
			}

			for _, bName := range bucketsToDelete {
				if err := tx.DeleteBucket(bName); err != nil && !errors.Is(err, bbolt.ErrBucketNotFound) {
					return fmt.Errorf("failed to delete index bucket '%s': %w", string(bName), err)
				}
			}

			return deleteCatalogEntryTx(tx, name)
		})
		if err != nil {
			return fmt.Errorf("failed to delete collection '%s' on shard %d: %w", name, i, err)
		}
	}

	delete(cm.collections, name)
	slog.Info("Collection and its indexes deleted from all physical shards", "name", name)
	return nil
}

// ListCollections devuelve de forma ordenada los nombres de todas las colecciones registradas o existentes,
// excluyendo buckets internos (_catalog, _2pc_prepared, _tx_wal, _idx_*).
func (cm *CollectionManager) ListCollections() []string {
	engineMu.RLock()
	defer engineMu.RUnlock()

	if !engineOpen {
		return nil
	}

	uniqueNames := make(map[string]struct{})
	for i := 0; i < TotalShards; i++ {
		_ = GlobalDBs[i].View(func(tx *bbolt.Tx) error {
			if catB := tx.Bucket([]byte(CatalogBucketName)); catB != nil {
				c := catB.Cursor()
				for k, _ := c.First(); k != nil; k, _ = c.Next() {
					colName := string(k)
					if colName != "" && !IsInternalBucketName(colName) {
						uniqueNames[colName] = struct{}{}
					}
				}
			}
			return tx.ForEach(func(name []byte, _ *bbolt.Bucket) error {
				nameStr := string(name)
				if nameStr != "" && !IsInternalBucketName(nameStr) {
					uniqueNames[nameStr] = struct{}{}
				}
				return nil
			})
		})
	}

	names := make([]string, 0, len(uniqueNames))
	for name := range uniqueNames {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

// CollectionExists verifica si una colección existe en el catálogo o en alguna partición física.
func (cm *CollectionManager) CollectionExists(name string) bool {
	if name == "" || IsInternalBucketName(name) {
		return false
	}

	engineMu.RLock()
	defer engineMu.RUnlock()

	if !engineOpen {
		return false
	}

	exists := false
	colBytes := []byte(name)
	for i := 0; i < TotalShards; i++ {
		_ = GlobalDBs[i].View(func(tx *bbolt.Tx) error {
			if tx.Bucket(colBytes) != nil {
				exists = true
				return nil
			}
			if catB := tx.Bucket([]byte(CatalogBucketName)); catB != nil {
				if catB.Get(colBytes) != nil {
					exists = true
				}
			}
			return nil
		})
		if exists {
			break
		}
	}
	return exists
}

// InitializeFromDisk reconstruye los objetos DiskStore y sus índices leyendo _catalog
// (y migrando de forma segura buckets legacy sin usar SplitN ambiguo sobre '_').
func (cm *CollectionManager) InitializeFromDisk() error {
	registerCollectionManager(cm)

	engineMu.Lock()
	defer engineMu.Unlock()

	if !engineOpen {
		return ErrEngineClosed
	}
	if writeFenced.Load() {
		return ErrWriteFenced
	}

	cm.mu.Lock()
	defer cm.mu.Unlock()

	return cm.reloadFromDiskLocked()
}

// reloadFromDiskLocked requiere que tanto engineMu.Lock() como cm.mu.Lock() estén adquiridos.
// Detecta y migra automáticamente buckets de índice legacy (_idx_<col>_<field>) al formato canónico
// (_idx_<len>:<col>_<field>) haciendo backfill con codificación actual (18 bytes) desde los documentos reales,
// garantiza el bucket físico del índice _id y elimina los buckets legacy tras confirmar el backfill.
func (cm *CollectionManager) reloadFromDiskLocked() error {
	slog.Info("Scanning disk catalog to initialize collections and index metadata...")

	cm.collections = make(map[string]DataStore)

	catalogEntries := make(map[string]*CollectionCatalogEntry)
	realCollectionBuckets := make(map[string]struct{})
	existingBucketsPerShard := make([]map[string]struct{}, TotalShards)
	var rawIndexBuckets []string
	seenIdxBuckets := make(map[string]struct{})

	// 1. Escanear _catalog y todos los buckets físicos en cada shard.
	for i := 0; i < TotalShards; i++ {
		existingBucketsPerShard[i] = make(map[string]struct{})
		err := GlobalDBs[i].View(func(tx *bbolt.Tx) error {
			if catB := tx.Bucket([]byte(CatalogBucketName)); catB != nil {
				c := catB.Cursor()
				for k, v := c.First(); k != nil; k, v = c.Next() {
					var entry CollectionCatalogEntry
					if err := bson.Unmarshal(v, &entry); err != nil {
						return fmt.Errorf("failed to unmarshal catalog entry '%s' on shard %d: %w", string(k), i, err)
					}
					if entry.Name == "" {
						entry.Name = string(k)
					}
					if IsInternalBucketName(entry.Name) {
						continue
					}
					existing, ok := catalogEntries[entry.Name]
					if !ok {
						entryCopy := entry
						catalogEntries[entry.Name] = &entryCopy
					} else {
						// Unir índices si algún shard tenía entradas adicionales.
						knownFields := make(map[string]struct{}, len(existing.Indexes))
						for _, idx := range existing.Indexes {
							knownFields[idx.Field] = struct{}{}
						}
						for _, idx := range entry.Indexes {
							if _, has := knownFields[idx.Field]; !has {
								existing.Indexes = append(existing.Indexes, idx)
								knownFields[idx.Field] = struct{}{}
							}
						}
					}
				}
			}

			return tx.ForEach(func(name []byte, _ *bbolt.Bucket) error {
				nameStr := string(name)
				if nameStr == "" {
					return nil
				}
				existingBucketsPerShard[i][nameStr] = struct{}{}
				if strings.HasPrefix(nameStr, "_idx_") {
					if _, seen := seenIdxBuckets[nameStr]; !seen {
						seenIdxBuckets[nameStr] = struct{}{}
						rawIndexBuckets = append(rawIndexBuckets, nameStr)
					}
					return nil
				}
				if !IsInternalBucketName(nameStr) {
					realCollectionBuckets[nameStr] = struct{}{}
				}
				return nil
			})
		})
		if err != nil {
			return err
		}
	}

	// Asegurar que toda colección física tenga su entrada en memoria del catálogo.
	now := time.Now().UTC()
	for colName := range realCollectionBuckets {
		if _, ok := catalogEntries[colName]; !ok {
			catalogEntries[colName] = &CollectionCatalogEntry{
				Name:      colName,
				CreatedAt: now,
			}
		}
	}

	// Ordenar nombres de colecciones existentes de mayor a menor longitud para resolver buckets legacy _idx_<col>_<field>
	// mediante longest-prefix match sin jamás usar SplitN sobre '_'.
	knownColsDesc := make([]string, 0, len(catalogEntries))
	for colName := range catalogEntries {
		knownColsDesc = append(knownColsDesc, colName)
	}
	sort.Slice(knownColsDesc, func(i, j int) bool {
		if len(knownColsDesc[i]) != len(knownColsDesc[j]) {
			return len(knownColsDesc[i]) > len(knownColsDesc[j])
		}
		return knownColsDesc[i] < knownColsDesc[j]
	})

	forceBackfill := make(map[string]map[string]string) // colName -> field -> canonicalBucket
	legacyBucketsToDelete := make(map[string]struct{})

	markForBackfill := func(colName, fieldName, canonicalBucket string) {
		if forceBackfill[colName] == nil {
			forceBackfill[colName] = make(map[string]string)
		}
		forceBackfill[colName][fieldName] = canonicalBucket
	}

	setCanonicalIndex := func(colName, fieldName, canonicalBucket string) {
		entry, ok := catalogEntries[colName]
		if !ok {
			entry = &CollectionCatalogEntry{Name: colName, CreatedAt: now}
			catalogEntries[colName] = entry
		}
		for idx := range entry.Indexes {
			if entry.Indexes[idx].Field == fieldName {
				entry.Indexes[idx].BucketName = canonicalBucket
				return
			}
		}
		entry.Indexes = append(entry.Indexes, IndexCatalogEntry{
			Field:      fieldName,
			BucketName: canonicalBucket,
		})
	}

	// 2a. Normalizar cualquier entrada de _catalog que todavía apunte a un bucket legacy no canónico.
	for colName, entry := range catalogEntries {
		for idx := range entry.Indexes {
			fieldName := entry.Indexes[idx].Field
			if fieldName == "" {
				continue
			}
			canonicalBucket := FormatIndexBucketName(colName, fieldName)
			oldBucket := entry.Indexes[idx].BucketName
			if oldBucket == "" {
				entry.Indexes[idx].BucketName = canonicalBucket
				markForBackfill(colName, fieldName, canonicalBucket)
			} else if _, _, isCanonical := ParseIndexBucketName(oldBucket); !isCanonical {
				entry.Indexes[idx].BucketName = canonicalBucket
				markForBackfill(colName, fieldName, canonicalBucket)
				if strings.HasPrefix(oldBucket, "_idx_") {
					legacyBucketsToDelete[oldBucket] = struct{}{}
				}
			}
		}
	}

	// 2b. Reconciliar buckets _idx_* encontrados en disco: canónicos directos, auxiliares _idx_ci_ o migración de legacy con backfill.
	for _, idxBucket := range rawIndexBuckets {
		if colName, fieldName, ok := ParseIndexBucketName(idxBucket); ok {
			if colName != "" && !IsInternalBucketName(colName) && fieldName != "" {
				setCanonicalIndex(colName, fieldName, idxBucket)
			}
			continue
		}
		if _, _, ok := ParseCIIndexBucketName(idxBucket); ok {
			// Bucket auxiliar case-folded reconocido; su ciclo de vida sigue al bucket canónico correspondiente.
			continue
		}

		// Bucket legacy _idx_<col>_<field> (sin <len>:): longest-prefix match contra colecciones reales.
		matched := false
		for _, realCol := range knownColsDesc {
			prefix := "_idx_" + realCol + "_"
			if strings.HasPrefix(idxBucket, prefix) && len(idxBucket) > len(prefix) {
				fieldName := idxBucket[len(prefix):]
				canonicalBucket := FormatIndexBucketName(realCol, fieldName)
				slog.Info("Migrating legacy index bucket to canonical format with full backfill",
					"collection", realCol,
					"field", fieldName,
					"legacy_bucket", idxBucket,
					"canonical_bucket", canonicalBucket,
				)
				setCanonicalIndex(realCol, fieldName, canonicalBucket)
				markForBackfill(realCol, fieldName, canonicalBucket)
				legacyBucketsToDelete[idxBucket] = struct{}{}
				matched = true
				break
			}
		}
		if !matched {
			slog.Warn("Ignoring unrecognized legacy index bucket during initialization", "bucket", idxBucket)
		}
	}

	// 3. Garantizar el índice primario _id, ejecutar backfill para índices legacy o buckets canónicos faltantes
	//    (incluido _id) y persistir _catalog normalizado en todos los shards.
	for colName, entry := range catalogEntries {
		canonicalIDBucket := FormatIndexBucketName(colName, globalconst.ID)
		hasID := false
		for idx := range entry.Indexes {
			if entry.Indexes[idx].Field == globalconst.ID {
				hasID = true
				if entry.Indexes[idx].BucketName == "" {
					entry.Indexes[idx].BucketName = canonicalIDBucket
				}
				break
			}
		}
		if !hasID {
			entry.Indexes = append(entry.Indexes, IndexCatalogEntry{
				Field:      globalconst.ID,
				BucketName: canonicalIDBucket,
			})
		}

		ds := &DiskStore{
			collectionName: []byte(colName),
			indexes:        NewIndexManager(),
		}
		for idx := range entry.Indexes {
			if entry.Indexes[idx].BucketName == "" {
				entry.Indexes[idx].BucketName = FormatIndexBucketName(colName, entry.Indexes[idx].Field)
			}
			ds.indexes.SetIndex(entry.Indexes[idx].Field, entry.Indexes[idx].BucketName)
		}

		entryToSave := *entry
		colForceBackfill := forceBackfill[colName]

		for i := 0; i < TotalShards; i++ {
			shardExisting := existingBucketsPerShard[i]
			if err := GlobalDBs[i].Update(func(tx *bbolt.Tx) error {
				if _, err := tx.CreateBucketIfNotExists([]byte(colName)); err != nil {
					return err
				}
				for _, idx := range entryToSave.Indexes {
					_, forced := colForceBackfill[idx.Field]
					_, bucketExistsOnShard := shardExisting[idx.BucketName]
					if forced || !bucketExistsOnShard {
						if err := backfillIndexBucketTx(tx, colName, idx.Field, idx.BucketName); err != nil {
							return err
						}
					} else if ciBucket, hasCI := CIIndexBucketFromCanonical(idx.BucketName); hasCI {
						if _, ciExists := shardExisting[ciBucket]; !ciExists {
							// Migración automática transparente de índices preexistentes sin bucket auxiliar _idx_ci_.
							if err := backfillCIIndexBucketTx(tx, colName, idx.Field, ciBucket); err != nil {
								return err
							}
						}
					}
				}
				return saveCatalogEntryTx(tx, entryToSave)
			}); err != nil {
				return fmt.Errorf("failed to sync catalog/backfill for '%s' on shard %d: %w", colName, i, err)
			}
		}

		cm.collections[colName] = ds
	}

	// 4. Tras completar y confirmar el backfill canónico en todos los shards, eliminar los buckets legacy migrados.
	if len(legacyBucketsToDelete) > 0 {
		for i := 0; i < TotalShards; i++ {
			if err := GlobalDBs[i].Update(func(tx *bbolt.Tx) error {
				for legacyName := range legacyBucketsToDelete {
					if err := tx.DeleteBucket([]byte(legacyName)); err != nil && !errors.Is(err, bbolt.ErrBucketNotFound) {
						return fmt.Errorf("failed to delete migrated legacy bucket '%s': %w", legacyName, err)
					}
				}
				return nil
			}); err != nil {
				return fmt.Errorf("failed to clean up legacy index buckets on shard %d: %w", i, err)
			}
		}
	}

	slog.Info("Catalog and index metadata initialized successfully", "collections", len(cm.collections))
	return nil
}

// ClearMemory purga el caché de colecciones en RAM sin tocar los discos físicos.
func (cm *CollectionManager) ClearMemory() {
	cm.mu.Lock()
	defer cm.mu.Unlock()
	cm.collections = make(map[string]DataStore)
}
