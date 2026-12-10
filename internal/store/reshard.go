package store

import (
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"go.etcd.io/bbolt"
	"go.mongodb.org/mongo-driver/bson"

	"lunadb/internal/globalconst"
)

// UnifiedBackup consolida todos los shards físicos en un único archivo de backup monolítico nuevo y consistente,
// tomando un snapshot coordinado bajo barrera global y escribiendo atómicamente mediante archivo temporal + rename.
func UnifiedBackup(destPath string) error {
	if strings.TrimSpace(destPath) == "" {
		return fmt.Errorf("%w: empty destination path", ErrInvalidBackup)
	}

	engineMu.Lock()
	defer engineMu.Unlock()

	if !engineOpen {
		return ErrEngineClosed
	}

	if _, err := os.Stat(destPath); err == nil {
		return fmt.Errorf("%w: destination backup file '%s' already exists", ErrInvalidBackup, destPath)
	}

	destDir := filepath.Dir(destPath)
	if err := os.MkdirAll(destDir, 0750); err != nil {
		return fmt.Errorf("could not ensure backup directory '%s': %w", destDir, err)
	}

	tmpPath := fmt.Sprintf("%s.tmp.%d", destPath, time.Now().UnixNano())
	cleanupTmp := true
	defer func() {
		if cleanupTmp {
			_ = os.Remove(tmpPath)
		}
	}()

	backupDB, err := bbolt.Open(tmpPath, 0600, &bbolt.Options{
		Timeout:        5 * time.Second,
		NoFreelistSync: true,
		FreelistType:   bbolt.FreelistMapType,
	})
	if err != nil {
		return fmt.Errorf("could not create temporary backup db: %w", err)
	}

	closeBackup := func() error {
		if backupDB != nil {
			cErr := backupDB.Close()
			backupDB = nil
			return cErr
		}
		return nil
	}
	defer func() {
		_ = closeBackup()
	}()

	for i := 0; i < TotalShards; i++ {
		err = GlobalDBs[i].View(func(srcTx *bbolt.Tx) error {
			// Agrupar todas las copias de un shard en una sola transacción de escritura en backupDB.
			return backupDB.Update(func(dstTx *bbolt.Tx) error {
				return srcTx.ForEach(func(name []byte, srcB *bbolt.Bucket) error {
					nameStr := string(name)
					// No copiar estado efímero de preparación 2PC ni WAL interno.
					if nameStr == Prepared2PCBucketName || nameStr == TxWalBucketName || nameStr == TxWalMetaBucketName {
						return nil
					}
					// El catálogo es idéntico en todos los shards; basta con copiarlo/fusionarlo limpiamente.
					destB, bErr := dstTx.CreateBucketIfNotExists(name)
					if bErr != nil {
						return bErr
					}
					c := srcB.Cursor()
					for k, v := c.First(); k != nil; k, v = c.Next() {
						if putErr := destB.Put(k, v); putErr != nil {
							return putErr
						}
					}
					return nil
				})
			})
		})
		if err != nil {
			return fmt.Errorf("error backing up shard %d: %w", i, err)
		}
	}

	if err := closeBackup(); err != nil {
		return fmt.Errorf("failed to finalize backup db: %w", err)
	}

	if err := os.Rename(tmpPath, destPath); err != nil {
		return fmt.Errorf("failed to atomically move backup into '%s': %w", destPath, err)
	}
	cleanupTmp = false
	return nil
}

type validatedBackupInfo struct {
	db                  *bbolt.DB
	catalogMap          map[string]CollectionCatalogEntry
	realCollections     []string
	canonicalIdxBuckets map[string]struct{}
	legacyIdxBuckets    []string
}

// validateBackupFile verifica exhaustivamente la integridad estructural y de registros de un backup
// ANTES de tocar o vaciar cualquier shard activo. Soporta tanto backups canónicos como legacy
// (sin rechazar ni adoptar claves legacy de 10 bytes: las reconstruye en formato canónico al restaurar).
func validateBackupFile(backupPath string) (*validatedBackupInfo, error) {
	info, err := os.Stat(backupPath)
	if err != nil {
		return nil, fmt.Errorf("could not stat backup file '%s': %w", backupPath, err)
	}
	if info.IsDir() {
		return nil, fmt.Errorf("%w: '%s' is a directory", ErrInvalidBackup, backupPath)
	}
	if info.Size() < 16 {
		return nil, fmt.Errorf("%w: '%s' is too small to be a valid bbolt database", ErrInvalidBackup, backupPath)
	}

	// Verificar tamaño mínimo de las 2 páginas meta de bbolt antes de abrir.
	pageSize := os.Getpagesize()
	if pageSize <= 0 {
		pageSize = 4096
	}
	if info.Size() < int64(pageSize*2) {
		return nil, fmt.Errorf("%w: '%s' is truncated (smaller than 2 bbolt meta pages)", ErrInvalidBackup, backupPath)
	}

	backupDB, err := bbolt.Open(backupPath, 0600, &bbolt.Options{
		ReadOnly: true,
		Timeout:  5 * time.Second,
	})
	if err != nil {
		return nil, fmt.Errorf("%w: could not open backup db: %v", ErrInvalidBackup, err)
	}

	res := &validatedBackupInfo{
		db:                  backupDB,
		catalogMap:          make(map[string]CollectionCatalogEntry),
		canonicalIdxBuckets: make(map[string]struct{}),
	}

	valErr := backupDB.View(func(btx *bbolt.Tx) error {
		return btx.ForEach(func(name []byte, b *bbolt.Bucket) error {
			bName := string(name)
			if bName == "" {
				return fmt.Errorf("%w: empty bucket name in backup", ErrInvalidBackup)
			}
			if bName == Prepared2PCBucketName || bName == TxWalBucketName || bName == TxWalMetaBucketName {
				return nil
			}

			c := b.Cursor()
			switch {
			case bName == CatalogBucketName:
				for k, v := c.First(); k != nil; k, v = c.Next() {
					var entry CollectionCatalogEntry
					if err := bson.Unmarshal(v, &entry); err != nil {
						return fmt.Errorf("%w: corrupted catalog entry '%s': %v", ErrInvalidBackup, string(k), err)
					}
					if entry.Name == "" {
						entry.Name = string(k)
					}
					if !IsInternalBucketName(entry.Name) {
						res.catalogMap[entry.Name] = entry
					}
				}

			case strings.HasPrefix(bName, "_idx_"):
				_, _, isCanonical := ParseIndexBucketName(bName)
				_, _, isCI := ParseCIIndexBucketName(bName)
				if isCanonical || isCI {
					for k, _ := c.First(); k != nil; k, _ = c.Next() {
						if len(k) == 0 || len(k) > MaxBboltKeySize {
							return fmt.Errorf("%w: invalid index key length in '%s'", ErrInvalidBackup, bName)
						}
						docID := decodeDocID(k)
						if docID == "" {
							return fmt.Errorf("%w: corrupted index key without document ID in '%s'", ErrInvalidBackup, bName)
						}
					}
					res.canonicalIdxBuckets[bName] = struct{}{}
				} else {
					// Bucket legacy _idx_<col>_<field>: no exigir decodeDocID de 18 bytes;
					// solo validar límites básicos y reconstruir los índices desde los documentos al restaurar.
					for k, _ := c.First(); k != nil; k, _ = c.Next() {
						if len(k) == 0 || len(k) > MaxBboltKeySize {
							return fmt.Errorf("%w: invalid legacy index key length in '%s'", ErrInvalidBackup, bName)
						}
					}
					res.legacyIdxBuckets = append(res.legacyIdxBuckets, bName)
				}

			default:
				res.realCollections = append(res.realCollections, bName)
				for k, v := c.First(); k != nil; k, v = c.Next() {
					if len(k) == 0 || len(k) > MaxBboltKeySize {
						return fmt.Errorf("%w: invalid document key length in '%s'", ErrInvalidBackup, bName)
					}
					var rec ItemRecord
					if err := UnmarshalRecord(v, &rec); err != nil {
						return fmt.Errorf("%w: corrupted record '%s' in collection '%s': %v", ErrInvalidBackup, string(k), bName, err)
					}
				}
			}
			return nil
		})
	})

	if valErr != nil {
		_ = backupDB.Close()
		return nil, valErr
	}

	return res, nil
}

// UnifiedRestore valida completamente el archivo de backup antes de tocar los discos activos,
// adquiere barrera exclusiva global (abortando transacciones en curso), limpia los shards copiando slices mmap,
// re-distribuye documentos/índices canónicos, reconstruye índices legacy en formato de 18 bytes y preserva colecciones vacías.
func UnifiedRestore(backupPath string) error {
	// 1. Validación integral previa antes de adquirir o borrar nada en producción.
	validated, err := validateBackupFile(backupPath)
	if err != nil {
		return err
	}
	defer validated.db.Close()

	// Normalizar catálogo del backup y planificar reconstrucción de índices legacy o faltantes (_id).
	now := time.Now().UTC()
	catalogEntries := make(map[string]*CollectionCatalogEntry, len(validated.catalogMap)+len(validated.realCollections))
	for name, entry := range validated.catalogMap {
		entryCopy := entry
		entryCopy.Indexes = append([]IndexCatalogEntry(nil), entry.Indexes...)
		catalogEntries[name] = &entryCopy
	}
	for _, colName := range validated.realCollections {
		if _, ok := catalogEntries[colName]; !ok {
			catalogEntries[colName] = &CollectionCatalogEntry{
				Name:      colName,
				CreatedAt: now,
			}
		}
	}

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

	indexesToRebuild := make(map[string]map[string]string) // colName -> field -> canonicalBucket
	markRebuild := func(colName, fieldName, canonicalBucket string) {
		if indexesToRebuild[colName] == nil {
			indexesToRebuild[colName] = make(map[string]string)
		}
		indexesToRebuild[colName][fieldName] = canonicalBucket
	}

	setCatalogIndex := func(colName, fieldName, canonicalBucket string) {
		entry := catalogEntries[colName]
		if entry == nil {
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

	// Normalizar entradas de catálogo no canónicas.
	for colName, entry := range catalogEntries {
		for idx := range entry.Indexes {
			fieldName := entry.Indexes[idx].Field
			if fieldName == "" {
				continue
			}
			canonicalBucket := FormatIndexBucketName(colName, fieldName)
			if _, _, isCanonical := ParseIndexBucketName(entry.Indexes[idx].BucketName); !isCanonical {
				entry.Indexes[idx].BucketName = canonicalBucket
				markRebuild(colName, fieldName, canonicalBucket)
			}
		}
	}

	// Registrar buckets canónicos presentes en el backup aunque no estuvieran listados en _catalog.
	for bName := range validated.canonicalIdxBuckets {
		if colName, fieldName, ok := ParseIndexBucketName(bName); ok && !IsInternalBucketName(colName) && fieldName != "" {
			if _, colKnown := catalogEntries[colName]; colKnown {
				setCatalogIndex(colName, fieldName, bName)
			}
		}
	}

	// Resolver buckets legacy _idx_<col>_<field> mediante longest-prefix match para reconstruirlos desde los documentos.
	for _, legacyBucket := range validated.legacyIdxBuckets {
		matched := false
		for _, realCol := range knownColsDesc {
			prefix := "_idx_" + realCol + "_"
			if strings.HasPrefix(legacyBucket, prefix) && len(legacyBucket) > len(prefix) {
				fieldName := legacyBucket[len(prefix):]
				canonicalBucket := FormatIndexBucketName(realCol, fieldName)
				slog.Info("Restore: converting legacy backup index to canonical format",
					"collection", realCol,
					"field", fieldName,
					"legacy_bucket", legacyBucket,
					"canonical_bucket", canonicalBucket,
				)
				setCatalogIndex(realCol, fieldName, canonicalBucket)
				markRebuild(realCol, fieldName, canonicalBucket)
				matched = true
				break
			}
		}
		if !matched {
			slog.Warn("Restore: ignoring unrecognized legacy index bucket in backup", "bucket", legacyBucket)
		}
	}

	// Garantizar índice primario _id y marcar para backfill cualquier bucket canónico ausente del backup.
	for colName, entry := range catalogEntries {
		canonicalID := FormatIndexBucketName(colName, globalconst.ID)
		hasID := false
		for idx := range entry.Indexes {
			if entry.Indexes[idx].Field == globalconst.ID {
				hasID = true
				break
			}
		}
		if !hasID {
			entry.Indexes = append(entry.Indexes, IndexCatalogEntry{
				Field:      globalconst.ID,
				BucketName: canonicalID,
			})
		}
		for _, idx := range entry.Indexes {
			if _, presentInBackup := validated.canonicalIdxBuckets[idx.BucketName]; !presentInBackup {
				markRebuild(colName, idx.Field, idx.BucketName)
				continue
			}
			if ciBucket, hasCI := CIIndexBucketFromCanonical(idx.BucketName); hasCI {
				if _, ciPresent := validated.canonicalIdxBuckets[ciBucket]; !ciPresent {
					markRebuild(colName, idx.Field, idx.BucketName)
				}
			}
		}
	}

	// 2. Barrera exclusiva global contra lecturas, escrituras, WriteBatchers y 2PC.
	engineMu.Lock()
	defer engineMu.Unlock()

	if !engineOpen {
		return ErrEngineClosed
	}

	activeManagersMu.Lock()
	cm := activeCM
	tm := activeTM
	activeManagersMu.Unlock()

	if tm != nil {
		tm.AbortAllActive()
	}

	// Limpiar WAL coordinador 2PC preservando el contador monotónico de LSN.
	walMu.Lock()
	walErr := GlobalWALDB.Update(func(wTx *bbolt.Tx) error {
		if err := wTx.DeleteBucket([]byte(TxWalBucketName)); err != nil && !errors.Is(err, bbolt.ErrBucketNotFound) {
			return err
		}
		if _, err := wTx.CreateBucket([]byte(TxWalBucketName)); err != nil {
			return err
		}
		_, err := wTx.CreateBucketIfNotExists([]byte(TxWalMetaBucketName))
		return err
	})
	walMu.Unlock()
	if walErr != nil {
		return fmt.Errorf("failed to reset 2PC coordinator WAL during restore: %w", walErr)
	}

	// 3. Limpieza segura de los shards actuales copiando cada nombre de bucket (cero slices mmap sin copiar).
	for i := 0; i < TotalShards; i++ {
		err = GlobalDBs[i].Update(func(tx *bbolt.Tx) error {
			var bucketsToDelete [][]byte
			_ = tx.ForEach(func(name []byte, _ *bbolt.Bucket) error {
				nameCopy := append([]byte(nil), name...)
				bucketsToDelete = append(bucketsToDelete, nameCopy)
				return nil
			})
			for _, nameCopy := range bucketsToDelete {
				if delErr := tx.DeleteBucket(nameCopy); delErr != nil {
					return delErr
				}
			}
			return nil
		})
		if err != nil {
			return fmt.Errorf("failed to wipe shard %d: %w", i, err)
		}
	}

	// 4. Asegurar en TODOS los shards todas las entradas normalizadas de _catalog y buckets canónicos (incluyendo colecciones vacías).
	for i := 0; i < TotalShards; i++ {
		err = GlobalDBs[i].Update(func(tx *bbolt.Tx) error {
			for _, entry := range catalogEntries {
				if _, bErr := tx.CreateBucketIfNotExists([]byte(entry.Name)); bErr != nil {
					return bErr
				}
				for _, idx := range entry.Indexes {
					if idx.BucketName != "" {
						if _, bErr := tx.CreateBucketIfNotExists([]byte(idx.BucketName)); bErr != nil {
							return bErr
						}
						if ciBucket, hasCI := CIIndexBucketFromCanonical(idx.BucketName); hasCI {
							if _, bErr := tx.CreateBucketIfNotExists([]byte(ciBucket)); bErr != nil {
								return bErr
							}
						}
					}
				}
				if cErr := saveCatalogEntryTx(tx, *entry); cErr != nil {
					return cErr
				}
			}
			return nil
		})
		if err != nil {
			return fmt.Errorf("failed to initialize catalog/buckets on shard %d during restore: %w", i, err)
		}
	}

	// 5a. Re-Sharding y carga paralela por lotes de colecciones y únicamente índices canónicos (jamás copiar buckets legacy).
	restoreErr := validated.db.View(func(btx *bbolt.Tx) error {
		return btx.ForEach(func(name []byte, b *bbolt.Bucket) error {
			bucketName := string(name)
			if bucketName == CatalogBucketName || bucketName == Prepared2PCBucketName || bucketName == TxWalBucketName || bucketName == TxWalMetaBucketName {
				return nil
			}
			isIndex := strings.HasPrefix(bucketName, "_idx_")
			if isIndex {
				// Saltar buckets legacy o índices que serán reconstruidos por backfill desde los documentos reales.
				colName, fieldName, isCanonical := ParseIndexBucketName(bucketName)
				if !isCanonical {
					colName, fieldName, isCanonical = ParseCIIndexBucketName(bucketName)
				}
				if !isCanonical {
					return nil
				}
				if fields, hasRebuild := indexesToRebuild[colName]; hasRebuild {
					if _, rebuildThis := fields[fieldName]; rebuildThis {
						return nil
					}
				}
			}
			bucketBytes := append([]byte(nil), name...)

			type kv struct{ k, v []byte }
			shardChunks := make([][]kv, TotalShards)
			count := 0
			const chunkSize = 20000

			flush := func() error {
				var wg sync.WaitGroup
				errs := make(chan error, TotalShards)

				for i := 0; i < TotalShards; i++ {
					if len(shardChunks[i]) == 0 {
						continue
					}
					wg.Add(1)
					go func(shardID int, items []kv) {
						defer wg.Done()
						uErr := GlobalDBs[shardID].Update(func(gtx *bbolt.Tx) error {
							destB, cErr := gtx.CreateBucketIfNotExists(bucketBytes)
							if cErr != nil {
								return cErr
							}
							for _, item := range items {
								if pErr := destB.Put(item.k, item.v); pErr != nil {
									return pErr
								}
							}
							return nil
						})
						if uErr != nil {
							errs <- uErr
						}
					}(i, shardChunks[i])
				}
				wg.Wait()
				close(errs)
				for e := range errs {
					if e != nil {
						return e
					}
				}
				shardChunks = make([][]kv, TotalShards)
				return nil
			}

			c := b.Cursor()
			for k, v := c.First(); k != nil; k, v = c.Next() {
				var docID string
				if isIndex {
					docID = decodeDocID(k)
				} else {
					docID = string(k)
				}

				shardID := GetShardID(docID, TotalShards)

				kCopy := append([]byte(nil), k...)
				vCopy := append([]byte(nil), v...)

				shardChunks[shardID] = append(shardChunks[shardID], kv{kCopy, vCopy})
				count++

				if count >= chunkSize {
					if fErr := flush(); fErr != nil {
						return fErr
					}
					count = 0
				}
			}
			return flush()
		})
	})
	if restoreErr != nil {
		return restoreErr
	}

	// 5b. Reconstruir mediante backfill en formato canónico actual todos los índices legacy o faltantes (_id).
	if len(indexesToRebuild) > 0 {
		for i := 0; i < TotalShards; i++ {
			if err := GlobalDBs[i].Update(func(tx *bbolt.Tx) error {
				for colName, fields := range indexesToRebuild {
					for fieldName, canonicalBucket := range fields {
						if err := backfillIndexBucketTx(tx, colName, fieldName, canonicalBucket); err != nil {
							return err
						}
					}
				}
				return nil
			}); err != nil {
				return fmt.Errorf("failed to rebuild canonical indexes on shard %d during restore: %w", i, err)
			}
		}
	}

	// Al restaurar un snapshot limpio y reiniciar el WAL, el motor vuelve a estado operativo normal.
	writeFenced.Store(false)

	// 6. Sincronizar metadata RAM del CollectionManager activo bajo la misma barrera exclusiva.
	if cm != nil {
		cm.mu.Lock()
		reloadErr := cm.reloadFromDiskLocked()
		cm.mu.Unlock()
		if reloadErr != nil {
			return fmt.Errorf("data restored but failed to reload in-memory catalog: %w", reloadErr)
		}
	}

	return nil
}
