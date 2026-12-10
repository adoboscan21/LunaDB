package store

import (
	"bytes"
	"container/heap"
	"errors"
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"go.etcd.io/bbolt"

	"lunadb/internal/globalconst"
)

// DiskStore implementa DataStore usando bbolt particionado, catálogo explícito e índices 100% en disco.
type DiskStore struct {
	collectionName []byte
	indexes        *IndexManager
}

// NewDiskStore inicializa el acceso a una colección asegurando su catálogo y buckets en todos los shards.
func NewDiskStore(name string) *DiskStore {
	engineMu.Lock()
	defer engineMu.Unlock()

	ds, _ := newDiskStoreUnlocked(name)
	return ds
}

func newDiskStoreUnlocked(name string) (*DiskStore, error) {
	colBytes := []byte(name)
	ds := &DiskStore{
		collectionName: colBytes,
		indexes:        NewIndexManager(),
	}

	if !engineOpen || name == "" {
		return ds, ErrEngineClosed
	}
	if writeFenced.Load() {
		return ds, ErrWriteFenced
	}

	idBucket := FormatIndexBucketName(name, globalconst.ID)
	ds.indexes.SetIndex(globalconst.ID, idBucket)
	now := time.Now().UTC()

	for i := 0; i < TotalShards; i++ {
		err := GlobalDBs[i].Update(func(tx *bbolt.Tx) error {
			if _, err := tx.CreateBucketIfNotExists(colBytes); err != nil {
				return err
			}

			catEntry, err := loadCatalogEntryTx(tx, name)
			if err != nil {
				return err
			}
			if catEntry == nil {
				catEntry = &CollectionCatalogEntry{
					Name:      name,
					CreatedAt: now,
					Indexes: []IndexCatalogEntry{
						{Field: globalconst.ID, BucketName: idBucket},
					},
				}
			} else {
				hasID := false
				for _, idx := range catEntry.Indexes {
					bName := idx.BucketName
					if bName == "" {
						bName = FormatIndexBucketName(name, idx.Field)
					}
					ds.indexes.SetIndex(idx.Field, bName)
					if idx.Field == globalconst.ID {
						hasID = true
						idBucket = bName
					}
				}
				if !hasID {
					catEntry.Indexes = append(catEntry.Indexes, IndexCatalogEntry{
						Field:      globalconst.ID,
						BucketName: idBucket,
					})
				}
			}

			// Si el bucket de índice _id no existía en este shard, crearlo y poblarlo si había documentos previos.
			if tx.Bucket([]byte(idBucket)) == nil {
				if err := backfillIndexBucketTx(tx, name, globalconst.ID, idBucket); err != nil {
					return err
				}
			} else if ciIDBucket, hasCI := CIIndexBucketFromCanonical(idBucket); hasCI && tx.Bucket([]byte(ciIDBucket)) == nil {
				if err := backfillCIIndexBucketTx(tx, name, globalconst.ID, ciIDBucket); err != nil {
					return err
				}
			}

			return saveCatalogEntryTx(tx, *catEntry)
		})
		if err != nil {
			return ds, fmt.Errorf("failed to initialize collection '%s' on shard %d: %w", name, i, err)
		}
	}

	return ds, nil
}

func (s *DiskStore) submitDocOp(kind DocOpKind, key string, value []byte, patchFn func([]byte) ([]byte, error)) ([]byte, error) {
	if key == "" || len(key) > MaxBboltKeySize {
		return nil, ErrInvalidKey
	}

	engineMu.RLock()
	defer engineMu.RUnlock()

	if !engineOpen {
		return nil, ErrEngineClosed
	}
	if writeFenced.Load() {
		return nil, ErrWriteFenced
	}

	shardID := GetShardID(key, TotalShards)
	batcher := GlobalBatchers[shardID]

	op := &BatchOp{
		Collection:   s.collectionName,
		Key:          []byte(key),
		Value:        value,
		PatchFn:      patchFn,
		Kind:         kind,
		IndexBuckets: s.indexes.Snapshot(),
		Now:          time.Now().UTC(),
		Done:         make(chan error, 1),
	}

	if err := batcher.SubmitOp(op); err != nil {
		return nil, err
	}
	return op.ResultValue, nil
}

// Set guarda o actualiza un documento y mantiene sus índices de forma atómica (upsert sin TOCTOU).
func (s *DiskStore) Set(key string, value []byte) error {
	_, err := s.submitDocOp(DocOpUpsert, key, value, nil)
	return err
}

// Insert inserta un nuevo documento fallando atómicamente con ErrKeyExists si la llave ya existe.
func (s *DiskStore) Insert(key string, value []byte) error {
	_, err := s.submitDocOp(DocOpInsert, key, value, nil)
	return err
}

// Update actualiza un documento existente fallando con ErrKeyNotFound si no existe y limpiando índices viejos.
func (s *DiskStore) Update(key string, newValue []byte) error {
	_, err := s.submitDocOp(DocOpUpdate, key, newValue, nil)
	return err
}

// Patch ejecuta una lectura-modificación-escritura atómica dentro de la transacción de escritura del shard.
func (s *DiskStore) Patch(key string, patchFn func(existing []byte) ([]byte, error)) ([]byte, error) {
	return s.submitDocOp(DocOpPatch, key, nil, patchFn)
}

// Delete elimina atómicamente un documento existente y sus entradas de índice actuales sin TOCTOU.
func (s *DiskStore) Delete(key string) error {
	_, err := s.submitDocOp(DocOpDelete, key, nil, nil)
	return err
}

// SetMany inserta múltiples documentos e índices en paralelo por partición, contabilizando solo commits exitosos.
func (s *DiskStore) SetMany(items map[string][]byte) (int, int, error) {
	if len(items) == 0 {
		return 0, 0, nil
	}
	for k := range items {
		if k == "" || len(k) > MaxBboltKeySize {
			return 0, 0, ErrInvalidKey
		}
	}

	engineMu.RLock()
	defer engineMu.RUnlock()

	if !engineOpen {
		return 0, 0, ErrEngineClosed
	}
	if writeFenced.Load() {
		return 0, 0, ErrWriteFenced
	}

	now := time.Now().UTC()
	indexBuckets := s.indexes.Snapshot()

	shardItems := make(map[int]map[string][]byte)
	for key, value := range items {
		shardID := GetShardID(key, TotalShards)
		if shardItems[shardID] == nil {
			shardItems[shardID] = make(map[string][]byte)
		}
		shardItems[shardID][key] = value
	}

	var insertedCount, duplicateCount int32
	var errMu sync.Mutex
	var firstErr error
	var wg sync.WaitGroup

	for shardID, sItems := range shardItems {
		wg.Add(1)
		go func(sID int, itemsForShard map[string][]byte) {
			defer wg.Done()

			ShardLocks[sID].Lock()
			defer ShardLocks[sID].Unlock()

			db := GlobalDBs[sID]
			var localInserted, localDuplicated int32

			txErr := db.Update(func(tx *bbolt.Tx) error {
				b, err := tx.CreateBucketIfNotExists(s.collectionName)
				if err != nil {
					return fmt.Errorf("failed to ensure collection bucket '%s': %w", s.collectionName, err)
				}

				// Ordenar claves lexicográficamente para inserción secuencial óptima en el B+Tree de bbolt.
				sortedKeys := make([]string, 0, len(itemsForShard))
				for k := range itemsForShard {
					sortedKeys = append(sortedKeys, k)
				}
				sort.Strings(sortedKeys)

				indexInserts := make(map[string][]ShardMutation, len(indexBuckets)*2)

				for _, key := range sortedKeys {
					value := itemsForShard[key]
					keyBytes := []byte(key)
					if b.Get(keyBytes) != nil {
						localDuplicated++
						continue
					}

					recordBytes, err := MarshalRecord(ItemRecord{
						Value:     value,
						CreatedAt: now,
						Version:   1,
					})
					if err != nil {
						return err
					}
					if err := b.Put(keyBytes, recordBytes); err != nil {
						return fmt.Errorf("failed to write key '%s': %w", key, err)
					}

					_, idxPuts, err := computeIndexMutations(key, nil, false, value, true, indexBuckets)
					if err != nil {
						return err
					}
					for _, m := range idxPuts {
						bName := string(m.Bucket)
						indexInserts[bName] = append(indexInserts[bName], m)
					}
					localInserted++
				}

				for bName, puts := range indexInserts {
					if len(puts) > 1 {
						sort.Slice(puts, func(i, j int) bool {
							return bytes.Compare(puts[i].Key, puts[j].Key) < 0
						})
					}
					idxB, err := tx.CreateBucketIfNotExists([]byte(bName))
					if err != nil {
						return fmt.Errorf("failed to ensure index bucket '%s': %w", bName, err)
					}
					for _, m := range puts {
						if err := idxB.Put(m.Key, m.Value); err != nil {
							return fmt.Errorf("failed to insert index key in '%s': %w", bName, err)
						}
					}
				}
				return nil
			})

			if txErr != nil {
				errMu.Lock()
				if firstErr == nil {
					firstErr = fmt.Errorf("shard %d SetMany failed: %w", sID, txErr)
				}
				errMu.Unlock()
				return
			}

			atomic.AddInt32(&insertedCount, localInserted)
			atomic.AddInt32(&duplicateCount, localDuplicated)
		}(shardID, sItems)
	}

	wg.Wait()
	return int(insertedCount), int(duplicateCount), firstErr
}

// DeleteMany borra múltiples documentos y sus entradas de índice agrupados por partición, propagando errores.
func (s *DiskStore) DeleteMany(keys []string) (int, error) {
	if len(keys) == 0 {
		return 0, nil
	}
	for _, k := range keys {
		if k == "" || len(k) > MaxBboltKeySize {
			return 0, ErrInvalidKey
		}
	}

	engineMu.RLock()
	defer engineMu.RUnlock()

	if !engineOpen {
		return 0, ErrEngineClosed
	}
	if writeFenced.Load() {
		return 0, ErrWriteFenced
	}

	indexBuckets := s.indexes.Snapshot()

	shardKeys := make(map[int][]string)
	seenKeys := make(map[string]struct{}, len(keys))
	for _, key := range keys {
		if _, dup := seenKeys[key]; dup {
			continue
		}
		seenKeys[key] = struct{}{}
		shardID := GetShardID(key, TotalShards)
		shardKeys[shardID] = append(shardKeys[shardID], key)
	}

	var deletedCount int32
	var errMu sync.Mutex
	var firstErr error
	var wg sync.WaitGroup

	for shardID, sKeys := range shardKeys {
		wg.Add(1)
		go func(sID int, keysForShard []string) {
			defer wg.Done()

			ShardLocks[sID].Lock()
			defer ShardLocks[sID].Unlock()

			db := GlobalDBs[sID]
			var localDeleted int32

			txErr := db.Update(func(tx *bbolt.Tx) error {
				b := tx.Bucket(s.collectionName)
				if b == nil {
					return nil
				}

				indexDeletes := make(map[string][][]byte)

				for _, k := range keysForShard {
					keyBytes := []byte(k)
					oldVal := b.Get(keyBytes)
					if oldVal == nil {
						continue
					}
					var record ItemRecord
					if err := UnmarshalRecord(oldVal, &record); err != nil {
						return fmt.Errorf("failed to decode record '%s' before delete: %w", k, err)
					}
					idxDels, _, err := computeIndexMutations(k, record.Value, true, nil, false, indexBuckets)
					if err != nil {
						return err
					}
					for _, m := range idxDels {
						bName := string(m.Bucket)
						indexDeletes[bName] = append(indexDeletes[bName], m.Key)
					}
					if err := b.Delete(keyBytes); err != nil {
						return fmt.Errorf("failed to delete key '%s': %w", k, err)
					}
					localDeleted++
				}

				for bName, idxKeys := range indexDeletes {
					if idxB := tx.Bucket([]byte(bName)); idxB != nil {
						for _, idxKey := range idxKeys {
							if err := idxB.Delete(idxKey); err != nil {
								return fmt.Errorf("failed to delete index key in '%s': %w", bName, err)
							}
						}
					}
				}
				return nil
			})

			if txErr != nil {
				errMu.Lock()
				if firstErr == nil {
					firstErr = fmt.Errorf("shard %d DeleteMany failed: %w", sID, txErr)
				}
				errMu.Unlock()
				return
			}

			atomic.AddInt32(&deletedCount, localDeleted)
		}(shardID, sKeys)
	}

	wg.Wait()
	return int(deletedCount), firstErr
}

// Get lee el documento buscando directamente en el Shard correcto en O(1).
func (s *DiskStore) Get(key string) ([]byte, bool) {
	if key == "" {
		return nil, false
	}

	engineMu.RLock()
	defer engineMu.RUnlock()

	if !engineOpen {
		return nil, false
	}

	shardID := GetShardID(key, TotalShards)
	db := GlobalDBs[shardID]

	var valCopy []byte
	var found bool

	_ = db.View(func(tx *bbolt.Tx) error {
		b := tx.Bucket(s.collectionName)
		if b == nil {
			return nil
		}

		recordBytes := b.Get([]byte(key))
		if recordBytes != nil {
			if val, err := UnmarshalRecordValue(recordBytes); err == nil {
				valCopy = val
				found = true
			}
		}
		return nil
	})

	return valCopy, found
}

// GetMany recupera múltiples documentos agrupados por partición, evitando el overhead de gorutinas
// y mapas intermedios cuando el lote es pequeño (<= 64 llaves).
func (s *DiskStore) GetMany(keys []string) map[string][]byte {
	res := make(map[string][]byte, len(keys))
	if len(keys) == 0 {
		return res
	}

	engineMu.RLock()
	defer engineMu.RUnlock()

	if !engineOpen {
		return res
	}

	var stackBuckets [16][]string
	var shardKeys [][]string
	if TotalShards <= len(stackBuckets) {
		shardKeys = stackBuckets[:TotalShards]
	} else {
		shardKeys = make([][]string, TotalShards)
	}

	touchedShards := 0
	for _, key := range keys {
		if key == "" {
			continue
		}
		shardID := GetShardID(key, TotalShards)
		if len(shardKeys[shardID]) == 0 {
			touchedShards++
		}
		shardKeys[shardID] = append(shardKeys[shardID], key)
	}

	if touchedShards == 0 {
		return res
	}

	if len(keys) <= 64 || touchedShards == 1 {
		for sID, sKeys := range shardKeys {
			if len(sKeys) == 0 {
				continue
			}
			_ = GlobalDBs[sID].View(func(tx *bbolt.Tx) error {
				b := tx.Bucket(s.collectionName)
				if b == nil {
					return nil
				}
				for _, k := range sKeys {
					if recordBytes := b.Get([]byte(k)); recordBytes != nil {
						if val, err := UnmarshalRecordValue(recordBytes); err == nil {
							res[k] = val
						}
					}
				}
				return nil
			})
		}
		return res
	}

	var mu sync.Mutex
	var wg sync.WaitGroup

	for shardID, sKeys := range shardKeys {
		if len(sKeys) == 0 {
			continue
		}
		wg.Add(1)
		go func(sID int, keysToFetch []string) {
			defer wg.Done()
			db := GlobalDBs[sID]
			localRes := make(map[string][]byte, len(keysToFetch))

			_ = db.View(func(tx *bbolt.Tx) error {
				b := tx.Bucket(s.collectionName)
				if b == nil {
					return nil
				}
				for _, k := range keysToFetch {
					if recordBytes := b.Get([]byte(k)); recordBytes != nil {
						if val, err := UnmarshalRecordValue(recordBytes); err == nil {
							localRes[k] = val
						}
					}
				}
				return nil
			})

			if len(localRes) > 0 {
				mu.Lock()
				for k, v := range localRes {
					res[k] = v
				}
				mu.Unlock()
			}
		}(shardID, sKeys)
	}

	wg.Wait()
	return res
}

type decodedDocKV struct {
	key string
	val []byte
}

func (s *DiskStore) streamAllInternal(serializeCallback bool, cb func(key string, value []byte) bool) {
	engineMu.RLock()
	if !engineOpen {
		engineMu.RUnlock()
		return
	}
	numShards := TotalShards
	engineMu.RUnlock()

	const chunkSize = 256
	var wg sync.WaitGroup
	var stop int32
	var cbMu sync.Mutex

	for i := 0; i < numShards; i++ {
		wg.Add(1)
		go func(shardID int) {
			defer wg.Done()

			var lastKey []byte
			firstBatch := true

			for atomic.LoadInt32(&stop) == 0 {
				chunk := make([]decodedDocKV, 0, chunkSize)
				eof := false

				engineMu.RLock()
				if !engineOpen || shardID >= TotalShards {
					engineMu.RUnlock()
					return
				}
				_ = GlobalDBs[shardID].View(func(tx *bbolt.Tx) error {
					b := tx.Bucket(s.collectionName)
					if b == nil {
						eof = true
						return nil
					}
					c := b.Cursor()
					var k, v []byte
					if firstBatch {
						k, v = c.First()
					} else {
						k, v = c.Seek(lastKey)
						if k != nil && bytes.Equal(k, lastKey) {
							k, v = c.Next()
						}
					}

					for ; k != nil && len(chunk) < chunkSize; k, v = c.Next() {
						if atomic.LoadInt32(&stop) == 1 {
							return nil
						}
						lastKey = append(lastKey[:0], k...)
						if val, err := UnmarshalRecordValue(v); err == nil {
							chunk = append(chunk, decodedDocKV{
								key: string(k),
								val: val,
							})
						}
					}
					if k == nil {
						eof = true
					}
					return nil
				})
				engineMu.RUnlock()
				firstBatch = false

				for _, item := range chunk {
					if atomic.LoadInt32(&stop) == 1 {
						return
					}
					var keepGoing bool
					if serializeCallback {
						cbMu.Lock()
						if atomic.LoadInt32(&stop) == 0 {
							keepGoing = cb(item.key, item.val)
							if !keepGoing {
								atomic.StoreInt32(&stop, 1)
							}
						}
						cbMu.Unlock()
					} else {
						keepGoing = cb(item.key, item.val)
						if !keepGoing {
							atomic.StoreInt32(&stop, 1)
						}
					}
					if atomic.LoadInt32(&stop) == 1 {
						return
					}
				}

				if eof {
					return
				}
			}
		}(i)
	}

	wg.Wait()
}

// StreamAll lee y descomprime en paralelo desde todas las particiones en lotes acotados,
// invocando cb de forma sincronizada (thread-safe) y sin retener transacciones bbolt.View abiertas.
func (s *DiskStore) StreamAll(cb func(key string, value []byte) bool) {
	s.streamAllInternal(true, cb)
}

// StreamAllParallel lee y descomprime en paralelo invocando cb concurrentemente desde cada shard
// para consumidores diseñados con sincronización propia (ej. lock striping).
func (s *DiskStore) StreamAllParallel(cb func(key string, value []byte) bool) {
	s.streamAllInternal(false, cb)
}

// UpdateMany actualiza múltiples documentos e índices ruteando por partición y contabilizando solo tras commit exitoso.
func (s *DiskStore) UpdateMany(items map[string][]byte) (int, []string, error) {
	if len(items) == 0 {
		return 0, nil, nil
	}
	for k := range items {
		if k == "" || len(k) > MaxBboltKeySize {
			return 0, nil, ErrInvalidKey
		}
	}

	engineMu.RLock()
	defer engineMu.RUnlock()

	if !engineOpen {
		return 0, nil, ErrEngineClosed
	}
	if writeFenced.Load() {
		return 0, nil, ErrWriteFenced
	}

	var updatedCount int32
	var failedKeys []string
	var mu sync.Mutex
	var firstErr error

	indexBuckets := s.indexes.Snapshot()

	shardItems := make(map[int]map[string][]byte)
	for key, value := range items {
		shardID := GetShardID(key, TotalShards)
		if shardItems[shardID] == nil {
			shardItems[shardID] = make(map[string][]byte)
		}
		shardItems[shardID][key] = value
	}

	var wg sync.WaitGroup

	for shardID, sItems := range shardItems {
		wg.Add(1)
		go func(sID int, itemsForShard map[string][]byte) {
			defer wg.Done()

			ShardLocks[sID].Lock()
			defer ShardLocks[sID].Unlock()

			db := GlobalDBs[sID]
			var localUpdated int32
			var localFailed []string
			now := time.Now().UTC()

			txErr := db.Update(func(tx *bbolt.Tx) error {
				b := tx.Bucket(s.collectionName)
				if b == nil {
					for key := range itemsForShard {
						localFailed = append(localFailed, key)
					}
					return nil
				}

				sortedKeys := make([]string, 0, len(itemsForShard))
				for k := range itemsForShard {
					sortedKeys = append(sortedKeys, k)
				}
				sort.Strings(sortedKeys)

				indexDeletes := make(map[string][][]byte)
				indexInserts := make(map[string][][]byte)

				for _, key := range sortedKeys {
					newValue := itemsForShard[key]
					keyBytes := []byte(key)
					existing := b.Get(keyBytes)
					if existing == nil {
						localFailed = append(localFailed, key)
						continue
					}

					var oldRecord ItemRecord
					if err := UnmarshalRecord(existing, &oldRecord); err != nil {
						return fmt.Errorf("failed to decode existing record '%s': %w", key, err)
					}

					createdAt := oldRecord.CreatedAt
					if createdAt.IsZero() {
						createdAt = now
					}

					recordBytes, err := MarshalRecord(ItemRecord{
						Value:     newValue,
						CreatedAt: createdAt,
						Version:   oldRecord.Version + 1,
					})
					if err != nil {
						return err
					}

					idxDels, idxPuts, err := computeIndexMutations(key, oldRecord.Value, true, newValue, true, indexBuckets)
					if err != nil {
						return err
					}

					if err := b.Put(keyBytes, recordBytes); err != nil {
						return fmt.Errorf("failed to update key '%s': %w", key, err)
					}
					localUpdated++

					for _, m := range idxDels {
						bName := string(m.Bucket)
						indexDeletes[bName] = append(indexDeletes[bName], m.Key)
					}
					for _, m := range idxPuts {
						bName := string(m.Bucket)
						indexInserts[bName] = append(indexInserts[bName], m.Key)
					}
				}

				for bName, keys := range indexDeletes {
					if idxB := tx.Bucket([]byte(bName)); idxB != nil {
						for _, k := range keys {
							if err := idxB.Delete(k); err != nil {
								return fmt.Errorf("failed to delete index key in '%s': %w", bName, err)
							}
						}
					}
				}

				for bName, keys := range indexInserts {
					idxB, err := tx.CreateBucketIfNotExists([]byte(bName))
					if err != nil {
						return fmt.Errorf("failed to ensure index bucket '%s': %w", bName, err)
					}
					for _, k := range keys {
						if err := idxB.Put(k, []byte{}); err != nil {
							return fmt.Errorf("failed to insert index key in '%s': %w", bName, err)
						}
					}
				}

				return nil
			})

			if txErr != nil {
				mu.Lock()
				if firstErr == nil {
					firstErr = fmt.Errorf("shard %d UpdateMany failed: %w", sID, txErr)
				}
				for key := range itemsForShard {
					failedKeys = append(failedKeys, key)
				}
				mu.Unlock()
				return
			}

			atomic.AddInt32(&updatedCount, localUpdated)
			if len(localFailed) > 0 {
				mu.Lock()
				failedKeys = append(failedKeys, localFailed...)
				mu.Unlock()
			}
		}(shardID, sItems)
	}

	wg.Wait()
	return int(updatedCount), failedKeys, firstErr
}

// =========================================================
// MÉTODOS DE BÚSQUEDA POR ÍNDICE DIRECTO EN DISCO (B-TREE)
// =========================================================

// lookupByPrefixCapped escanea un bucket de índice por prefijo binario en todos los shards,
// deteniéndose inmediatamente si maxKeys > 0 y se alcanza el tope.
// Para TotalShards <= 8 o búsquedas acotadas ejecuta en línea sin overhead de gorutinas/mutex.
func (s *DiskStore) lookupByPrefixCapped(bucketName string, prefix []byte, maxKeys int) ([]string, bool, bool) {
	engineMu.RLock()
	defer engineMu.RUnlock()

	if !engineOpen {
		return nil, false, false
	}

	idxBucketName := []byte(bucketName)

	if TotalShards <= 8 || maxKeys > 0 {
		var keys []string
		truncated := false
		for shardID := 0; shardID < TotalShards; shardID++ {
			_ = GlobalDBs[shardID].View(func(tx *bbolt.Tx) error {
				b := tx.Bucket(idxBucketName)
				if b == nil {
					return nil
				}
				c := b.Cursor()
				for k, _ := c.Seek(prefix); k != nil && bytes.HasPrefix(k, prefix); k, _ = c.Next() {
					if maxKeys > 0 && len(keys) >= maxKeys {
						truncated = true
						return nil
					}
					keys = append(keys, decodeDocID(k))
				}
				return nil
			})
			if truncated {
				break
			}
		}
		return keys, true, truncated
	}

	var keys []string
	var mu sync.Mutex
	var wg sync.WaitGroup

	for i := 0; i < TotalShards; i++ {
		wg.Add(1)
		go func(shardID int) {
			defer wg.Done()
			var localKeys []string

			_ = GlobalDBs[shardID].View(func(tx *bbolt.Tx) error {
				b := tx.Bucket(idxBucketName)
				if b == nil {
					return nil
				}
				c := b.Cursor()
				for k, _ := c.Seek(prefix); k != nil && bytes.HasPrefix(k, prefix); k, _ = c.Next() {
					localKeys = append(localKeys, decodeDocID(k))
				}
				return nil
			})

			if len(localKeys) > 0 {
				mu.Lock()
				keys = append(keys, localKeys...)
				mu.Unlock()
			}
		}(i)
	}

	wg.Wait()
	return keys, true, false
}

// Lookup ejecuta la búsqueda exacta en los índices B-Tree del disco en todos los Shards.
func (s *DiskStore) Lookup(field string, value any) ([]string, bool) {
	keys, used, _ := s.LookupCapped(field, value, 0)
	return keys, used
}

// LookupCapped ejecuta una búsqueda exacta en el índice deteniéndose si alcanza maxKeys (> 0).
func (s *DiskStore) LookupCapped(field string, value any, maxKeys int) ([]string, bool, bool) {
	bucketName, ok := s.indexes.GetBucketName(field)
	if !ok {
		return nil, false, false
	}
	prefix := encodeIndexPrefix(value)
	if prefix == nil {
		return nil, false, false
	}
	return s.lookupByPrefixCapped(bucketName, prefix, maxKeys)
}

// LookupPrefixCI ejecuta un único range scan por shard sobre el índice case-folded (_idx_ci_)
// para consultas LIKE 'prefijo%' de longitud arbitraria sin explosión combinatoria de variantes.
func (s *DiskStore) LookupPrefixCI(field string, prefix string) ([]string, bool) {
	keys, used, _ := s.LookupPrefixCICapped(field, prefix, 0)
	return keys, used
}

// LookupPrefixCICapped ejecuta un único range scan por shard sobre el índice case-folded (_idx_ci_)
// deteniéndose si alcanza maxKeys (> 0).
func (s *DiskStore) LookupPrefixCICapped(field string, prefix string, maxKeys int) ([]string, bool, bool) {
	if prefix == "" {
		return nil, false, false
	}
	bucketName, ok := s.indexes.GetBucketName(field)
	if !ok {
		return nil, false, false
	}
	ciBucket, hasCI := CIIndexBucketFromCanonical(bucketName)
	if !hasCI {
		return nil, false, false
	}
	rawPrefix := encodeStringPrefixRaw(CanonicalCaseFold(prefix))
	return s.lookupByPrefixCapped(ciBucket, rawPrefix, maxKeys)
}

// LookupRange ejecuta la búsqueda por rangos de forma concurrente restringida al tipo del límite buscado.
func (s *DiskStore) LookupRange(field string, low, high any, lInc, hInc bool) ([]string, bool) {
	bucketName, ok := s.indexes.GetBucketName(field)
	if !ok {
		return nil, false
	}

	var lowPrefix, highPrefix []byte
	var expectedType byte
	if low != nil {
		lowPrefix = encodeIndexPrefix(low)
		if lowPrefix == nil {
			return nil, false
		}
		expectedType = lowPrefix[0]
	}
	if high != nil {
		highPrefix = encodeIndexPrefix(high)
		if highPrefix == nil {
			return nil, false
		}
		if expectedType == 0 {
			expectedType = highPrefix[0]
		} else if expectedType != highPrefix[0] {
			// Límites de tipos incompatibles: caer a evaluación en RAM o rango vacío consistente.
			return nil, false
		}
	}
	if expectedType == 0 {
		return nil, false
	}

	engineMu.RLock()
	defer engineMu.RUnlock()

	if !engineOpen {
		return nil, false
	}

	var keys []string
	var mu sync.Mutex
	var wg sync.WaitGroup
	idxBucketName := []byte(bucketName)

	for i := 0; i < TotalShards; i++ {
		wg.Add(1)
		go func(shardID int) {
			defer wg.Done()
			var localKeys []string

			_ = GlobalDBs[shardID].View(func(tx *bbolt.Tx) error {
				b := tx.Bucket(idxBucketName)
				if b == nil {
					return nil
				}
				c := b.Cursor()

				var k []byte
				if lowPrefix != nil {
					k, _ = c.Seek(lowPrefix)
				} else {
					k, _ = c.Seek([]byte{expectedType})
				}

				for ; k != nil; k, _ = c.Next() {
					if k[0] != expectedType {
						break
					}
					valBytes := extractValueFromIndexKey(k)

					if highPrefix != nil {
						cmp := bytes.Compare(valBytes, highPrefix)
						if cmp > 0 || (!hInc && cmp == 0) {
							break
						}
					}

					if lowPrefix != nil && !lInc && bytes.Equal(valBytes, lowPrefix) {
						continue
					}

					localKeys = append(localKeys, decodeDocID(k))
				}
				return nil
			})

			if len(localKeys) > 0 {
				mu.Lock()
				keys = append(keys, localKeys...)
				mu.Unlock()
			}
		}(i)
	}

	wg.Wait()
	return keys, true
}

type mergeHeapEntry struct {
	shardID int
	key     []byte
}

type kWayIndexHeap struct {
	entries []mergeHeapEntry
	desc    bool
}

func (h *kWayIndexHeap) Len() int { return len(h.entries) }
func (h *kWayIndexHeap) Less(i, j int) bool {
	cmp := bytes.Compare(h.entries[i].key, h.entries[j].key)
	if h.desc {
		return cmp > 0
	}
	return cmp < 0
}
func (h *kWayIndexHeap) Swap(i, j int) { h.entries[i], h.entries[j] = h.entries[j], h.entries[i] }
func (h *kWayIndexHeap) Push(x any)    { h.entries = append(h.entries, x.(mergeHeapEntry)) }
func (h *kWayIndexHeap) Pop() any {
	old := h.entries
	n := len(old)
	item := old[n-1]
	h.entries = old[:n-1]
	return item
}

type shardIndexReader struct {
	shardID       int
	bucketName    []byte
	desc          bool
	bounded       bool
	expectedType  byte
	lowPrefix     []byte
	highPrefix    []byte
	lowInclusive  bool
	highInclusive bool
	buf           [][]byte
	pos           int
	lastKey       []byte
	started       bool
	eof           bool
}

func (r *shardIndexReader) checkBounds(k []byte) (inRange bool, stopScan bool) {
	if !r.bounded {
		return true, false
	}
	if len(k) == 0 || k[0] != r.expectedType {
		return false, true
	}
	valBytes := extractValueFromIndexKey(k)
	if r.lowPrefix != nil {
		cmp := bytes.Compare(valBytes, r.lowPrefix)
		if cmp < 0 || (!r.lowInclusive && cmp == 0) {
			if r.desc {
				return false, true
			}
			return false, false
		}
	}
	if r.highPrefix != nil {
		cmp := bytes.Compare(valBytes, r.highPrefix)
		if cmp > 0 || (!r.highInclusive && cmp == 0) {
			if !r.desc {
				return false, true
			}
			return false, false
		}
	}
	return true, false
}

func (r *shardIndexReader) nextKey() ([]byte, bool) {
	if r.pos < len(r.buf) {
		k := r.buf[r.pos]
		r.pos++
		return k, true
	}
	if r.eof {
		return nil, false
	}

	const batchSize = 256
	r.buf = r.buf[:0]
	r.pos = 0

	engineMu.RLock()
	if !engineOpen || r.shardID >= TotalShards {
		engineMu.RUnlock()
		r.eof = true
		return nil, false
	}

	_ = GlobalDBs[r.shardID].View(func(tx *bbolt.Tx) error {
		b := tx.Bucket(r.bucketName)
		if b == nil {
			r.eof = true
			return nil
		}
		c := b.Cursor()
		var k []byte
		if !r.started {
			if !r.bounded {
				if r.desc {
					k, _ = c.Last()
				} else {
					k, _ = c.First()
				}
			} else if !r.desc {
				if r.lowPrefix != nil {
					if r.lowInclusive {
						k, _ = c.Seek(r.lowPrefix)
					} else {
						k, _ = c.Seek(afterIndexPrefix(r.lowPrefix))
					}
				} else {
					k, _ = c.Seek([]byte{r.expectedType})
				}
			} else {
				var seekTarget []byte
				if r.highPrefix != nil {
					if r.highInclusive {
						seekTarget = afterIndexPrefix(r.highPrefix)
					} else {
						seekTarget = r.highPrefix
					}
				} else {
					seekTarget = []byte{r.expectedType + 1}
				}
				k, _ = c.Seek(seekTarget)
				if k == nil {
					k, _ = c.Last()
				} else {
					k, _ = c.Prev()
				}
			}
		} else {
			k, _ = c.Seek(r.lastKey)
			if r.desc {
				if k == nil {
					k, _ = c.Last()
				} else if bytes.Compare(k, r.lastKey) >= 0 {
					k, _ = c.Prev()
				}
			} else {
				if k != nil && bytes.Equal(k, r.lastKey) {
					k, _ = c.Next()
				}
			}
		}

		for len(r.buf) < batchSize && k != nil {
			inRange, stopScan := r.checkBounds(k)
			if stopScan {
				r.eof = true
				return nil
			}
			if inRange {
				keyCopy := make([]byte, len(k))
				copy(keyCopy, k)
				r.buf = append(r.buf, keyCopy)
				r.lastKey = append(r.lastKey[:0], k...)
			}
			if r.desc {
				k, _ = c.Prev()
			} else {
				k, _ = c.Next()
			}
		}
		if k == nil {
			r.eof = true
		}
		return nil
	})
	engineMu.RUnlock()
	r.started = true

	if len(r.buf) == 0 {
		r.eof = true
		return nil, false
	}
	k := r.buf[0]
	r.pos = 1
	return k, true
}

func (s *DiskStore) streamByIndexInternal(
	bucketName string,
	bounded bool,
	expectedType byte,
	lowPrefix, highPrefix []byte,
	lInc, hInc bool,
	desc bool,
	cb func(key string) bool,
) bool {
	engineMu.RLock()
	if !engineOpen {
		engineMu.RUnlock()
		return false
	}
	numShards := TotalShards
	engineMu.RUnlock()

	idxBucketBytes := []byte(bucketName)
	readers := make([]*shardIndexReader, numShards)
	pq := &kWayIndexHeap{
		entries: make([]mergeHeapEntry, 0, numShards),
		desc:    desc,
	}

	for i := 0; i < numShards; i++ {
		readers[i] = &shardIndexReader{
			shardID:       i,
			bucketName:    idxBucketBytes,
			desc:          desc,
			bounded:       bounded,
			expectedType:  expectedType,
			lowPrefix:     lowPrefix,
			highPrefix:    highPrefix,
			lowInclusive:  lInc,
			highInclusive: hInc,
		}
		if k, hasKey := readers[i].nextKey(); hasKey {
			pq.entries = append(pq.entries, mergeHeapEntry{shardID: i, key: k})
		}
	}
	heap.Init(pq)

	for pq.Len() > 0 {
		best := heap.Pop(pq).(mergeHeapEntry)
		docID := decodeDocID(best.key)
		if docID != "" {
			if !cb(docID) {
				return true
			}
		}
		if nextK, hasMore := readers[best.shardID].nextKey(); hasMore {
			heap.Push(pq, mergeHeapEntry{shardID: best.shardID, key: nextK})
		}
	}

	return true
}

// StreamByIndex itera globalmente ordenado mediante un K-Way Merge con Heap (O(log K)) y lectura por lotes,
// evitando retener transacciones bbolt.View o bloqueos del motor mientras se ejecuta el callback.
func (s *DiskStore) StreamByIndex(field string, desc bool, cb func(key string) bool) bool {
	bucketName, ok := s.indexes.GetBucketName(field)
	if !ok {
		return false
	}
	return s.streamByIndexInternal(bucketName, false, 0, nil, nil, false, false, desc, cb)
}

// StreamByIndexRange itera globalmente ordenado en ASC o DESC buscando directamente los límites [low, high]
// en cada shard en O(log N) mediante K-Way Merge, permitiendo saltar OFFSET directamente sobre el índice.
func (s *DiskStore) StreamByIndexRange(field string, low, high any, lInc, hInc bool, desc bool, cb func(key string) bool) bool {
	bucketName, ok := s.indexes.GetBucketName(field)
	if !ok {
		return false
	}
	if low == nil && high == nil {
		return s.streamByIndexInternal(bucketName, false, 0, nil, nil, false, false, desc, cb)
	}

	var lowPrefix, highPrefix []byte
	var expectedType byte
	if low != nil {
		lowPrefix = encodeIndexPrefix(low)
		if lowPrefix == nil {
			return false
		}
		expectedType = lowPrefix[0]
	}
	if high != nil {
		highPrefix = encodeIndexPrefix(high)
		if highPrefix == nil {
			return false
		}
		if expectedType == 0 {
			expectedType = highPrefix[0]
		} else if expectedType != highPrefix[0] {
			return false
		}
	}
	if expectedType == 0 {
		return false
	}
	if lowPrefix != nil && highPrefix != nil {
		cmp := bytes.Compare(lowPrefix, highPrefix)
		if cmp > 0 || (cmp == 0 && (!lInc || !hInc)) {
			return true
		}
	}

	return s.streamByIndexInternal(bucketName, true, expectedType, lowPrefix, highPrefix, lInc, hInc, desc, cb)
}

// =========================================================
// MÉTODOS DE CONTROL DE ÍNDICES Y CATÁLOGO CON BACKFILL
// =========================================================

// backfillIndexBucketTx crea/reinicia el bucket de índice canónico (y su bucket auxiliar case-folded _idx_ci_)
// en una transacción bbolt y los puebla completamente desde los documentos actuales del shard.
func backfillIndexBucketTx(tx *bbolt.Tx, colName, field, bucketName string) error {
	colB, err := tx.CreateBucketIfNotExists([]byte(colName))
	if err != nil {
		return fmt.Errorf("failed to ensure collection bucket '%s': %w", colName, err)
	}

	idxBucketBytes := []byte(bucketName)
	if err := tx.DeleteBucket(idxBucketBytes); err != nil && !errors.Is(err, bbolt.ErrBucketNotFound) {
		return fmt.Errorf("failed to reset index bucket '%s': %w", bucketName, err)
	}
	idxB, err := tx.CreateBucket(idxBucketBytes)
	if err != nil {
		return fmt.Errorf("failed to create index bucket '%s': %w", bucketName, err)
	}

	var ciB *bbolt.Bucket
	if ciBucketName, hasCI := CIIndexBucketFromCanonical(bucketName); hasCI {
		ciBucketBytes := []byte(ciBucketName)
		if err := tx.DeleteBucket(ciBucketBytes); err != nil && !errors.Is(err, bbolt.ErrBucketNotFound) {
			return fmt.Errorf("failed to reset case-insensitive index bucket '%s': %w", ciBucketName, err)
		}
		ciB, err = tx.CreateBucket(ciBucketBytes)
		if err != nil {
			return fmt.Errorf("failed to create case-insensitive index bucket '%s': %w", ciBucketName, err)
		}
	}

	fieldsSlice := []string{field}
	c := colB.Cursor()
	for k, v := c.First(); k != nil; k, v = c.Next() {
		var rec ItemRecord
		if err := UnmarshalRecord(v, &rec); err != nil {
			return fmt.Errorf("failed to decode document '%s' during index backfill: %w", string(k), err)
		}
		docKey := string(k)
		vals := extractIndexedValuesWithID(docKey, rec.Value, fieldsSlice)
		if val, hasVal := vals[field]; hasVal {
			if idxKey := encodeIndexKey(val, docKey); len(idxKey) > 0 {
				if len(idxKey) > MaxBboltKeySize {
					return fmt.Errorf("%w: index key on field '%s' for doc '%s' exceeds %d bytes", ErrInvalidKey, field, docKey, MaxBboltKeySize)
				}
				if err := idxB.Put(idxKey, []byte{}); err != nil {
					return fmt.Errorf("failed to insert backfilled index key: %w", err)
				}
			}
			if ciB != nil {
				if ciKey, isStr := encodeCIIndexKey(val, docKey); isStr {
					if len(ciKey) > MaxBboltKeySize {
						return fmt.Errorf("%w: case-insensitive index key on field '%s' for doc '%s' exceeds %d bytes", ErrInvalidKey, field, docKey, MaxBboltKeySize)
					}
					if err := ciB.Put(ciKey, []byte{}); err != nil {
						return fmt.Errorf("failed to insert backfilled case-insensitive index key: %w", err)
					}
				}
			}
		}
	}
	return nil
}

// backfillCIIndexBucketTx crea/migra únicamente el bucket auxiliar case-folded (_idx_ci_) para discos
// o backups preexistentes que ya tenían el bucket canónico poblado.
func backfillCIIndexBucketTx(tx *bbolt.Tx, colName, field, ciBucketName string) error {
	colB, err := tx.CreateBucketIfNotExists([]byte(colName))
	if err != nil {
		return fmt.Errorf("failed to ensure collection bucket '%s': %w", colName, err)
	}
	ciBucketBytes := []byte(ciBucketName)
	if err := tx.DeleteBucket(ciBucketBytes); err != nil && !errors.Is(err, bbolt.ErrBucketNotFound) {
		return fmt.Errorf("failed to reset case-insensitive index bucket '%s': %w", ciBucketName, err)
	}
	ciB, err := tx.CreateBucket(ciBucketBytes)
	if err != nil {
		return fmt.Errorf("failed to create case-insensitive index bucket '%s': %w", ciBucketName, err)
	}

	fieldsSlice := []string{field}
	c := colB.Cursor()
	for k, v := c.First(); k != nil; k, v = c.Next() {
		var rec ItemRecord
		if err := UnmarshalRecord(v, &rec); err != nil {
			return fmt.Errorf("failed to decode document '%s' during CI index backfill: %w", string(k), err)
		}
		docKey := string(k)
		vals := extractIndexedValuesWithID(docKey, rec.Value, fieldsSlice)
		if val, hasVal := vals[field]; hasVal {
			if ciKey, isStr := encodeCIIndexKey(val, docKey); isStr {
				if len(ciKey) > MaxBboltKeySize {
					return fmt.Errorf("%w: case-insensitive index key on field '%s' for doc '%s' exceeds %d bytes", ErrInvalidKey, field, docKey, MaxBboltKeySize)
				}
				if err := ciB.Put(ciKey, []byte{}); err != nil {
					return fmt.Errorf("failed to insert backfilled case-insensitive index key: %w", err)
				}
			}
		}
	}
	return nil
}

// CreateIndex crea el bucket de índice en todos los shards, ejecuta backfill transaccional
// sobre todos los documentos existentes y actualiza _catalog antes de exponer el índice en RAM.
// Si algún shard k falla, revierte _catalog y el bucket creado en los shards 0..k-1.
func (s *DiskStore) CreateIndex(field string) error {
	if field == "" {
		return ErrInvalidIndexField
	}

	engineMu.Lock()
	defer engineMu.Unlock()

	if !engineOpen {
		return ErrEngineClosed
	}
	if writeFenced.Load() {
		return ErrWriteFenced
	}

	colName := string(s.collectionName)
	bucketName, alreadyTracked := s.indexes.GetBucketName(field)
	if !alreadyTracked || bucketName == "" {
		bucketName = FormatIndexBucketName(colName, field)
	}
	idxBucketBytes := []byte(bucketName)
	ciBucketName, hasCI := CIIndexBucketFromCanonical(bucketName)
	now := time.Now().UTC()

	prevCatalogByShard := make(map[int]*CollectionCatalogEntry, TotalShards)
	completedShards := make([]int, 0, TotalShards)

	rollbackCompleted := func() {
		for _, prevShard := range completedShards {
			prevCat := prevCatalogByShard[prevShard]
			_ = GlobalDBs[prevShard].Update(func(tx *bbolt.Tx) error {
				if !alreadyTracked {
					if err := tx.DeleteBucket(idxBucketBytes); err != nil && !errors.Is(err, bbolt.ErrBucketNotFound) {
						return err
					}
					if hasCI {
						if err := tx.DeleteBucket([]byte(ciBucketName)); err != nil && !errors.Is(err, bbolt.ErrBucketNotFound) {
							return err
						}
					}
				}
				if prevCat != nil {
					return saveCatalogEntryTx(tx, *prevCat)
				}
				return deleteCatalogEntryTx(tx, colName)
			})
		}
	}

	for i := 0; i < TotalShards; i++ {
		var prevSnapshot *CollectionCatalogEntry
		err := GlobalDBs[i].Update(func(tx *bbolt.Tx) error {
			// Capturar estado previo de _catalog para rollback limpio ante fallo en un shard posterior.
			origCat, err := loadCatalogEntryTx(tx, colName)
			if err != nil {
				return err
			}
			if origCat != nil {
				copied := *origCat
				copied.Indexes = append([]IndexCatalogEntry(nil), origCat.Indexes...)
				prevSnapshot = &copied
			}

			if err := backfillIndexBucketTx(tx, colName, field, bucketName); err != nil {
				return err
			}

			// Actualizar _catalog atómicamente en el mismo commit.
			catEntry := origCat
			if catEntry == nil {
				catEntry = &CollectionCatalogEntry{
					Name:      colName,
					CreatedAt: now,
				}
			}
			foundInCat := false
			for idx := range catEntry.Indexes {
				if catEntry.Indexes[idx].Field == field {
					catEntry.Indexes[idx].BucketName = bucketName
					foundInCat = true
					break
				}
			}
			if !foundInCat {
				catEntry.Indexes = append(catEntry.Indexes, IndexCatalogEntry{
					Field:      field,
					BucketName: bucketName,
				})
			}

			return saveCatalogEntryTx(tx, *catEntry)
		})
		if err != nil {
			rollbackCompleted()
			return fmt.Errorf("failed to create index '%s' on '%s' (shard %d): %w", field, colName, i, err)
		}
		prevCatalogByShard[i] = prevSnapshot
		completedShards = append(completedShards, i)
	}

	s.indexes.SetIndex(field, bucketName)
	return nil
}

// DeleteIndex elimina el índice secundario de la metadata RAM, de _catalog y de todos los shards físicos.
func (s *DiskStore) DeleteIndex(field string) error {
	if field == "" {
		return ErrInvalidIndexField
	}

	engineMu.Lock()
	defer engineMu.Unlock()

	if !engineOpen {
		return ErrEngineClosed
	}
	if writeFenced.Load() {
		return ErrWriteFenced
	}

	colName := string(s.collectionName)
	bucketName, tracked := s.indexes.GetBucketName(field)
	if !tracked || bucketName == "" {
		bucketName = FormatIndexBucketName(colName, field)
	}
	idxBucketBytes := []byte(bucketName)
	ciBucketName, hasCI := CIIndexBucketFromCanonical(bucketName)

	for i := 0; i < TotalShards; i++ {
		err := GlobalDBs[i].Update(func(tx *bbolt.Tx) error {
			if err := tx.DeleteBucket(idxBucketBytes); err != nil && !errors.Is(err, bbolt.ErrBucketNotFound) {
				return fmt.Errorf("failed to delete index bucket '%s': %w", bucketName, err)
			}
			if hasCI {
				if err := tx.DeleteBucket([]byte(ciBucketName)); err != nil && !errors.Is(err, bbolt.ErrBucketNotFound) {
					return fmt.Errorf("failed to delete case-insensitive index bucket '%s': %w", ciBucketName, err)
				}
			}

			catEntry, err := loadCatalogEntryTx(tx, colName)
			if err != nil {
				return err
			}
			if catEntry != nil {
				filtered := make([]IndexCatalogEntry, 0, len(catEntry.Indexes))
				for _, idx := range catEntry.Indexes {
					if idx.Field == field {
						if idx.BucketName != "" && idx.BucketName != bucketName {
							if err := tx.DeleteBucket([]byte(idx.BucketName)); err != nil && !errors.Is(err, bbolt.ErrBucketNotFound) {
								return err
							}
							if altCI, okAlt := CIIndexBucketFromCanonical(idx.BucketName); okAlt {
								if err := tx.DeleteBucket([]byte(altCI)); err != nil && !errors.Is(err, bbolt.ErrBucketNotFound) {
									return err
								}
							}
						}
						continue
					}
					filtered = append(filtered, idx)
				}
				catEntry.Indexes = filtered
				return saveCatalogEntryTx(tx, *catEntry)
			}
			return nil
		})
		if err != nil {
			return fmt.Errorf("failed to delete index '%s' on '%s' (shard %d): %w", field, colName, i, err)
		}
	}

	s.indexes.DeleteIndex(field)
	return nil
}

// DropIndex es un alias de DeleteIndex para conformidad total con contratos de almacenamiento.
func (s *DiskStore) DropIndex(field string) error {
	return s.DeleteIndex(field)
}

func (s *DiskStore) ListIndexes() []string {
	return s.indexes.ListIndexes()
}

func (s *DiskStore) HasIndex(field string) bool {
	return s.indexes.HasIndex(field)
}

func (s *DiskStore) GetDistinctValues(field string) ([]any, bool) {
	bucketName, ok := s.indexes.GetBucketName(field)
	if !ok {
		return nil, false
	}

	engineMu.RLock()
	defer engineMu.RUnlock()

	if !engineOpen {
		return nil, false
	}

	idxBucketName := []byte(bucketName)
	distinctByRaw := make(map[string]any)
	var mu sync.Mutex
	var wg sync.WaitGroup

	for i := 0; i < TotalShards; i++ {
		wg.Add(1)
		go func(shardID int) {
			defer wg.Done()
			localDistinct := make(map[string]any)
			_ = GlobalDBs[shardID].View(func(tx *bbolt.Tx) error {
				b := tx.Bucket(idxBucketName)
				if b == nil {
					return nil
				}
				c := b.Cursor()
				var lastPrefix []byte

				for k, _ := c.First(); k != nil; k, _ = c.Next() {
					if k[0] == idxTypeNull {
						continue
					}
					prefix := extractValueFromIndexKey(k)
					if lastPrefix != nil && bytes.Equal(prefix, lastPrefix) {
						continue
					}
					lastPrefix = append(lastPrefix[:0], prefix...)
					if val, decodedOk := decodeIndexValue(prefix); decodedOk && val != nil {
						localDistinct[string(prefix)] = val
					}
				}
				return nil
			})
			if len(localDistinct) > 0 {
				mu.Lock()
				for rawKey, v := range localDistinct {
					distinctByRaw[rawKey] = v
				}
				mu.Unlock()
			}
		}(i)
	}
	wg.Wait()

	results := make([]any, 0, len(distinctByRaw))
	for _, v := range distinctByRaw {
		results = append(results, v)
	}
	return results, true
}

func (s *DiskStore) GetGroupedCount(field string) (map[any]int, bool) {
	bucketName, ok := s.indexes.GetBucketName(field)
	if !ok {
		return nil, false
	}

	engineMu.RLock()
	defer engineMu.RUnlock()

	if !engineOpen {
		return nil, false
	}

	idxBucketName := []byte(bucketName)
	countsByRaw := make(map[string]int)
	valsByRaw := make(map[string]any)
	var mu sync.Mutex
	var wg sync.WaitGroup

	for i := 0; i < TotalShards; i++ {
		wg.Add(1)
		go func(shardID int) {
			defer wg.Done()
			localCounts := make(map[string]int)
			localVals := make(map[string]any)
			_ = GlobalDBs[shardID].View(func(tx *bbolt.Tx) error {
				b := tx.Bucket(idxBucketName)
				if b == nil {
					return nil
				}
				c := b.Cursor()
				var lastPrefix []byte
				var currentRawKey string
				var currentValid bool
				var currentCount int

				for k, _ := c.First(); k != nil; k, _ = c.Next() {
					prefix := extractValueFromIndexKey(k)
					if lastPrefix == nil || !bytes.Equal(prefix, lastPrefix) {
						if lastPrefix != nil && currentValid {
							localCounts[currentRawKey] += currentCount
						}
						lastPrefix = append(lastPrefix[:0], prefix...)
						val, ok := decodeIndexValue(prefix)
						currentValid = ok
						if ok {
							currentRawKey = string(prefix)
							localVals[currentRawKey] = val
						}
						currentCount = 1
					} else {
						currentCount++
					}
				}
				if lastPrefix != nil && currentValid {
					localCounts[currentRawKey] += currentCount
				}
				return nil
			})
			if len(localCounts) > 0 {
				mu.Lock()
				for rawK, count := range localCounts {
					countsByRaw[rawK] += count
					valsByRaw[rawK] = localVals[rawK]
				}
				mu.Unlock()
			}
		}(i)
	}
	wg.Wait()

	groupedMap := make(map[any]int, len(countsByRaw))
	for rawK, count := range countsByRaw {
		groupedMap[valsByRaw[rawK]] = count
	}
	return groupedMap, true
}

// =========================================================
// MÉTODOS DE CARDINALIDAD (PARA EL QUERY PLANNER)
// =========================================================

func (s *DiskStore) countByPrefix(bucketName string, prefix []byte) int {
	engineMu.RLock()
	defer engineMu.RUnlock()

	if !engineOpen {
		return 0
	}

	idxBucketName := []byte(bucketName)

	if TotalShards <= 8 {
		count := 0
		for shardID := 0; shardID < TotalShards; shardID++ {
			_ = GlobalDBs[shardID].View(func(tx *bbolt.Tx) error {
				b := tx.Bucket(idxBucketName)
				if b == nil {
					return nil
				}
				c := b.Cursor()
				for k, _ := c.Seek(prefix); k != nil && bytes.HasPrefix(k, prefix); k, _ = c.Next() {
					count++
				}
				return nil
			})
		}
		return count
	}

	count := 0
	var mu sync.Mutex
	var wg sync.WaitGroup

	for i := 0; i < TotalShards; i++ {
		wg.Add(1)
		go func(shardID int) {
			defer wg.Done()
			localCount := 0
			_ = GlobalDBs[shardID].View(func(tx *bbolt.Tx) error {
				b := tx.Bucket(idxBucketName)
				if b == nil {
					return nil
				}
				c := b.Cursor()
				for k, _ := c.Seek(prefix); k != nil && bytes.HasPrefix(k, prefix); k, _ = c.Next() {
					localCount++
				}
				return nil
			})
			mu.Lock()
			count += localCount
			mu.Unlock()
		}(i)
	}
	wg.Wait()
	return count
}

// IndexCount cuenta cuántos documentos coinciden con un valor exacto en el índice.
func (s *DiskStore) IndexCount(field string, value any) int {
	bucketName, ok := s.indexes.GetBucketName(field)
	if !ok {
		return 0
	}
	prefix := encodeIndexPrefix(value)
	if prefix == nil {
		return 0
	}
	return s.countByPrefix(bucketName, prefix)
}

// IndexPrefixCICount cuenta cuántos documentos string coinciden con un prefijo case-insensitive en _idx_ci_.
func (s *DiskStore) IndexPrefixCICount(field string, prefix string) int {
	if prefix == "" {
		return 0
	}
	bucketName, ok := s.indexes.GetBucketName(field)
	if !ok {
		return 0
	}
	ciBucket, hasCI := CIIndexBucketFromCanonical(bucketName)
	if !hasCI {
		return 0
	}
	rawPrefix := encodeStringPrefixRaw(CanonicalCaseFold(prefix))
	return s.countByPrefix(ciBucket, rawPrefix)
}

// IndexRangeCount cuenta cuántos documentos caen dentro de un rango del mismo tipo en el índice.
func (s *DiskStore) IndexRangeCount(field string, low, high any, lInc, hInc bool) int {
	bucketName, ok := s.indexes.GetBucketName(field)
	if !ok {
		return 0
	}

	var lowPrefix, highPrefix []byte
	var expectedType byte
	if low != nil {
		lowPrefix = encodeIndexPrefix(low)
		if lowPrefix == nil {
			return 0
		}
		expectedType = lowPrefix[0]
	}
	if high != nil {
		highPrefix = encodeIndexPrefix(high)
		if highPrefix == nil {
			return 0
		}
		if expectedType == 0 {
			expectedType = highPrefix[0]
		} else if expectedType != highPrefix[0] {
			return 0
		}
	}
	if expectedType == 0 {
		return 0
	}

	engineMu.RLock()
	defer engineMu.RUnlock()

	if !engineOpen {
		return 0
	}

	count := 0
	var mu sync.Mutex
	var wg sync.WaitGroup
	idxBucketName := []byte(bucketName)

	for i := 0; i < TotalShards; i++ {
		wg.Add(1)
		go func(shardID int) {
			defer wg.Done()
			localCount := 0

			_ = GlobalDBs[shardID].View(func(tx *bbolt.Tx) error {
				b := tx.Bucket(idxBucketName)
				if b == nil {
					return nil
				}
				c := b.Cursor()

				var k []byte
				if lowPrefix != nil {
					k, _ = c.Seek(lowPrefix)
				} else {
					k, _ = c.Seek([]byte{expectedType})
				}

				for ; k != nil; k, _ = c.Next() {
					if k[0] != expectedType {
						break
					}
					valBytes := extractValueFromIndexKey(k)

					if highPrefix != nil {
						cmp := bytes.Compare(valBytes, highPrefix)
						if cmp > 0 || (!hInc && cmp == 0) {
							break
						}
					}

					if lowPrefix != nil && !lInc && bytes.Equal(valBytes, lowPrefix) {
						continue
					}

					localCount++
				}
				return nil
			})

			mu.Lock()
			count += localCount
			mu.Unlock()
		}(i)
	}
	wg.Wait()
	return count
}
