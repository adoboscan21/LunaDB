package cdc

import (
	"fmt"
	"log/slog"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"

	"lunadb/internal/storage"
	"lunadb/internal/store"
)

// Operation type constants emitted by Change Streams.
const (
	OpInsert         = "insert"
	OpUpdate         = "update"
	OpDelete         = "delete"
	OpCollectionDrop = "collection_drop"
)

// FullDocument payload modes for Change Streams.
const (
	FullDocDefault = "default"
	FullDocAlways  = "always"
	FullDocOmit    = "omit"
)

// UpdateDescription lists modified and removed fields for an "update" ChangeEvent.
type UpdateDescription struct {
	UpdatedFields map[string]any `bson:"updated_fields,omitempty" json:"updated_fields,omitempty"`
	RemovedFields []string       `bson:"removed_fields" json:"removed_fields"`
}

// ChangeEvent represents a typed Change Data Capture event emitted over L4 CmdWatch or Edge HTTP/2 /v1/watch.
type ChangeEvent struct {
	ID                string             `bson:"id" json:"id"`
	OperationType     string             `bson:"operation_type" json:"operation_type"`
	ClusterID         string             `bson:"cluster_id" json:"cluster_id"`
	Term              uint64             `bson:"term" json:"term"`
	LSN               uint64             `bson:"lsn" json:"lsn"`
	OpIdx             uint16             `bson:"-" json:"-"`
	Timestamp         string             `bson:"timestamp" json:"timestamp"`
	Collection        string             `bson:"collection" json:"collection"`
	DocumentKey       string             `bson:"document_key,omitempty" json:"document_key,omitempty"`
	FullDocument      map[string]any     `bson:"full_document,omitempty" json:"full_document,omitempty"`
	UpdateDescription *UpdateDescription `bson:"update_description,omitempty" json:"update_description,omitempty"`
}

// DecodeRecordEvents converts a physical ReplRecord into zero or more logical ChangeEvents
// with deterministic per-record opIdx coordinates. Returns an error if opIdx would overflow TailOpIdx.
func DecodeRecordEvents(
	clusterID string,
	rec store.ReplRecord,
	cm *store.CollectionManager,
	fullDocMode string,
) ([]ChangeEvent, error) {
	if len(rec.Ops) == 0 {
		return nil, nil
	}
	mode := strings.ToLower(strings.TrimSpace(fullDocMode))
	if mode == "" {
		mode = FullDocDefault
	}

	// Pass 1: harvest catalog creations (for historical colID -> colName resolution) and ReplOpCDCMeta tags.
	localColNames := make(map[uint32]string, 2)
	var cdcMetas map[string]store.CDCOpMeta

	for _, op := range rec.Ops {
		switch op.Kind {
		case store.ReplOpSet:
			if len(op.Key) > 2 && op.Key[0] == storage.NSMeta && op.Key[1] == storage.MetaCatalog {
				if rawBSON, err := storage.DecodeCheckedBytes(op.Value); err == nil {
					var meta store.CollectionMeta
					if bson.Unmarshal(rawBSON, &meta) == nil && meta.Name != "" {
						localColNames[meta.ID] = meta.Name
						if cm != nil {
							cm.RecordHistoricalCollection(meta.ID, meta.Name)
						}
					}
				}
			}
		case store.ReplOpCDCMeta:
			if len(op.Value) > 0 {
				var m store.CDCOpMeta
				if bson.Unmarshal(op.Value, &m) == nil {
					if cdcMetas == nil {
						cdcMetas = make(map[string]store.CDCOpMeta, 4)
					}
					cdcMetas[string(op.Key)] = m
				}
			}
		}
	}

	resolveCol := func(colID uint32) string {
		if name, ok := localColNames[colID]; ok && name != "" {
			return name
		}
		if cm != nil {
			return cm.CollectionNameByID(colID)
		}
		return ""
	}

	ts := time.Now().UTC()
	if rec.TimestampNano > 0 {
		ts = time.Unix(0, rec.TimestampNano).UTC()
	}
	tsStr := ts.Format("2006-01-02T15:04:05.000Z")

	var out []ChangeEvent
	var nextOpIdx uint16

	for _, op := range rec.Ops {
		switch op.Kind {
		case store.ReplOpSet:
			colID, docKey, ok := storage.DecodeDocKey(op.Key)
			if !ok {
				continue
			}
			colName := resolveCol(colID)
			if colName == "" || strings.HasPrefix(colName, "_") {
				continue
			}
			if nextOpIdx >= TailOpIdx {
				err := fmt.Errorf("cdc: LSN %d exceeded maximum op_idx capacity (%d)", rec.LSN, TailOpIdx)
				slog.Error("CDC record exceeded op_idx capacity", "lsn", rec.LSN, "term", rec.Term, "collection", colName, "limit", TailOpIdx)
				return out, err
			}
			opIdx := nextOpIdx
			nextOpIdx++

			opType := OpInsert
			var updDesc *UpdateDescription
			if meta, hasMeta := cdcMetas[string(op.Key)]; hasMeta && meta.IsUpdate {
				opType = OpUpdate
				removed := meta.RemovedFields
				if removed == nil {
					removed = []string{}
				}
				if len(meta.UpdatedFields) > 0 || len(removed) > 0 {
					updDesc = &UpdateDescription{
						UpdatedFields: normalizeBSONMapForJSON(meta.UpdatedFields),
						RemovedFields: removed,
					}
				}
			}

			var fullDoc map[string]any
			needFullDoc := mode == FullDocAlways ||
				(mode == FullDocDefault && (opType == OpInsert || updDesc == nil))
			if needFullDoc {
				if payload, _, _, decErr := storage.DecodeRecordEnvelopeView(op.Value); decErr == nil {
					var rawMap bson.M
					if bson.Unmarshal(payload, &rawMap) == nil {
						fullDoc = normalizeBSONMapForJSON(rawMap)
					}
				}
			}
			if mode == FullDocOmit {
				updDesc = nil
			}

			out = append(out, ChangeEvent{
				ID:                FormatResumeToken(clusterID, rec.Term, rec.LSN, opIdx),
				OperationType:     opType,
				ClusterID:         clusterID,
				Term:              rec.Term,
				LSN:               rec.LSN,
				OpIdx:             opIdx,
				Timestamp:         tsStr,
				Collection:        colName,
				DocumentKey:       docKey,
				FullDocument:      fullDoc,
				UpdateDescription: updDesc,
			})

		case store.ReplOpDelete:
			// Case A: Document deletion in NSData (0x01)
			if colID, docKey, ok := storage.DecodeDocKey(op.Key); ok {
				colName := resolveCol(colID)
				if colName == "" || strings.HasPrefix(colName, "_") {
					continue
				}
				if nextOpIdx >= TailOpIdx {
					err := fmt.Errorf("cdc: LSN %d exceeded maximum op_idx capacity (%d)", rec.LSN, TailOpIdx)
					slog.Error("CDC record exceeded op_idx capacity", "lsn", rec.LSN, "term", rec.Term, "collection", colName, "limit", TailOpIdx)
					return out, err
				}
				opIdx := nextOpIdx
				nextOpIdx++
				out = append(out, ChangeEvent{
					ID:            FormatResumeToken(clusterID, rec.Term, rec.LSN, opIdx),
					OperationType: OpDelete,
					ClusterID:     clusterID,
					Term:          rec.Term,
					LSN:           rec.LSN,
					OpIdx:         opIdx,
					Timestamp:     tsStr,
					Collection:    colName,
					DocumentKey:   docKey,
				})
				continue
			}

			// Case B: Collection drop ([0x04]['c'][colName])
			if len(op.Key) > 2 && op.Key[0] == storage.NSMeta && op.Key[1] == storage.MetaCatalog {
				colName := string(op.Key[2:])
				if colName == "" || strings.HasPrefix(colName, "_") {
					continue
				}
				if nextOpIdx >= TailOpIdx {
					err := fmt.Errorf("cdc: LSN %d exceeded maximum op_idx capacity (%d)", rec.LSN, TailOpIdx)
					slog.Error("CDC record exceeded op_idx capacity", "lsn", rec.LSN, "term", rec.Term, "collection", colName, "limit", TailOpIdx)
					return out, err
				}
				opIdx := nextOpIdx
				nextOpIdx++
				out = append(out, ChangeEvent{
					ID:            FormatResumeToken(clusterID, rec.Term, rec.LSN, opIdx),
					OperationType: OpCollectionDrop,
					ClusterID:     clusterID,
					Term:          rec.Term,
					LSN:           rec.LSN,
					OpIdx:         opIdx,
					Timestamp:     tsStr,
					Collection:    colName,
				})
			}
		}
	}

	return out, nil
}

func normalizeBSONMapForJSON(in map[string]any) map[string]any {
	if in == nil {
		return nil
	}
	out := make(map[string]any, len(in))
	for k, v := range in {
		out[k] = normalizeBSONValueForJSON(v)
	}
	return out
}

func normalizeBSONValueForJSON(v any) any {
	switch x := v.(type) {
	case bson.M:
		return normalizeBSONMapForJSON(x)
	case map[string]any:
		return normalizeBSONMapForJSON(x)
	case bson.D:
		m := make(map[string]any, len(x))
		for _, el := range x {
			m[el.Key] = normalizeBSONValueForJSON(el.Value)
		}
		return m
	case bson.A:
		arr := make([]any, len(x))
		for i := range x {
			arr[i] = normalizeBSONValueForJSON(x[i])
		}
		return arr
	case []any:
		arr := make([]any, len(x))
		for i := range x {
			arr[i] = normalizeBSONValueForJSON(x[i])
		}
		return arr
	case primitive.DateTime:
		return x.Time().UTC()
	case primitive.ObjectID:
		return x.Hex()
	default:
		return v
	}
}
