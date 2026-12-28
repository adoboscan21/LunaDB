package handler

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"runtime"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/bson"

	"lunadb/internal/globalconst"
	"lunadb/internal/protocol"
	"lunadb/internal/store"
)

// RollupQueryRequest configures post-filtering, HAVING, ordering, pagination, and causal reads over NSRollup (0x08).
type RollupQueryRequest struct {
	Filter         map[string]any  `bson:"filter,omitempty" json:"filter,omitempty"`
	Having         map[string]any  `bson:"having,omitempty" json:"having,omitempty"`
	OrderBy        []OrderByClause `bson:"order_by,omitempty" json:"order_by,omitempty"`
	Limit          *int            `bson:"limit,omitempty" json:"limit,omitempty"`
	Offset         int             `bson:"offset,omitempty" json:"offset,omitempty"`
	MinLSN         uint64          `bson:"min_lsn,omitempty" json:"min_lsn,omitempty"`
	ReadPreference string          `bson:"read_preference,omitempty" json:"read_preference,omitempty"`
}

func (h *ConnectionHandler) HandleRollupCreate(r io.Reader, conn net.Conn) {
	colName, specBytes, err := protocol.ReadRollupCreateCommand(r)
	if err != nil {
		recordWireError(r, err)
		h.writeResponse(conn, protocol.StatusBadCommand, "Invalid ROLLUP_CREATE command format", nil)
		return
	}
	if err := ValidateUserCollectionName(colName); err != nil {
		h.writeResponse(conn, protocol.StatusBadRequest, err.Error(), nil)
		return
	}
	if !h.hasPermission(colName, globalconst.PermissionWrite) {
		h.writeResponse(conn, protocol.StatusUnauthorized, fmt.Sprintf("UNAUTHORIZED: You do not have write permission for collection '%s'", colName), nil)
		return
	}
	if eng := store.GetEngine(); eng != nil {
		if wErr := eng.CheckWritable(); wErr != nil {
			h.writeMappedStoreError(conn, protocol.StatusError, fmt.Sprintf("ERROR: %v", wErr), wErr)
			return
		}
	}
	var spec store.RollupSpec
	if err := bson.Unmarshal(specBytes, &spec); err != nil {
		h.writeResponse(conn, protocol.StatusBadRequest, fmt.Sprintf("Invalid rollup spec BSON: %v", err), nil)
		return
	}
	if err := validateFilterRegexes(spec.PartialFilter); err != nil {
		h.writeResponse(conn, protocol.StatusBadRequest, err.Error(), nil)
		return
	}
	colStore, exists := h.CollectionManager.GetCollectionIfExists(colName)
	if !exists {
		h.writeResponse(conn, protocol.StatusNotFound, fmt.Sprintf("NOT FOUND: Collection '%s' does not exist", colName), nil)
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	created, cErr := colStore.CreateRollup(ctx, spec)
	if cErr != nil {
		status := protocol.StatusError
		if errors.Is(cErr, store.ErrInvalidIndexField) {
			status = protocol.StatusBadRequest
		}
		h.writeMappedStoreError(conn, status, fmt.Sprintf("ERROR: Failed to create rollup: %v", cErr), cErr)
		return
	}
	outBytes, mErr := bson.Marshal(created)
	if mErr != nil {
		h.writeResponse(conn, protocol.StatusError, "Failed to marshal rollup spec", nil)
		return
	}
	h.writeResponse(conn, protocol.StatusOk, fmt.Sprintf("OK: Rollup '%s' created on collection '%s'", created.Name, colName), outBytes)
}

func (h *ConnectionHandler) handleRollupList(r io.Reader, conn net.Conn) {
	colName, err := protocol.ReadRollupListCommand(r)
	if err != nil {
		recordWireError(r, err)
		h.writeResponse(conn, protocol.StatusBadCommand, "Invalid ROLLUP_LIST command format", nil)
		return
	}
	if err := ValidateUserCollectionName(colName); err != nil {
		h.writeResponse(conn, protocol.StatusBadRequest, err.Error(), nil)
		return
	}
	if !h.hasPermission(colName, globalconst.PermissionRead) {
		h.writeResponse(conn, protocol.StatusUnauthorized, fmt.Sprintf("UNAUTHORIZED: You do not have read permission for collection '%s'", colName), nil)
		return
	}
	colStore, exists := h.CollectionManager.GetCollectionIfExists(colName)
	if !exists {
		h.writeResponse(conn, protocol.StatusNotFound, fmt.Sprintf("NOT FOUND: Collection '%s' does not exist", colName), nil)
		return
	}
	rollups := colStore.ListRollups()
	if rollups == nil {
		rollups = []store.RollupSpec{}
	}
	outBytes, err := bson.Marshal(bson.M{"rollups": rollups})
	if err != nil {
		h.writeResponse(conn, protocol.StatusError, "Failed to marshal rollup list", nil)
		return
	}
	h.writeResponse(conn, protocol.StatusOk, "OK", outBytes)
}

func (h *ConnectionHandler) HandleRollupDelete(r io.Reader, conn net.Conn) {
	colName, rollupName, err := protocol.ReadRollupDeleteCommand(r)
	if err != nil {
		recordWireError(r, err)
		h.writeResponse(conn, protocol.StatusBadCommand, "Invalid ROLLUP_DELETE command format", nil)
		return
	}
	if err := ValidateUserCollectionName(colName); err != nil {
		h.writeResponse(conn, protocol.StatusBadRequest, err.Error(), nil)
		return
	}
	if strings.TrimSpace(rollupName) == "" {
		h.writeResponse(conn, protocol.StatusBadRequest, "BAD REQUEST: rollup name cannot be empty", nil)
		return
	}
	if !h.hasPermission(colName, globalconst.PermissionWrite) {
		h.writeResponse(conn, protocol.StatusUnauthorized, fmt.Sprintf("UNAUTHORIZED: You do not have write permission for collection '%s'", colName), nil)
		return
	}
	if eng := store.GetEngine(); eng != nil {
		if wErr := eng.CheckWritable(); wErr != nil {
			h.writeMappedStoreError(conn, protocol.StatusError, fmt.Sprintf("ERROR: %v", wErr), wErr)
			return
		}
	}
	colStore, exists := h.CollectionManager.GetCollectionIfExists(colName)
	if !exists {
		h.writeResponse(conn, protocol.StatusNotFound, fmt.Sprintf("NOT FOUND: Collection '%s' does not exist", colName), nil)
		return
	}
	if err := colStore.DeleteRollup(rollupName); err != nil {
		h.writeMappedStoreError(conn, protocol.StatusError, fmt.Sprintf("ERROR: Failed to delete rollup: %v", err), err)
		return
	}
	h.writeResponse(conn, protocol.StatusOk, fmt.Sprintf("OK: Rollup '%s' deleted from collection '%s'", rollupName, colName), nil)
}

func (h *ConnectionHandler) handleRollupQuery(r io.Reader, conn net.Conn) {
	colName, rollupName, qBytes, err := protocol.ReadRollupQueryCommand(r)
	if err != nil {
		recordWireError(r, err)
		h.writeResponse(conn, protocol.StatusBadCommand, "Invalid ROLLUP_QUERY command format", nil)
		return
	}
	if err := ValidateUserCollectionName(colName); err != nil {
		h.writeResponse(conn, protocol.StatusBadRequest, err.Error(), nil)
		return
	}
	if strings.TrimSpace(rollupName) == "" {
		h.writeResponse(conn, protocol.StatusBadRequest, "BAD REQUEST: rollup name cannot be empty", nil)
		return
	}
	if !h.hasPermission(colName, globalconst.PermissionRead) {
		h.writeResponse(conn, protocol.StatusUnauthorized, fmt.Sprintf("UNAUTHORIZED: You do not have read permission for collection '%s'", colName), nil)
		return
	}
	var req RollupQueryRequest
	if len(qBytes) > 0 {
		if err := bson.Unmarshal(qBytes, &req); err != nil {
			h.writeResponse(conn, protocol.StatusBadRequest, fmt.Sprintf("Invalid rollup query BSON: %v", err), nil)
			return
		}
	}
	if err := validateReadPreference(req.ReadPreference); err != nil {
		h.writeResponse(conn, protocol.StatusBadRequest, err.Error(), nil)
		return
	}
	if req.Offset < 0 || (req.Limit != nil && *req.Limit < 0) {
		h.writeResponse(conn, protocol.StatusBadRequest, "BAD REQUEST: offset and limit must be non-negative", nil)
		return
	}
	for _, ob := range req.OrderBy {
		if strings.TrimSpace(ob.Field) == "" {
			h.writeResponse(conn, protocol.StatusBadRequest, "BAD REQUEST: order_by field cannot be empty", nil)
			return
		}
		dir := strings.ToLower(strings.TrimSpace(ob.Direction))
		if dir != "" && dir != globalconst.SortAsc && dir != globalconst.SortDesc {
			h.writeResponse(conn, protocol.StatusBadRequest, fmt.Sprintf("BAD REQUEST: invalid sort direction '%s'", ob.Direction), nil)
			return
		}
	}
	if err := validateFilterRegexes(req.Filter); err != nil {
		h.writeResponse(conn, protocol.StatusBadRequest, err.Error(), nil)
		return
	}
	if err := validateFilterRegexes(req.Having); err != nil {
		h.writeResponse(conn, protocol.StatusBadRequest, err.Error(), nil)
		return
	}
	budget := newQueryBudget(context.Background(), &Query{OrderBy: req.OrderBy, Limit: req.Limit, Offset: req.Offset})
	defer budget.Close()

	if req.MinLSN > 0 {
		if eng := store.GetEngine(); eng != nil {
			if !eng.WaitForLSN(budget.ctx, req.MinLSN, 40*time.Millisecond) {
				h.writeMappedStoreError(conn, protocol.StatusError, fmt.Sprintf("ERROR: %v", store.ErrReplicaLagExceeded), store.ErrReplicaLagExceeded)
				return
			}
			if rErr := eng.CheckReadable(); rErr != nil {
				h.writeMappedStoreError(conn, protocol.StatusError, fmt.Sprintf("ERROR: %v", rErr), rErr)
				return
			}
			if eng.IsReplica() && !h.CollectionManager.CollectionExists(colName) {
				_ = h.CollectionManager.InitializeFromDisk()
			}
		}
	}
	colStore, exists := h.CollectionManager.GetCollectionIfExists(colName)
	if !exists {
		h.writeResponse(conn, protocol.StatusNotFound, fmt.Sprintf("NOT FOUND: Collection '%s' does not exist", colName), nil)
		return
	}
	rows, _, qErr := colStore.QueryRollup(budget.ctx, rollupName)
	if qErr != nil && req.MinLSN > 0 && errors.Is(qErr, store.ErrKeyNotFound) {
		if eng := store.GetEngine(); eng != nil && eng.IsReplica() {
			_ = h.CollectionManager.InitializeFromDisk()
			if cs, ok := h.CollectionManager.GetCollectionIfExists(colName); ok {
				colStore = cs
				rows, _, qErr = colStore.QueryRollup(budget.ctx, rollupName)
			}
		}
	}
	if qErr != nil {
		if errors.Is(qErr, context.DeadlineExceeded) || errors.Is(qErr, context.Canceled) {
			h.writeMappedStoreError(conn, protocol.StatusError, fmt.Sprintf("ERROR: %v", store.ErrTimeout), store.ErrTimeout)
			return
		}
		status := protocol.StatusError
		if errors.Is(qErr, store.ErrKeyNotFound) {
			status = protocol.StatusNotFound
		}
		h.writeMappedStoreError(conn, status, fmt.Sprintf("ERROR: %v", qErr), qErr)
		return
	}
	for i, row := range rows {
		if i&255 == 0 {
			if cErr := budget.CheckCtx(); cErr != nil {
				h.writeMappedStoreError(conn, protocol.StatusError, fmt.Sprintf("ERROR: %v", cErr), cErr)
				return
			}
			if i > 0 {
				runtime.Gosched()
			}
		}
		if mErr := budget.AddMem(int64(64 + len(row)*48)); mErr != nil {
			h.writeMappedStoreError(conn, protocol.StatusError, fmt.Sprintf("ERROR: %v", mErr), mErr)
			return
		}
	}

	if len(req.Filter) > 0 {
		filterEval := h.compileFilter(req.Filter)
		filtered := make([]bson.M, 0, len(rows))
		for i, row := range rows {
			if i&255 == 0 {
				if cErr := budget.CheckCtx(); cErr != nil {
					h.writeMappedStoreError(conn, protocol.StatusError, fmt.Sprintf("ERROR: %v", cErr), cErr)
					return
				}
				if i > 0 {
					runtime.Gosched()
				}
			}
			okF, fErr := evalHavingOnRow(filterEval, row)
			if fErr != nil {
				h.writeResponse(conn, protocol.StatusError, "Failed to filter rollup rows", nil)
				return
			}
			if okF {
				filtered = append(filtered, row)
			}
		}
		rows = filtered
	}
	if len(req.Having) > 0 {
		havingEval := h.compileFilter(req.Having)
		filtered := make([]bson.M, 0, len(rows))
		for i, row := range rows {
			if i&255 == 0 {
				if cErr := budget.CheckCtx(); cErr != nil {
					h.writeMappedStoreError(conn, protocol.StatusError, fmt.Sprintf("ERROR: %v", cErr), cErr)
					return
				}
				if i > 0 {
					runtime.Gosched()
				}
			}
			okH, hErr := evalHavingOnRow(havingEval, row)
			if hErr != nil {
				h.writeResponse(conn, protocol.StatusError, "Failed to evaluate rollup having", nil)
				return
			}
			if okH {
				filtered = append(filtered, row)
			}
		}
		rows = filtered
	}
	postQ := &Query{OrderBy: req.OrderBy, Limit: req.Limit, Offset: req.Offset}
	rows = applyAggregatedPostProcessing(rows, postQ)
	outBytes, mErr := bson.Marshal(bson.M{"results": rows})
	if mErr != nil {
		h.writeResponse(conn, protocol.StatusError, "Failed to marshal rollup query results", nil)
		return
	}
	h.writeResponse(conn, protocol.StatusOk, "OK", outBytes)
}

func extractRollupResidualFilter(queryFilter, partialFilter map[string]any) (map[string]any, bool) {
	if len(queryFilter) == 0 {
		if len(partialFilter) == 0 {
			return nil, true
		}
		return nil, false
	}
	if len(partialFilter) > 0 && !filterImpliesPartial(queryFilter, partialFilter) {
		return nil, false
	}
	if len(partialFilter) == 0 {
		return queryFilter, true
	}
	qLeaves, okQ := flattenAndLeaves(queryFilter)
	pLeaves, okP := flattenAndLeaves(partialFilter)
	if !okQ || !okP {
		return nil, false
	}
	var rem []map[string]any
	for _, ql := range qLeaves {
		matchedPartial := false
		qf, fOk := ql["field"].(string)
		qo, oOk := ql["op"].(string)
		if fOk && oOk {
			if leafListContainsExact(pLeaves, qf, qo, ql["value"]) {
				matchedPartial = true
			}
		}
		if !matchedPartial {
			rem = append(rem, ql)
		}
	}
	return rebuildResidualFilter(rem), true
}

func (h *ConnectionHandler) matchReadyRollupForQuery(
	colStore store.DataStore,
	query *Query,
) (spec store.RollupSpec, aliasMap map[string]string, residual map[string]any, ok bool) {
	if len(query.Lookups) > 0 || len(query.Projection) > 0 || query.Distinct != "" || query.Count ||
		query.Search != nil || query.VectorSearch != nil ||
		(len(query.GroupBy) == 0 && len(query.Aggregations) == 0) {
		return store.RollupSpec{}, nil, nil, false
	}
	if len(colStore.TTLFields()) > 0 {
		return store.RollupSpec{}, nil, nil, false
	}
	if h != nil && h.hasDirtyTxCollection(colStore.CollectionName()) {
		return store.RollupSpec{}, nil, nil, false
	}

	rollups := colStore.ListRollups()
	if len(rollups) == 0 {
		return store.RollupSpec{}, nil, nil, false
	}

	qGrpSet := make(map[string]struct{}, len(query.GroupBy))
	for _, g := range query.GroupBy {
		qGrpSet[g] = struct{}{}
	}

	for _, r := range rollups {
		if len(r.GroupBy) != len(qGrpSet) {
			continue
		}
		grpMatch := true
		for _, rg := range r.GroupBy {
			if _, exists := qGrpSet[rg]; !exists {
				grpMatch = false
				break
			}
		}
		if !grpMatch {
			continue
		}
		res, okRes := extractRollupResidualFilter(query.Filter, r.PartialFilter)
		if !okRes {
			continue
		}
		if len(res) > 0 {
			resFields, okF := extractFilterLeafFields(res)
			if !okF {
				continue
			}
			allInGrp := true
			for _, rf := range resFields {
				if _, inG := qGrpSet[rf]; !inG {
					allInGrp = false
					break
				}
			}
			if !allInGrp {
				continue
			}
		}
		am := make(map[string]string, len(query.Aggregations))
		allCovered := true
		for qAlias, qAgg := range query.Aggregations {
			foundMetric := false
			for _, rm := range r.Metrics {
				if rm.Func == qAgg.Func && rm.Field == qAgg.Field {
					am[qAlias] = rm.Alias
					foundMetric = true
					break
				}
			}
			if !foundMetric {
				allCovered = false
				break
			}
		}
		if !allCovered {
			continue
		}
		return r, am, res, true
	}
	return store.RollupSpec{}, nil, nil, false
}

func (h *ConnectionHandler) executeRollupRewrite(
	budget *queryBudget,
	colStore store.DataStore,
	query *Query,
	rSpec store.RollupSpec,
	aliasMap map[string]string,
	residual map[string]any,
) ([]bson.M, error) {
	rawRows, _, err := colStore.QueryRollup(budget.ctx, rSpec.Name)
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
			return nil, fmt.Errorf("%w: %v", store.ErrTimeout, err)
		}
		return nil, err
	}
	var resEval func(bson.Raw) bool
	if len(residual) > 0 {
		resEval = h.compileFilter(residual)
	}
	var havingEval func(bson.Raw) bool
	if len(query.Having) > 0 {
		havingEval = h.compileFilter(query.Having)
	}
	out := make([]bson.M, 0, len(rawRows))
	for _, rRow := range rawRows {
		if err := budget.CheckCtx(); err != nil {
			return nil, err
		}
		if resEval != nil {
			okR, rErr := evalHavingOnRow(resEval, rRow)
			if rErr != nil {
				return nil, rErr
			}
			if !okR {
				continue
			}
		}
		proj := make(bson.M, len(query.GroupBy)+len(aliasMap))
		for _, gf := range query.GroupBy {
			if v, ok := getNestedValue(rRow, gf); ok {
				setNestedValue(proj, gf, v)
			}
		}
		for qAlias, rAlias := range aliasMap {
			proj[qAlias] = rRow[rAlias]
		}
		okH, hErr := evalHavingOnRow(havingEval, proj)
		if hErr != nil {
			return nil, hErr
		}
		if okH {
			if mErr := budget.AddMem(int64(64 + len(proj)*48)); mErr != nil {
				return nil, mErr
			}
			out = append(out, proj)
		}
	}
	return applyAggregatedPostProcessing(out, query), nil
}
