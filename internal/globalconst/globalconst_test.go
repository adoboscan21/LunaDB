package globalconst

import (
	"strings"
	"testing"
)

func TestGlobalConstantsInvariants(t *testing.T) {
	// System collection MUST carry the reserved "_" prefix so RBAC wildcards never match it.
	if !strings.HasPrefix(SystemCollectionName, "_") {
		t.Fatalf("SystemCollectionName %q must start with '_'", SystemCollectionName)
	}
	if UserPrefix == "" || ID == "" || CREATED_AT == "" || UPDATED_AT == "" || BackupsDirName == "" {
		t.Fatalf("core document/system constants must be non-empty")
	}
	if PermissionRead == "" || PermissionWrite == "" || PermissionRead == PermissionWrite {
		t.Fatalf("permission constants must be distinct and non-empty")
	}
	if SortAsc != "asc" || SortDesc != "desc" {
		t.Fatalf("unexpected sort direction constants: asc=%q desc=%q", SortAsc, SortDesc)
	}

	// Verify all 11 comparison operators, 3 logical operators, and 5 aggregation functions are unique and non-empty.
	compOps := []string{
		OpEqual, OpNotEqual, OpGreaterThan, OpGreaterThanOrEqual,
		OpLessThan, OpLessThanOrEqual, OpLike, OpIn, OpBetween,
		OpIsNull, OpIsNotNull,
	}
	seenComp := make(map[string]struct{}, len(compOps))
	for _, op := range compOps {
		if op == "" {
			t.Fatalf("comparison operator cannot be empty")
		}
		if _, dup := seenComp[op]; dup {
			t.Fatalf("duplicate comparison operator %q", op)
		}
		seenComp[op] = struct{}{}
	}

	logicOps := []string{OpAnd, OpOr, OpNot}
	seenLogic := make(map[string]struct{}, len(logicOps))
	for _, op := range logicOps {
		if op == "" {
			t.Fatalf("logical operator cannot be empty")
		}
		if _, dup := seenLogic[op]; dup {
			t.Fatalf("duplicate logical operator %q", op)
		}
		seenLogic[op] = struct{}{}
	}

	aggFuncs := []string{AggCount, AggSum, AggAvg, AggMin, AggMax}
	seenAgg := make(map[string]struct{}, len(aggFuncs))
	for _, fn := range aggFuncs {
		if fn == "" {
			t.Fatalf("aggregation function cannot be empty")
		}
		if _, dup := seenAgg[fn]; dup {
			t.Fatalf("duplicate aggregation function %q", fn)
		}
		seenAgg[fn] = struct{}{}
	}
}
