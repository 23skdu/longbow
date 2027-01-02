package types

import (
	"testing"

	"github.com/23skdu/longbow/internal/core"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func buildMockLazyMetadata(t *testing.T, data map[string]interface{}) *LazyMetadata {
	encoded, err := core.EncodeMetadata(data)
	require.NoError(t, err)
	return NewLazyMetadata(encoded)
}

// TestAndExpr_Evaluate runs the test and expr_evaluate operation.
func TestAndExpr_Evaluate(t *testing.T) {
	meta := buildMockLazyMetadata(t, map[string]interface{}{"status": "active", "age": int64(30)})

	expr := &AndExpr{
		Conditions: []FilterExpr{
			&EqExpr{Field: "status", Value: "active"},
			&GtExpr{Field: "age", Value: int64(20)},
		},
	}
	assert.True(t, expr.Evaluate(meta))

	exprFalse := &AndExpr{
		Conditions: []FilterExpr{
			&EqExpr{Field: "status", Value: "active"},
			&GtExpr{Field: "age", Value: int64(40)},
		},
	}
	assert.False(t, exprFalse.Evaluate(meta))

	exprEmpty := &AndExpr{}
	assert.True(t, exprEmpty.Evaluate(meta))
}

// TestOrExpr_Evaluate runs the test or expr_evaluate operation.
func TestOrExpr_Evaluate(t *testing.T) {
	meta := buildMockLazyMetadata(t, map[string]interface{}{"status": "active", "age": int64(30)})

	expr := &OrExpr{
		Conditions: []FilterExpr{
			&EqExpr{Field: "status", Value: "inactive"},
			&GtExpr{Field: "age", Value: int64(20)},
		},
	}
	assert.True(t, expr.Evaluate(meta))

	exprFalse := &OrExpr{
		Conditions: []FilterExpr{
			&EqExpr{Field: "status", Value: "inactive"},
			&GtExpr{Field: "age", Value: int64(40)},
		},
	}
	assert.False(t, exprFalse.Evaluate(meta))

	exprEmpty := &OrExpr{}
	assert.True(t, exprEmpty.Evaluate(meta))
}

// TestNotExpr_Evaluate runs the test not expr_evaluate operation.
func TestNotExpr_Evaluate(t *testing.T) {
	meta := buildMockLazyMetadata(t, map[string]interface{}{"status": "active"})

	expr := &NotExpr{
		Condition: &EqExpr{Field: "status", Value: "inactive"},
	}
	assert.True(t, expr.Evaluate(meta))

	exprFalse := &NotExpr{
		Condition: &EqExpr{Field: "status", Value: "active"},
	}
	assert.False(t, exprFalse.Evaluate(meta))
}

// TestEqExpr_Evaluate runs the test eq expr_evaluate operation.
func TestEqExpr_Evaluate(t *testing.T) {
	meta := buildMockLazyMetadata(t, map[string]interface{}{"status": "active"})

	expr := &EqExpr{Field: "status", Value: "active"}
	assert.True(t, expr.Evaluate(meta))

	exprFalse := &EqExpr{Field: "status", Value: "inactive"}
	assert.False(t, exprFalse.Evaluate(meta))

	exprMissing := &EqExpr{Field: "missing", Value: "active"}
	assert.False(t, exprMissing.Evaluate(meta))
}

// TestGtExpr_Evaluate runs the test gt expr_evaluate operation.
func TestGtExpr_Evaluate(t *testing.T) {
	meta := buildMockLazyMetadata(t, map[string]interface{}{
		"int64val":   int64(30),
		"float64val": float64(30.5),
	})

	assert.True(t, (&GtExpr{Field: "int64val", Value: int64(20)}).Evaluate(meta))
	assert.False(t, (&GtExpr{Field: "int64val", Value: int64(40)}).Evaluate(meta))
	assert.False(t, (&GtExpr{Field: "missing", Value: int64(20)}).Evaluate(meta))

	assert.True(t, (&GtExpr{Field: "float64val", Value: float64(20.5)}).Evaluate(meta))
}

// TestGeExpr_Evaluate runs the test ge expr_evaluate operation.
func TestGeExpr_Evaluate(t *testing.T) {
	meta := buildMockLazyMetadata(t, map[string]interface{}{"int64val": int64(30)})

	assert.True(t, (&GeExpr{Field: "int64val", Value: int64(30)}).Evaluate(meta))
	assert.True(t, (&GeExpr{Field: "int64val", Value: int64(20)}).Evaluate(meta))
	assert.False(t, (&GeExpr{Field: "int64val", Value: int64(40)}).Evaluate(meta))
	assert.False(t, (&GeExpr{Field: "missing", Value: int64(20)}).Evaluate(meta))
}

// TestLtExpr_Evaluate runs the test lt expr_evaluate operation.
func TestLtExpr_Evaluate(t *testing.T) {
	meta := buildMockLazyMetadata(t, map[string]interface{}{"int64val": int64(30)})

	assert.True(t, (&LtExpr{Field: "int64val", Value: int64(40)}).Evaluate(meta))
	assert.False(t, (&LtExpr{Field: "int64val", Value: int64(20)}).Evaluate(meta))
	assert.False(t, (&LtExpr{Field: "missing", Value: int64(40)}).Evaluate(meta))
}

// TestLeExpr_Evaluate runs the test le expr_evaluate operation.
func TestLeExpr_Evaluate(t *testing.T) {
	meta := buildMockLazyMetadata(t, map[string]interface{}{"int64val": int64(30)})

	assert.True(t, (&LeExpr{Field: "int64val", Value: int64(30)}).Evaluate(meta))
	assert.True(t, (&LeExpr{Field: "int64val", Value: int64(40)}).Evaluate(meta))
	assert.False(t, (&LeExpr{Field: "int64val", Value: int64(20)}).Evaluate(meta))
	assert.False(t, (&LeExpr{Field: "missing", Value: int64(40)}).Evaluate(meta))
}

// TestContainsExpr_Evaluate runs the test contains expr_evaluate operation.
func TestContainsExpr_Evaluate(t *testing.T) {
	meta := buildMockLazyMetadata(t, map[string]interface{}{"role": "admin_user", "age": int64(30)})

	assert.True(t, (&ContainsExpr{Field: "role", Value: "admin"}).Evaluate(meta))
	assert.False(t, (&ContainsExpr{Field: "role", Value: "guest"}).Evaluate(meta))
	assert.False(t, (&ContainsExpr{Field: "age", Value: "30"}).Evaluate(meta)) // not a string
	assert.False(t, (&ContainsExpr{Field: "missing", Value: "admin"}).Evaluate(meta))
}

// TestParseFilter runs the test parse filter operation.
func TestParseFilter(t *testing.T) {
	// Test empty
	assert.Nil(t, ParseFilter(map[string]interface{}{}))

	// Test $eq
	eqNode := map[string]interface{}{"$eq": map[string]interface{}{"status": "active"}}
	parsedEq := ParseFilter(eqNode)
	require.IsType(t, &EqExpr{}, parsedEq)
	assert.Equal(t, "status", parsedEq.(*EqExpr).Field)

	// Test $gt, $ge, $lt, $le
	assert.IsType(t, &GtExpr{}, ParseFilter(map[string]interface{}{"$gt": map[string]interface{}{"age": 20}}))
	assert.IsType(t, &GeExpr{}, ParseFilter(map[string]interface{}{"$ge": map[string]interface{}{"age": 20}}))
	assert.IsType(t, &LtExpr{}, ParseFilter(map[string]interface{}{"$lt": map[string]interface{}{"age": 20}}))
	assert.IsType(t, &LeExpr{}, ParseFilter(map[string]interface{}{"$le": map[string]interface{}{"age": 20}}))

	// Test $contains
	assert.IsType(t, &ContainsExpr{}, ParseFilter(map[string]interface{}{"$contains": map[string]interface{}{"role": "admin"}}))

	// Test $and
	andNode := map[string]interface{}{
		"$and": []interface{}{
			map[string]interface{}{"$eq": map[string]interface{}{"status": "active"}},
		},
	}
	parsedAnd := ParseFilter(andNode)
	require.IsType(t, &AndExpr{}, parsedAnd)
	assert.Len(t, parsedAnd.(*AndExpr).Conditions, 1)

	// Test $or
	orNode := map[string]interface{}{
		"$or": []interface{}{
			map[string]interface{}{"$eq": map[string]interface{}{"status": "active"}},
		},
	}
	parsedOr := ParseFilter(orNode)
	require.IsType(t, &OrExpr{}, parsedOr)
	assert.Len(t, parsedOr.(*OrExpr).Conditions, 1)

	// Test $not
	notNode := map[string]interface{}{
		"$not": map[string]interface{}{"$eq": map[string]interface{}{"status": "active"}},
	}
	parsedNot := ParseFilter(notNode)
	require.IsType(t, &NotExpr{}, parsedNot)
}

// TestFilterExpr_NewOps covers $ne/$in/$nin/$exists/$range parity with the
// flat Filter list (roadmap P1 filtered search). Evaluation flows through
// the bitmap path (GenerateFilterBitset -> Evaluate), so these must be exact.
func TestFilterExpr_NewOps(t *testing.T) {
	meta := buildMockLazyMetadata(t, map[string]interface{}{
		"status": "active",
		"age":    int64(30),
		"score":  float64(9.5),
	})

	assert.True(t, (&NeExpr{Field: "status", Value: "inactive"}).Evaluate(meta))
	assert.False(t, (&NeExpr{Field: "status", Value: "active"}).Evaluate(meta))
	assert.False(t, (&NeExpr{Field: "missing", Value: "x"}).Evaluate(meta))
	// Numeric type-flexible equality: int64 field vs float64 value.
	assert.False(t, (&NeExpr{Field: "age", Value: float64(30)}).Evaluate(meta))

	assert.True(t, (&InExpr{Field: "status", Values: []interface{}{"active", "pending"}}).Evaluate(meta))
	assert.False(t, (&InExpr{Field: "status", Values: []interface{}{"pending", "banned"}}).Evaluate(meta))
	assert.True(t, (&InExpr{Field: "age", Values: []interface{}{float64(30)}}).Evaluate(meta))
	assert.False(t, (&InExpr{Field: "missing", Values: []interface{}{"x"}}).Evaluate(meta))

	assert.True(t, (&NinExpr{Field: "status", Values: []interface{}{"pending"}}).Evaluate(meta))
	assert.False(t, (&NinExpr{Field: "status", Values: []interface{}{"pending", "active"}}).Evaluate(meta))
	assert.False(t, (&NinExpr{Field: "missing", Values: []interface{}{"x"}}).Evaluate(meta))

	assert.True(t, (&ExistsExpr{Field: "status", Want: true}).Evaluate(meta))
	assert.False(t, (&ExistsExpr{Field: "status", Want: false}).Evaluate(meta))
	assert.True(t, (&ExistsExpr{Field: "missing", Want: false}).Evaluate(meta))
	assert.False(t, (&ExistsExpr{Field: "missing", Want: true}).Evaluate(meta))

	assert.True(t, (&RangeExpr{Field: "age", Min: int64(18), Max: int64(65)}).Evaluate(meta))
	assert.True(t, (&RangeExpr{Field: "age", Min: int64(30), Max: int64(30)}).Evaluate(meta))
	assert.False(t, (&RangeExpr{Field: "age", Min: int64(31), Max: int64(65)}).Evaluate(meta))
	assert.False(t, (&RangeExpr{Field: "score", Min: float64(10), Max: float64(20)}).Evaluate(meta))
	assert.False(t, (&RangeExpr{Field: "missing", Min: int64(0), Max: int64(1)}).Evaluate(meta))

	// Parse round-trips.
	assert.IsType(t, &NeExpr{}, ParseFilter(map[string]interface{}{"$ne": map[string]interface{}{"status": "x"}}))
	assert.IsType(t, &InExpr{}, ParseFilter(map[string]interface{}{"$in": map[string]interface{}{"status": []interface{}{"a"}}}))
	assert.IsType(t, &NinExpr{}, ParseFilter(map[string]interface{}{"$nin": map[string]interface{}{"status": []interface{}{"a"}}}))
	assert.IsType(t, &ExistsExpr{}, ParseFilter(map[string]interface{}{"$exists": map[string]interface{}{"status": true}}))
	assert.IsType(t, &RangeExpr{}, ParseFilter(map[string]interface{}{"$range": map[string]interface{}{"age": []interface{}{float64(18), float64(65)}}}))
	// Malformed shapes parse to nil, not a half-built expr.
	assert.Nil(t, ParseFilter(map[string]interface{}{"$in": map[string]interface{}{"status": "active"}}))
	assert.Nil(t, ParseFilter(map[string]interface{}{"$range": map[string]interface{}{"age": []interface{}{float64(18)}}}))
}

// TestBQEncoder_Rest runs the test bq encoder_rest operation.
func TestBQEncoder_Rest(t *testing.T) {
	encoder := NewBQEncoder(128)
	require.NotNil(t, encoder)

	// CodeSize
	assert.Equal(t, 2, encoder.CodeSize())

	// HammingDistanceBatch
	q := []uint64{0, 0}
	codes := [][]uint64{{0, 0}, {1, 1}}
	dists := make([]int, 2)
	encoder.HammingDistanceBatch(q, codes, dists)
	assert.Equal(t, int(0), dists[0])
	assert.Greater(t, dists[1], int(0))

	// ScoreToFloat32 / Float32ToHamming
	score := encoder.ScoreToFloat32(10)
	assert.Greater(t, score, float32(0.0))

	dist := encoder.Float32ToHamming(score)
	assert.Equal(t, int(10), dist)

	// Decode
	encoded := []uint64{0, 0}
	decoded := encoder.Decode(encoded)
	assert.Len(t, decoded, 128)
	assert.Equal(t, float32(-1.0), decoded[0])
}
