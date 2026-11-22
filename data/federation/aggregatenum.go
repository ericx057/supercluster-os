package federation

import (
	"math"
	"math/big"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/result"
)

var decimalRE = regexp.MustCompile(`^-?\d+(\.\d+)?$`)

func isNull(c result.Column) bool { return c.Kind == result.KindNull || c.Value.IsNull }

// metricValue types a non-null column for a metric; decimal-looking text is AggDecimal.
func metricValue(c result.Column) AggValue {
	v := groupValue(c)
	if v.Kind == AggString && decimalRE.MatchString(v.Text) {
		v.Kind = AggDecimal
	}
	return v
}

func fmtFloat(f float64) string { return strconv.FormatFloat(f, 'g', -1, 64) }

type numClass int

const (
	numNone numClass = iota
	numInt
	numDecimal
	numFloat
)

// numAcc sums exactly (big.Rat) for int/decimal and with Neumaier compensation for float.
type numAcc struct {
	col      string
	exactSum big.Rat
	// floatTotal and compensation are the Neumaier running sum and its error term.
	floatTotal, compensation float64
	class                    numClass
	scale                    int
	count                    int64
}

func (a *numAcc) addFloat(x float64) {
	t := a.floatTotal + x
	if !math.IsInf(t, 0) && !math.IsNaN(t) {
		if math.Abs(a.floatTotal) >= math.Abs(x) {
			a.compensation += (a.floatTotal - t) + x
		} else {
			a.compensation += (x - t) + a.floatTotal
		}
	}
	a.floatTotal = t
}

func (a *numAcc) add(col result.Column) error {
	v := metricValue(col)
	switch v.Kind {
	case AggInt:
		a.exactSum.Add(&a.exactSum, new(big.Rat).SetInt64(col.Value.Int64Val))
		a.addFloat(float64(col.Value.Int64Val))
		a.class = max(a.class, numInt)
	case AggDecimal:
		r, ok := new(big.Rat).SetString(v.Text)
		if !ok {
			return core.New(core.INVALID_QUERY, "aggregate_not_numeric:"+a.col)
		}
		a.exactSum.Add(&a.exactSum, r)
		f, _ := r.Float64()
		a.addFloat(f)
		if i := strings.IndexByte(v.Text, '.'); i >= 0 {
			a.scale = max(a.scale, len(v.Text)-i-1)
		}
		a.class = max(a.class, numDecimal)
	case AggFloat:
		a.addFloat(col.Value.Float64Val)
		a.class = numFloat
	default:
		return core.New(core.INVALID_QUERY, "aggregate_not_numeric:"+a.col)
	}
	a.count++
	return nil
}

func (a *numAcc) floatSum() float64 {
	if math.IsInf(a.floatTotal, 0) || math.IsNaN(a.floatTotal) {
		return a.floatTotal
	}
	return a.floatTotal + a.compensation
}

func (a *numAcc) sum() AggValue {
	switch {
	case a.count == 0:
		return AggValue{Kind: AggNull}
	case a.class == numInt:
		return AggValue{Kind: AggInt, Text: a.exactSum.Num().String()}
	case a.class == numDecimal:
		return AggValue{Kind: AggDecimal, Text: a.exactSum.FloatString(a.scale)}
	}
	return AggValue{Kind: AggFloat, Text: fmtFloat(a.floatSum())}
}

func (a *numAcc) avg() AggValue {
	switch {
	case a.count == 0:
		return AggValue{Kind: AggNull}
	case a.class == numInt:
		f, _ := new(big.Rat).Quo(&a.exactSum, new(big.Rat).SetInt64(a.count)).Float64()
		return AggValue{Kind: AggFloat, Text: fmtFloat(f)}
	case a.class == numDecimal:
		q := new(big.Rat).Quo(&a.exactSum, new(big.Rat).SetInt64(a.count))
		return AggValue{Kind: AggDecimal, Text: q.FloatString(a.scale + avgExtraDecimalDigits)}
	}
	return AggValue{Kind: AggFloat, Text: fmtFloat(a.floatSum() / float64(a.count))}
}

// avgExtraDecimalDigits is the precision a decimal avg carries beyond its inputs' scale.
const avgExtraDecimalDigits = 6

// numKey ranks order non-finite values around the finite ones; NaN is greatest.
const (
	rankNegInf = -1
	rankFinite = 0
	rankPosInf = 1
	rankNaN    = 2
)

type numKey struct {
	rank int
	r    *big.Rat
}

func numKeyOf(v AggValue) numKey {
	if v.Kind == AggFloat {
		f, _ := strconv.ParseFloat(v.Text, 64)
		switch {
		case math.IsNaN(f):
			return numKey{rank: rankNaN}
		case math.IsInf(f, 1):
			return numKey{rank: rankPosInf}
		case math.IsInf(f, -1):
			return numKey{rank: rankNegInf}
		}
		return numKey{r: new(big.Rat).SetFloat64(f)}
	}
	r, _ := new(big.Rat).SetString(v.Text)
	if r == nil {
		r = new(big.Rat)
	}
	return numKey{r: r}
}

func (a numKey) cmp(b numKey) int {
	if a.rank != b.rank {
		if a.rank < b.rank {
			return -1
		}
		return 1
	}
	if a.rank != rankFinite {
		return 0
	}
	return a.r.Cmp(b.r)
}

func isNumeric(k AggKind) bool { return k == AggInt || k == AggFloat || k == AggDecimal }

// ordAcc tracks min or max per ordering class and resolves the class at the end.
// Decimal text is tracked both numerically and bytewise; the column decides which applies.
type ordAcc struct {
	col                                       string
	wantMax                                   bool
	nIntFloat, nDec, nStrNonDec, nTime, nBool int
	bestNum, bestStr, bestTime, bestBool      AggValue
	bestNumKey                                numKey
	bestTimeVal                               time.Time
	nStr                                      int
}

func (o *ordAcc) better(c int) bool {
	if o.wantMax {
		return c > 0
	}
	return c < 0
}

func (o *ordAcc) add(col result.Column) {
	v := metricValue(col)
	if isNumeric(v.Kind) {
		k := numKeyOf(v)
		if o.nIntFloat+o.nDec == 0 || o.better(k.cmp(o.bestNumKey)) {
			o.bestNum, o.bestNumKey = v, k
		}
		if v.Kind == AggDecimal {
			o.nDec++
		} else {
			o.nIntFloat++
		}
	}
	switch v.Kind {
	case AggDecimal, AggString:
		if v.Kind == AggString {
			o.nStrNonDec++
		}
		if o.nStr == 0 || o.better(strings.Compare(v.Text, o.bestStr.Text)) {
			o.bestStr = v
		}
		o.nStr++
	case AggTime:
		if o.nTime == 0 || o.better(col.Value.TimeVal.Compare(o.bestTimeVal)) {
			o.bestTime, o.bestTimeVal = v, col.Value.TimeVal
		}
		o.nTime++
	case AggBool:
		if o.nBool == 0 || o.better(cmpBool(v.Text == "true", o.bestBool.Text == "true")) {
			o.bestBool = v
		}
		o.nBool++
	}
}

func cmpBool(a, b bool) int {
	switch {
	case a == b:
		return 0
	case b:
		return -1
	}
	return 1
}

func (o *ordAcc) result() (AggValue, error) {
	numeric := o.nIntFloat + o.nDec
	other := o.nTime + o.nBool
	switch {
	case numeric+o.nStrNonDec+other == 0:
		return AggValue{Kind: AggNull}, nil
	case o.nStrNonDec > 0 && o.nIntFloat+other == 0:
		v := o.bestStr
		v.Kind = AggString
		return v, nil
	case o.nStrNonDec == 0 && o.nIntFloat+o.nDec > 0 && other == 0:
		return o.bestNum, nil
	case o.nStrNonDec+numeric == 0 && o.nTime > 0 && o.nBool == 0:
		return o.bestTime, nil
	case o.nStrNonDec+numeric == 0 && o.nBool > 0 && o.nTime == 0:
		return o.bestBool, nil
	}
	return AggValue{}, core.New(core.INVALID_QUERY, "aggregate_mixed_kinds:"+o.col)
}
