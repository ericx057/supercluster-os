package result

import (
	"context"
	"encoding/binary"
	"math"
	"sort"
	"strings"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"golang.org/x/text/unicode/norm"
)

const (
	MaskPatternSSN        = "ssn"
	MaskPatternCreditCard = "credit_card"
	MaskPatternEmail      = "email"
)

const (
	genericMask    = "***"
	creditCardMask = "****"

	maskedSuffixRunes    = 4
	fixedWidthValueBytes = 8
)

// Kind tags keep int64(0), bool(false) and time.Time{} from hashing alike.
const (
	kindTagString  byte = 's'
	kindTagBytes   byte = 'b'
	kindTagInt64   byte = 'i'
	kindTagFloat64 byte = 'f'
	kindTagBool    byte = 'B'
	kindTagTime    byte = 't'
	kindTagNull    byte = '0'
)

// Summarisers must not see schema identifiers, so the column name is not passed.
type Summariser interface {
	Summarise(ctx context.Context, tenant string, in []byte) ([]byte, error)
}

type ColumnRedactor struct {
	keyring    Keyring
	summariser Summariser
}

// The summariser is needed only when a rule selects ActionSummarise.
func NewColumnRedactor(keyring Keyring, summariser Summariser) *ColumnRedactor {
	return &ColumnRedactor{keyring: keyring, summariser: summariser}
}

func (r *ColumnRedactor) Name() string { return StageNameRedactor }

func (r *ColumnRedactor) Apply(ctx context.Context, in []Row, meta PolicyMeta) ([]Row, StageStats, error) {
	if err := ctx.Err(); err != nil {
		return nil, StageStats{}, err
	}

	rules, err := buildRuleIndex(meta.Rules)
	if err != nil {
		return nil, StageStats{}, err
	}
	out := make([]Row, len(in))
	touched := make(map[string]struct{})
	var bytesProcessed int64

	for i, row := range in {
		newCols := make([]Column, 0, len(row.Columns))
		for _, col := range row.Columns {
			bytesProcessed += columnByteSize(col)
			rule, ok := rules[normalizeColumnName(col.Name)]
			if !ok || rule.Action == ActionNone {
				newCols = append(newCols, col)
				continue
			}
			next, keep, err := r.applyRule(ctx, meta.Tenant, col, rule)
			if err != nil {
				return nil, StageStats{}, err
			}
			touched[col.Name] = struct{}{}
			if keep {
				newCols = append(newCols, next)
			}
		}
		out[i] = Row{Columns: newCols}
	}

	return out, StageStats{
		ColumnsRedacted: sortedColumnNames(touched),
		BytesProcessed:  bytesProcessed,
	}, nil
}

// Null columns pass through hash and summarise unchanged.
func (r *ColumnRedactor) applyRule(ctx context.Context, tenant string, col Column, rule RedactionRule) (Column, bool, error) {
	switch rule.Action {
	case ActionHash:
		if col.Value.IsNull {
			return Column{Name: col.Name, Kind: KindNull, Value: Value{IsNull: true}}, true, nil
		}
		if r.keyring == nil {
			return Column{}, false, core.New(core.INTERNAL_ERROR, "redaction_key_missing")
		}
		hashed, err := r.keyring.Hash(tenant, canonicalValueBytes(col))
		if err != nil {
			return Column{}, false, err
		}
		return Column{Name: col.Name, Kind: KindString, Value: Value{StringVal: hashed}}, true, nil
	case ActionMask:
		masked := applyMask(stringForMask(col), rule.MaskPattern)
		return Column{Name: col.Name, Kind: KindString, Value: Value{StringVal: masked}}, true, nil
	case ActionNull:
		return Column{Name: col.Name, Kind: KindNull, Value: Value{IsNull: true}}, true, nil
	case ActionSummarise:
		if r.summariser == nil {
			return Column{}, false, core.New(core.INTERNAL_ERROR, "redaction_summariser_missing")
		}
		if col.Value.IsNull {
			return Column{Name: col.Name, Kind: KindNull, Value: Value{IsNull: true}}, true, nil
		}
		// Summarisers see raw text; kind tags are for ActionHash only.
		replaced, err := r.summariser.Summarise(ctx, tenant, summariserPayload(col))
		if err != nil {
			return Column{}, false, core.New(core.INTERNAL_ERROR, "redaction_summarise_failed")
		}
		return Column{Name: col.Name, Kind: KindString, Value: Value{StringVal: string(replaced)}}, true, nil
	case ActionDrop:
		return Column{}, false, nil
	case ActionScrubText:
		// The scrubber stage, which runs next, owns this action.
		return col, true, nil
	default:
		return Column{}, false, core.New(core.INVALID_QUERY, "redaction_action_unknown")
	}
}

// Case and Unicode normalization variants must not bypass a rule lookup.
func normalizeColumnName(s string) string {
	return strings.ToLower(norm.NFC.String(s))
}

// Hiding and dropping use it so no case or normalization variant slips through.
func SameColumn(a, b string) bool {
	return strings.EqualFold(norm.NFC.String(a), norm.NFC.String(b))
}

// Duplicate normalized names are INVALID_QUERY rather than one rule shadowing another.
func buildRuleIndex(rules []RedactionRule) (map[string]RedactionRule, error) {
	idx := make(map[string]RedactionRule, len(rules))
	for _, rule := range rules {
		key := normalizeColumnName(rule.Column)
		if _, dup := idx[key]; dup {
			return nil, core.New(core.INVALID_QUERY, "redaction_rule_duplicate_column")
		}
		idx[key] = rule
	}
	return idx, nil
}

func sortedColumnNames(set map[string]struct{}) []string {
	if len(set) == 0 {
		return nil
	}
	out := make([]string, 0, len(set))
	for n := range set {
		out = append(out, n)
	}
	sort.Strings(out)
	return out
}

func columnByteSize(col Column) int64 {
	if col.Value.IsNull {
		return 0
	}
	switch col.Kind {
	case KindString:
		return int64(len(col.Value.StringVal))
	case KindBytes:
		return int64(len(col.Value.BytesVal))
	case KindNull:
		return 0
	default:
		return fixedWidthValueBytes
	}
}

func canonicalValueBytes(col Column) []byte {
	if col.Value.IsNull {
		return []byte{kindTagNull}
	}
	switch col.Kind {
	case KindString:
		out := make([]byte, 1+len(col.Value.StringVal))
		out[0] = kindTagString
		copy(out[1:], col.Value.StringVal)
		return out
	case KindBytes:
		out := make([]byte, 1+len(col.Value.BytesVal))
		out[0] = kindTagBytes
		copy(out[1:], col.Value.BytesVal)
		return out
	case KindInt64:
		out := make([]byte, 1+8)
		out[0] = kindTagInt64
		binary.BigEndian.PutUint64(out[1:], uint64(col.Value.Int64Val))
		return out
	case KindFloat64:
		out := make([]byte, 1+8)
		out[0] = kindTagFloat64
		binary.BigEndian.PutUint64(out[1:], math.Float64bits(col.Value.Float64Val))
		return out
	case KindBool:
		out := []byte{kindTagBool, 0x00}
		if col.Value.BoolVal {
			out[1] = 0x01
		}
		return out
	case KindTime:
		out := make([]byte, 1+8)
		out[0] = kindTagTime
		binary.BigEndian.PutUint64(out[1:], uint64(col.Value.TimeVal.UnixNano()))
		return out
	case KindNull:
		return []byte{kindTagNull}
	default:
		return []byte{kindTagNull}
	}
}

func summariserPayload(col Column) []byte {
	switch col.Kind {
	case KindString:
		out := make([]byte, len(col.Value.StringVal))
		copy(out, col.Value.StringVal)
		return out
	case KindBytes:
		out := make([]byte, len(col.Value.BytesVal))
		copy(out, col.Value.BytesVal)
		return out
	default:
		return nil
	}
}

func stringForMask(col Column) string {
	switch col.Kind {
	case KindString:
		return col.Value.StringVal
	case KindBytes:
		return string(col.Value.BytesVal)
	default:
		return ""
	}
}

func applyMask(s, pattern string) string {
	switch pattern {
	case MaskPatternSSN:
		return maskSSN(s)
	case MaskPatternCreditCard:
		return maskCreditCard(s)
	case MaskPatternEmail:
		return maskEmail(s)
	default:
		return genericMask
	}
}

func lastRunes(s string, n int) string {
	if n <= 0 {
		return ""
	}
	runes := []rune(s)
	if len(runes) <= n {
		return s
	}
	return string(runes[len(runes)-n:])
}

func maskSSN(s string) string {
	runes := []rune(s)
	if len(runes) < maskedSuffixRunes {
		return genericMask
	}
	return "***-**-" + lastRunes(s, maskedSuffixRunes)
}

func maskCreditCard(s string) string {
	runes := []rune(s)
	if len(runes) < maskedSuffixRunes {
		return creditCardMask
	}
	return "****-****-****-" + lastRunes(s, maskedSuffixRunes)
}

func maskEmail(s string) string {
	at := strings.IndexByte(s, '@')
	if at <= 0 || at == len(s)-1 {
		return genericMask
	}
	local := s[:at]
	host := s[at+1:]
	dot := strings.IndexByte(host, '.')
	if dot <= 0 || dot == len(host)-1 {
		return genericMask
	}
	domain := host[:dot]
	tld := host[dot+1:]
	localRunes := []rune(local)
	domainRunes := []rune(domain)
	if len(localRunes) == 0 || len(domainRunes) == 0 {
		return genericMask
	}
	return string(localRunes[:1]) + "***@" + string(domainRunes[:1]) + "***." + tld
}
