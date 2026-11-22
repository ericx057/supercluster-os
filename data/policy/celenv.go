package policy

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"sync"
	"time"

	"github.com/google/cel-go/cel"
	"github.com/google/cel-go/common/types"
	"github.com/google/cel-go/common/types/ref"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

// DefaultCELTimeout is the per-expression hard budget.
const DefaultCELTimeout = time.Millisecond

const celInterruptCheckFrequency = 64

const sdkChannelLabel = "sdk"

func compileRegex(pattern string) (*regexp.Regexp, error) {
	if len(pattern) > MaxPatternLength {
		return nil, fmt.Errorf("pattern length %d exceeds %d", len(pattern), MaxPatternLength)
	}
	return sharedRegexCache.Get(pattern)
}

type RegionResolver func(tenant string) (string, error)

type TagCatalog func(name string) (string, error)

// Nil maps are treated as empty by Eval.
type ExpressionContext struct {
	Op     Operation
	Caller Caller
	Row    map[string]string
	Rate   map[string]int64
	Cost   map[string]int64
	Now    time.Time
}

// CELEnvironment declares no network, file, exec or wall-clock functions, so any
// other identifier fails compilation. Safe for concurrent use.
type CELEnvironment struct {
	env      *cel.Env
	timeout  time.Duration
	region   RegionResolver
	catalog  TagCatalog
	mu       sync.RWMutex
	programs map[string]cel.Program
}

type CELOption func(*CELEnvironment)

// A non-positive value keeps DefaultCELTimeout.
func WithCELTimeout(d time.Duration) CELOption {
	return func(c *CELEnvironment) {
		if d > 0 {
			c.timeout = d
		}
	}
}

// A nil resolver keeps tenant.region declared but errors at eval time.
func WithRegionResolver(r RegionResolver) CELOption {
	return func(c *CELEnvironment) { c.region = r }
}

func WithTagCatalog(c TagCatalog) CELOption {
	return func(env *CELEnvironment) { env.catalog = c }
}

func NewCELEnvironment(opts ...CELOption) (*CELEnvironment, error) {
	c := &CELEnvironment{
		timeout:  DefaultCELTimeout,
		programs: make(map[string]cel.Program),
	}
	for _, opt := range opts {
		opt(c)
	}

	// op/caller are dyn maps so new Operation/Caller fields reach CEL via toMap
	// without a declaration change.
	mapStringDyn := cel.MapType(cel.StringType, cel.DynType)
	mapStringStr := cel.MapType(cel.StringType, cel.StringType)
	mapStringInt := cel.MapType(cel.StringType, cel.IntType)

	env, err := cel.NewEnv(
		cel.Variable("op", mapStringDyn),
		cel.Variable("caller", mapStringDyn),
		cel.Variable("row", mapStringStr),
		cel.Variable("rate", mapStringInt),
		cel.Variable("cost", mapStringInt),
		cel.Variable("now", cel.TimestampType),
		cel.Function("regex.match",
			cel.Overload("regex_match_string_string",
				[]*cel.Type{cel.StringType, cel.StringType},
				cel.BoolType,
				cel.BinaryBinding(regexMatch),
			),
		),
		cel.Function("set.contains",
			cel.Overload("set_contains_list_string",
				[]*cel.Type{cel.ListType(cel.StringType), cel.StringType},
				cel.BoolType,
				cel.BinaryBinding(setContains),
			),
		),
		cel.Function("tenant.region",
			cel.Overload("tenant_region_string",
				[]*cel.Type{cel.StringType},
				cel.StringType,
				cel.UnaryBinding(c.tenantRegion),
			),
		),
		cel.Function("policy.tag",
			cel.Overload("policy_tag_string",
				[]*cel.Type{cel.StringType},
				cel.StringType,
				cel.UnaryBinding(c.policyTag),
			),
		),
	)
	if err != nil {
		return nil, fmt.Errorf("cel: build env: %w", err)
	}
	c.env = env
	return c, nil
}

// Compile caches programs by verbatim expression; a miss re-checks under the
// write lock so concurrent callers compile once.
func (c *CELEnvironment) Compile(expr string) (cel.Program, error) {
	c.mu.RLock()
	if p, ok := c.programs[expr]; ok {
		c.mu.RUnlock()
		return p, nil
	}
	c.mu.RUnlock()

	c.mu.Lock()
	defer c.mu.Unlock()
	if p, ok := c.programs[expr]; ok {
		return p, nil
	}
	ast, issues := c.env.Compile(expr)
	if issues != nil && issues.Err() != nil {
		return nil, fmt.Errorf("cel: compile %q: %w", expr, issues.Err())
	}
	prg, err := c.env.Program(ast,
		cel.EvalOptions(cel.OptOptimize),
		cel.InterruptCheckFrequency(celInterruptCheckFrequency),
	)
	if err != nil {
		return nil, fmt.Errorf("cel: program %q: %w", expr, err)
	}
	c.programs[expr] = prg
	return prg, nil
}

// Eval's budget is the smaller of c.timeout and the ctx deadline.
func (c *CELEnvironment) Eval(ctx context.Context, expr string, ec ExpressionContext) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, ctxToCore(err)
	}

	prg, err := c.Compile(expr)
	if err != nil {
		return false, err
	}

	derived, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()

	out, _, evalErr := prg.ContextEval(derived, ec.toActivation())

	// Parent cancellation wins so callers see CONTEXT_CANCELED, not POLICY_TIMEOUT.
	if parentErr := ctx.Err(); parentErr != nil {
		return false, ctxToCore(parentErr)
	}
	if budgetErr := derived.Err(); budgetErr != nil {
		return false, ctxToCore(budgetErr)
	}

	if evalErr != nil {
		return false, fmt.Errorf("cel: eval %q: %w", expr, evalErr)
	}
	b, ok := out.Value().(bool)
	if !ok {
		return false, fmt.Errorf("cel: eval %q: result is %T, want bool", expr, out.Value())
	}
	return b, nil
}

func ctxToCore(err error) error {
	if errors.Is(err, context.Canceled) {
		return core.New(core.CONTEXT_CANCELED, "policy evaluation cancelled")
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return core.New(core.POLICY_TIMEOUT, "policy expression timed out")
	}
	return err
}

func (ec ExpressionContext) toActivation() map[string]any {
	now := ec.Now
	if now.IsZero() {
		now = time.Now().UTC()
	}
	return map[string]any{
		"op":     opToMap(ec.Op),
		"caller": callerToMap(ec.Caller),
		"row":    nonNilString(ec.Row),
		"rate":   nonNilInt64(ec.Rate),
		"cost":   nonNilInt64(ec.Cost),
		"now":    now,
	}
}

// op is dyn-typed, so op.<field> is not type-checked at compile time.
// op.est_bytes is a CEL int and op.est_credits a double: compare to 1.0, not 1.
func opToMap(op Operation) map[string]any {
	groupBy, metrics := AggregateLabels(op.Aggregate)
	return map[string]any{
		"group_by":    groupBy,
		"metrics":     metrics,
		"verb":        string(op.Verb),
		"source":      op.Source,
		"schema":      op.Schema,
		"table":       op.Table,
		"columns":     copyStrings(op.Columns),
		"filters":     nonNilString(op.Filters),
		"limit":       int64(op.Limit),
		"est_bytes":   op.EstBytes,
		"est_credits": op.EstCredits,
	}
}

func callerToMap(c Caller) map[string]any {
	return map[string]any{
		"agent_id":    c.PolicyAgentID(),
		"role":        c.Role,
		"tenant_id":   c.TenantID,
		"region":      c.Region,
		"attestation": c.Attestation,
		"issued_by":   c.IssuedBy,
		"channel":     channelLabel(c.Channel),
	}
}

// channelLabel mirrors agent.ChannelLabel; empty means the SDK path.
func channelLabel(ch string) string {
	if ch == "" {
		return sdkChannelLabel
	}
	return ch
}

func copyStrings(in []string) []string {
	if len(in) == 0 {
		return nil
	}
	out := make([]string, len(in))
	copy(out, in)
	return out
}

func nonNilString(m map[string]string) map[string]string {
	if m == nil {
		return map[string]string{}
	}
	return m
}

func nonNilInt64(m map[string]int64) map[string]int64 {
	if m == nil {
		return map[string]int64{}
	}
	return m
}

// MaxPatternLength bounds pattern size; RE2 is linear-time, so no ReDoS.
func regexMatch(pattern, target ref.Val) ref.Val {
	p, ok := pattern.Value().(string)
	if !ok {
		return types.NewErr("regex.match: pattern is %T, want string", pattern.Value())
	}
	text, ok := target.Value().(string)
	if !ok {
		return types.NewErr("regex.match: target is %T, want string", target.Value())
	}
	re, err := compileRegex(p)
	if err != nil {
		return types.NewErr("regex.match: %v", err)
	}
	return types.Bool(re.MatchString(text))
}

func setContains(list, element ref.Val) ref.Val {
	iter, ok := list.(interface {
		Get(idx ref.Val) ref.Val
		Size() ref.Val
	})
	if !ok {
		return types.NewErr("set.contains: list is %T, want list", list.Value())
	}
	size, ok := iter.Size().Value().(int64)
	if !ok {
		return types.NewErr("set.contains: list size is not int64")
	}
	for i := int64(0); i < size; i++ {
		if iter.Get(types.Int(i)).Equal(element) == types.True {
			return types.True
		}
	}
	return types.False
}

func (c *CELEnvironment) tenantRegion(arg ref.Val) ref.Val {
	tenant, ok := arg.Value().(string)
	if !ok {
		return types.NewErr("tenant.region: arg is %T, want string", arg.Value())
	}
	if c.region == nil {
		return types.NewErr("tenant.region(%q): no resolver installed", tenant)
	}
	region, err := c.region(tenant)
	if err != nil {
		return types.NewErr("tenant.region(%q): %v", tenant, err)
	}
	return types.String(region)
}

func (c *CELEnvironment) policyTag(arg ref.Val) ref.Val {
	name, ok := arg.Value().(string)
	if !ok {
		return types.NewErr("policy.tag: arg is %T, want string", arg.Value())
	}
	if c.catalog == nil {
		return types.NewErr("policy.tag(%q): no catalog installed", name)
	}
	tag, err := c.catalog(name)
	if err != nil {
		return types.NewErr("policy.tag(%q): %v", name, err)
	}
	return types.String(tag)
}

// AggregateLabels exposes an aggregate's shape to CEL; row reads get empty lists.
func AggregateLabels(a *Aggregation) ([]string, []string) {
	if a == nil {
		return []string{}, []string{}
	}
	return append([]string{}, a.GroupBy...), append([]string{}, a.Funcs...)
}
