package federation

import (
	"context"
	"errors"
	"log/slog"
	"reflect"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	core "github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/federation/catalog"
	agent "github.com/ericx057/supercluster-dataplane/data/identity/agent"
	"github.com/ericx057/supercluster-dataplane/data/parcel"
)

// admitParcel must run before the audit defer is registered, so an unadmitted
// caller produces no movement envelope.
func (f *Federator) admitParcel(ctx context.Context, p agent.Principal, spend bool) error {
	if f == nil || f.gov.Admission == nil {
		return nil
	}
	var err error
	if spend && f.bounds.A2AServiceRPM > 0 && f.isServiceIdentity(p) {
		// p.Tenant and p.AgentID only: nothing off the request body keys this.
		err = f.gov.Admission.AdmitService(p.Tenant, p.AgentID, f.serviceSpendRPM(p))
	} else {
		err = f.gov.Admission.AdmitAgent(p)
	}
	if err != nil {
		emitAdmissionDenial(ctx, f.prov, p, err)
		return err
	}
	return nil
}

// serviceSpendRPM takes the lower of the operator and token ceilings.
func (f *Federator) serviceSpendRPM(p agent.Principal) int {
	rpm := f.bounds.A2AServiceRPM
	if tok := p.Budget.RequestsPerMin; tok > 0 && tok < rpm {
		rpm = tok
	}
	return rpm
}

// parcelPreconditions: the client always sees FEATURE_DISABLED; the log names
// the missing collaborator.
func parcelPreconditions(ctx context.Context, f *Federator, op string) error {
	missing := ""
	switch {
	case f == nil || f.sealer == nil:
		missing = "sealer not configured"
	case f.gov.Gate == nil:
		missing = "policy gate not configured"
	case f.planner == nil:
		missing = "planner not configured"
	case f.bounds.ParcelMaxHop <= 0 || f.bounds.ParcelTTL <= 0:
		missing = "hop/ttl bounds not configured"
	case f.prov.Audit == nil:
		missing = "audit sink not configured"
	default:
		return nil
	}
	slog.WarnContext(ctx, "federation: parcel operation refused, collaborator not wired",
		"op", op, "missing", missing)
	return core.New(core.FEATURE_DISABLED, "parcel: "+missing)
}

// The seal_key_id fingerprint stays server-side and never reaches the caller.
func logSealRejected(ctx context.Context, f *Federator, op string, p agent.Principal) {
	slog.WarnContext(ctx, "federation: parcel seal rejected",
		"op", op,
		"seal_key_id", f.sealer.KeyID(),
		"tenant", p.Tenant,
		"agent", p.AgentID)
}

// accessesFromTargets leaves Schema and Residual zero, or replay double-applies
// a predicate. Columns are sorted so one grant dedups to one leg.
func accessesFromTargets(targets []Target, limit int) parcel.AccessSet {
	out := make(parcel.AccessSet, len(targets))
	for i, t := range targets {
		cols := append([]string(nil), t.Fields...)
		sort.Strings(cols)
		out[i] = parcel.Access{
			Source:  t.Source,
			Table:   t.Object,
			Columns: cols,
			Filter:  t.Predicates,
			Limit:   limit,
		}
	}
	return out
}

// targetsFromAccesses returns the MINIMUM positive Limit. Accesses equal but for
// Limit collapse via reflect.DeepEqual: FilterValue JSON is redacted and would conflate operands.
func targetsFromAccesses(accesses parcel.AccessSet, links []parcel.Link) ([]Target, []catalog.EntityLink, int) {
	var targets []Target
	limit := 0
	for _, a := range accesses {
		if a.Limit > 0 && (limit == 0 || a.Limit < limit) {
			limit = a.Limit
		}
		if slices.ContainsFunc(targets, func(t Target) bool { return targetReplaysAccess(t, a) }) {
			continue
		}
		targets = append(targets, Target{
			Source:     a.Source,
			Object:     a.Table,
			Predicates: a.Filter,
			Fields:     append([]string(nil), a.Columns...),
		})
	}
	return targets, entityLinksFrom(links), limit
}

func targetReplaysAccess(t Target, a parcel.Access) bool {
	return t.Source == a.Source && t.Object == a.Table &&
		reflect.DeepEqual(t.Fields, a.Columns) && reflect.DeepEqual(t.Predicates, a.Filter)
}

const (
	replayFailedMessage             = "parcel: access replay failed"
	notBearerOfEveryParentMessage   = "parcel: caller is not the bearer of every parent"
	operatorCannotHoldParcelMessage = "parcel: operator principal cannot hold a parcel"
)

// causeReplayFailed names only the failure class: the underlying message can
// quote a predicate operand.
const causeReplayFailed = "replay_failed"

// spendLimitBelowCeilingMessage never names Bounds.MaxRowsPerLeg.
const spendLimitBelowCeilingMessage = "parcel: sealed limit is below the operator's per-leg ceiling"

// collapseReplayError keeps the typed code but replaces the message: a bearer
// must never learn the source, table, columns or operands it carries.
func collapseReplayError(qerr error) error {
	var ce *core.Error
	if !errors.As(qerr, &ce) {
		return core.New(core.INTERNAL_ERROR, replayFailedMessage)
	}
	return core.New(ce.Code, replayFailedMessage)
}

// Source and Table only: a Filter operand can itself be identifying data.
func accessIdentifiers(accesses parcel.AccessSet) string {
	ids := make([]string, len(accesses))
	for i, a := range accesses {
		if a.Table != "" {
			ids[i] = a.Source + "." + a.Table
		} else {
			ids[i] = a.Source
		}
	}
	return strings.Join(ids, ",")
}

// Issue gates and executes q under the caller's own principal and mints a parcel
// instead of returning rows. Exactly one audit envelope is emitted per call.
func (f *Federator) Issue(ctx context.Context, p agent.Principal, q FederatedQuery) (wire string, err error) {
	if aerr := f.admitParcel(ctx, p, false); aerr != nil {
		return "", aerr
	}
	var payload string
	var cause string
	defer func() {
		if f == nil {
			return
		}
		// The sealed sink drops an empty-Tenant envelope, and p.Validate refuses one.
		if p.Tenant == "" {
			return
		}
		if err != nil {
			emitParcelDenial(ctx, f.prov, p, "issue", "", "", err.Error(), cause)
			return
		}
		if payload == "" {
			// Reached only on a panic or an early success; never write a false ALLOW.
			err = core.New(core.INTERNAL_ERROR, "parcel_movement_payload_unset")
			return
		}
		if aerr := emitParcelMovement(ctx, f.prov, p, payload); aerr != nil {
			wire, err = "", aerr
		}
	}()

	// A parcel replays rows; an aggregate's rows must never leave the plane.
	if q.Aggregate != nil {
		err = core.New(core.INVALID_QUERY, "parcel_aggregate_unsupported")
		return "", err
	}
	if err = parcelPreconditions(ctx, f, "issue"); err != nil {
		return "", err
	}
	if verr := p.Validate(); verr != nil {
		err = core.New(core.PERMISSION_DENIED, verr.Error())
		return "", err
	}
	if !p.IsAgent() {
		err = core.New(core.PERMISSION_DENIED, operatorCannotHoldParcelMessage)
		return "", err
	}
	if merr := f.refuseServiceMint(p); merr != nil {
		err = merr
		return "", err
	}
	if _, qerr := f.query(ctx, p, q, p.AgentID); qerr != nil {
		// PERMISSION_DENIED passes through: it can only name a source the caller
		// supplied. Other codes may quote a backend operand.
		var ce *core.Error
		if errors.As(qerr, &ce) && ce.Code == core.PERMISSION_DENIED {
			err = qerr
		} else {
			cause = causeReplayFailed
			err = collapseReplayError(qerr)
		}
		return "", err
	}

	accesses := accessesFromTargets(q.Targets, q.Limit)
	resolved := make([]catalog.EntityLink, 0, len(q.Links))
	for _, ref := range q.Links {
		link, lerr := f.cat.Link(p.Tenant, ref.Name)
		if lerr != nil {
			err = core.New(core.PERMISSION_DENIED, parcelFloorMessage)
			return "", err
		}
		resolved = append(resolved, link)
	}
	// A link side targeted by more than one access has no faithful replay. Runs
	// after the governed read so it cannot reveal link existence to a denied caller.
	if len(resolved) > 0 {
		replayed, _, _ := targetsFromAccesses(accesses, nil)
		perSource := make(map[string]int, len(replayed))
		for _, t := range replayed {
			perSource[t.Source]++
		}
		for _, link := range resolved {
			if perSource[link.LeftSource] > 1 || perSource[link.RightSource] > 1 {
				cause = "link_side_targeted_twice:" + link.Name
				err = core.New(core.PERMISSION_DENIED, parcelFloorMessage)
				return "", err
			}
		}
	}

	now := time.Now().UTC()
	pc := parcel.Parcel{
		V:        parcel.Version,
		Tenant:   p.Tenant,
		Bearer:   p.AgentID,
		Workflow: p.ParentWorkflow,
		Accesses: accesses,
		Links:    parcelLinksFrom(resolved),
		Hop:      0,
		Exp:      now.Add(f.bounds.ParcelTTL),
	}
	digest, derr := f.sealer.Digest(pc)
	if derr != nil {
		cause = derr.Error()
		err = core.New(core.PERMISSION_DENIED, parcelFloorMessage)
		return "", err
	}
	sealed, serr := f.sealer.Seal(pc)
	if serr != nil {
		cause = serr.Error()
		err = core.New(core.PERMISSION_DENIED, parcelFloorMessage)
		return "", err
	}
	wire = sealed
	payload = "parcel_issue accesses=" + accessIdentifiers(accesses) + " digest=" + digest
	return wire, nil
}

// Handoff does not check whether the recipient may read the accesses; the
// recipient is recorded on every deny.
func (f *Federator) Handoff(ctx context.Context, p agent.Principal, parents []string, to string) (string, error) {
	return f.handoff(ctx, p, parents, to, "", "handoff")
}

// Delegate mints a child bearer `to`, redeemable only by the caller. Redeemer
// comes from the verified caller, never a parameter.
func (f *Federator) Delegate(ctx context.Context, p agent.Principal, parents []string, to string) (string, error) {
	// A delegate's seal carries no lineage, so its spend would be attributed to the
	// subagent alone.
	if p.IsDelegated() {
		return "", core.New(core.PERMISSION_DENIED, "subagents_cannot_delegate_parcels")
	}
	return f.handoff(ctx, p, parents, to, p.AgentID, "delegate")
}

func (f *Federator) handoff(ctx context.Context, p agent.Principal, parents []string, to, redeemer, op string) (wire string, err error) {
	// Handoff never reaches Query, so this is its only metering.
	if aerr := f.admitParcel(ctx, p, false); aerr != nil {
		return "", aerr
	}
	var payload, digest string
	var cause string
	defer func() {
		if f == nil {
			return
		}
		// The sealed sink drops an empty-Tenant envelope, and p.Validate refuses one.
		if p.Tenant == "" {
			return
		}
		if err != nil {
			emitParcelDenial(ctx, f.prov, p, op, digest, to, err.Error(), cause)
			return
		}
		if payload == "" {
			// Never write a false ALLOW on a panic or early return.
			err = core.New(core.INTERNAL_ERROR, "parcel_movement_payload_unset")
			return
		}
		if aerr := emitParcelMovement(ctx, f.prov, p, payload); aerr != nil {
			wire, err = "", aerr
		}
	}()

	if err = parcelPreconditions(ctx, f, op); err != nil {
		return "", err
	}
	if verr := p.Validate(); verr != nil {
		err = core.New(core.PERMISSION_DENIED, verr.Error())
		return "", err
	}
	if !p.IsAgent() {
		err = core.New(core.PERMISSION_DENIED, operatorCannotHoldParcelMessage)
		return "", err
	}
	if merr := f.refuseServiceMint(p); merr != nil {
		err = merr
		return "", err
	}
	if len(parents) == 0 {
		err = core.New(core.PERMISSION_DENIED, "parcel: handoff requires at least one parent")
		return "", err
	}

	opened := make([]parcel.Parcel, 0, len(parents))
	maxHop := -1
	var minExp time.Time
	for _, parentWire := range parents {
		pc, operr := f.sealer.Open(parentWire)
		if operr != nil {
			logSealRejected(ctx, f, op, p)
			err = operr
			return "", err
		}
		// A redeemer-bound parent cannot be moved on: Union drops the Redeemer and would
		// mint a plain bearer over the same accesses.
		if pc.Redeemer != "" {
			cause = "handoff_redeemer_bound"
			err = core.New(core.PERMISSION_DENIED, notBearerOfEveryParentMessage)
			return "", err
		}
		// Sealer.Open refuses a zero Bearer, so an operator (AgentID "") cannot match.
		if pc.Bearer != p.AgentID {
			cause = "handoff_bearer_mismatch"
			err = core.New(core.PERMISSION_DENIED, notBearerOfEveryParentMessage)
			return "", err
		}
		// Tenant mismatch answers like a bearer mismatch: agent ids are not unique
		// across tenants and the sealing key spans the deployment.
		if pc.Tenant != p.Tenant {
			cause = "handoff_tenant_mismatch"
			err = core.New(core.PERMISSION_DENIED, notBearerOfEveryParentMessage)
			return "", err
		}
		if pc.Expired(time.Now().UTC()) {
			err = core.New(core.PERMISSION_DENIED, "parcel: parent expired")
			return "", err
		}
		if pc.Hop < 0 {
			err = core.New(core.PERMISSION_DENIED, "parcel: parent has a negative hop")
			return "", err
		}

		opened = append(opened, pc)
		if pc.Hop > maxHop {
			maxHop = pc.Hop
		}
		if minExp.IsZero() || pc.Exp.Before(minExp) {
			minExp = pc.Exp
		}
	}

	if to == "" || to == p.AgentID {
		err = core.New(core.PERMISSION_DENIED, "parcel: invalid recipient")
		return "", err
	}

	childHop := maxHop + 1
	if childHop > f.bounds.ParcelMaxHop {
		err = core.New(core.PERMISSION_DENIED, "parcel: hop cap exceeded")
		return "", err
	}

	// Exp is min(parents.Exp) and never refreshed, or bearer ping-pong would extend
	// it to (MaxHop+1) x TTL.
	sets := make([]parcel.AccessSet, len(opened))
	for i, pc := range opened {
		sets[i] = pc.Accesses
	}
	childAccesses := parcel.Union(sets...)
	// A joined parcel is two legs, so unioning it with anything else could only fail
	// at replay.
	childLinks := opened[0].Links
	if len(opened) > 1 {
		for _, pc := range opened {
			if len(pc.Links) > 0 {
				err = core.New(core.PERMISSION_DENIED, "parcel: a joined parcel cannot be combined with another")
				return "", err
			}
		}
		childLinks = nil
	}
	child := parcel.Parcel{
		V:        parcel.Version,
		Tenant:   p.Tenant,
		Bearer:   to,
		Redeemer: redeemer, // "" for a handoff; the verified caller for a delegate
		Workflow: p.ParentWorkflow,
		Accesses: childAccesses,
		Links:    childLinks,
		Hop:      childHop,
		Exp:      minExp,
	}

	parentDigests := make([]string, len(opened))
	for i, pc := range opened {
		d, derr := f.sealer.Digest(pc)
		if derr != nil {
			err = core.New(core.PERMISSION_DENIED, derr.Error())
			return "", err
		}
		parentDigests[i] = d
	}
	childDigest, derr := f.sealer.Digest(child)
	if derr != nil {
		err = core.New(core.PERMISSION_DENIED, derr.Error())
		return "", err
	}
	digest = childDigest

	sealed, serr := f.sealer.Seal(child)
	if serr != nil {
		err = core.New(core.PERMISSION_DENIED, serr.Error())
		return "", err
	}
	wire = sealed
	// sender= is the verified caller, not child.Redeemer.
	emitParcelChain(ctx, f.prov, p, "parcel_"+op, childDigest, parentDigests)
	payload = "parcel_" + op + " sender=" + p.AgentID + " recipient=" + to +
		" parents=" + strings.Join(parentDigests, ",") +
		" child=" + childDigest +
		" hop=" + strconv.Itoa(childHop) +
		" accesses=" + accessIdentifiers(childAccesses)
	return wire, nil
}

// Open verifies the wire, bearer, tenant and expiry, then replays the read under
// the caller's own principal. Only the error message is collapsed, never the code.
func (f *Federator) Open(ctx context.Context, p agent.Principal, wire string) (*FederatedResult, error) {
	return f.redeem(ctx, p, SpendRequest{Wire: wire}, "open")
}

// SpendRequest.Redeemer is an assertion compared to the sealed Redeemer; it can
// narrow a redemption but never widen one.
type SpendRequest struct {
	Wire     string
	Redeemer string
	// Scope is the proposer's own source list, intersected with the service's,
	// so it can only narrow the read.
	Scope []string
	// Zero means "not declared": admission substitutes the operator default.
	BudgetRPM  int
	BudgetCost int64
	Class      string
	Source     string
	Table      string
}

// Spend requires a matching sealed Redeemer, replays exactly one named Access,
// and refuses a result that fills the row cap.
func (f *Federator) Spend(ctx context.Context, p agent.Principal, req SpendRequest) (*FederatedResult, error) {
	return f.redeem(ctx, p, req, "spend")
}

func (f *Federator) redeem(ctx context.Context, p agent.Principal, req SpendRequest, op string) (res *FederatedResult, err error) {
	spend := op == "spend"
	wire := req.Wire
	// A spend skips the shared service's agent/ and swarm/ windows; f.query meters
	// the verified proposer.
	if aerr := f.admitParcel(ctx, p, spend); aerr != nil {
		return nil, aerr
	}
	var payload, digest string
	var cause string
	// attrib is re-pointed at the proposer only after the sealed Redeemer matches.
	attrib := p
	defer func() {
		if f == nil {
			return
		}
		// The sealed sink drops an empty-Tenant envelope, and p.Validate refuses one.
		if p.Tenant == "" {
			return
		}
		if err != nil {
			emitParcelDenial(ctx, f.prov, attrib, op, digest, "", err.Error(), cause)
			return
		}
		if payload == "" {
			// Never write a false ALLOW on a panic or early return.
			err = core.New(core.INTERNAL_ERROR, "parcel_movement_payload_unset")
			return
		}
		if aerr := emitParcelMovement(ctx, f.prov, attrib, payload); aerr != nil {
			res, err = nil, aerr
		}
	}()

	if err = parcelPreconditions(ctx, f, op); err != nil {
		return nil, err
	}
	if spend && req.Source == "" {
		err = core.New(core.INVALID_QUERY, "parcel: spend must name the access it binds")
		return nil, err
	}
	if verr := p.Validate(); verr != nil {
		err = core.New(core.PERMISSION_DENIED, verr.Error())
		return nil, err
	}
	if !p.IsAgent() {
		err = core.New(core.PERMISSION_DENIED, operatorCannotHoldParcelMessage)
		return nil, err
	}
	// An Open by the service identity would be floor-exempt and unbounded.
	if !spend && f.isServiceIdentity(p) {
		cause = "service_open_refused"
		err = core.New(core.PERMISSION_DENIED, "parcel: service identity may only spend, not open")
		return nil, err
	}

	pc, operr := f.sealer.Open(wire)
	if operr != nil {
		logSealRejected(ctx, f, op, p)
		err = operr
		return nil, err
	}
	// Sealer.Open refuses a zero Bearer, so an operator cannot match.
	if pc.Bearer != p.AgentID {
		cause = "bearer_mismatch"
		err = core.New(core.PERMISSION_DENIED, parcelFloorMessage)
		return nil, err
	}
	// Same message as the bearer check; only cause separates them.
	if pc.Tenant != p.Tenant {
		cause = "bearer_tenant_mismatch"
		err = core.New(core.PERMISSION_DENIED, parcelFloorMessage)
		return nil, err
	}
	// Expiry is enforced only here; Sealer.Open does not check it.
	if pc.Expired(time.Now().UTC()) {
		err = core.New(core.PERMISSION_DENIED, "parcel: expired")
		return nil, err
	}

	d, derr := f.sealer.Digest(pc)
	if derr != nil {
		err = core.New(core.PERMISSION_DENIED, derr.Error())
		return nil, err
	}
	digest = d

	// An empty assertion is refused separately: "" == "" would redeem every handoff
	// wire in the tenant. The message matches the bearer refusal byte for byte.
	if spend && req.Redeemer == "" {
		cause = "redeemer_unasserted"
		err = core.New(core.PERMISSION_DENIED, parcelFloorMessage)
		return nil, err
	}
	if pc.Redeemer != req.Redeemer {
		cause = "redeemer_mismatch"
		err = core.New(core.PERMISSION_DENIED, parcelFloorMessage)
		return nil, err
	}

	// Attribution moves to the proposer read off the SEALED parcel, never
	// req.Redeemer. Re-pointed fields only narrow; bounding guards keep reading p.
	if spend && f.isServiceIdentity(p) {
		attrib.AgentID = pc.Redeemer
		attrib.ParentWorkflow = pc.Workflow
		// Plan under the proposer's scope narrowed into the service's, never the
		// service's alone.
		narrowed, serr := narrowToProposer(attrib.Scope, req.Scope)
		if serr != nil {
			cause = "proposer_scope_unasserted"
			err = serr
			return nil, err
		}
		attrib.Scope = narrowed
		// Ceilings and Class move with the identity they are charged to. Zero means
		// the operator default.
		attrib.Budget = agent.Budget{RequestsPerMin: req.BudgetRPM, MaxCostUnits: req.BudgetCost}
		attrib.Class = agent.Class(req.Class)
	}

	// The open floor is keyed on p, never attrib: the exemption belongs to the
	// authenticated principal.
	if ferr := f.checkOpenFloor(ctx, p, pc); ferr != nil {
		cause = "above_open_floor"
		err = ferr
		return nil, err
	}

	// The cache entry is scoped to the attribution principal, or a same-scope peer
	// would hit it without entering the leg gate.
	accesses := pc.Accesses
	if spend {
		if _, ok := selectAccess(accesses, req.Source, req.Table); !ok {
			// Uniform refusal: "no such access" would be an enumeration oracle.
			cause = "access_not_named"
			err = core.New(core.PERMISSION_DENIED, parcelFloorMessage)
			return nil, err
		}
		accesses = spendAccesses(accesses, pc.Links, req.Source, req.Table)
	}
	// Keyed on p: bounding is authorization and never moves to attrib.
	if serr := f.checkServiceSources(p, accesses); serr != nil {
		cause = "service_source_not_listed"
		err = serr
		return nil, err
	}
	if spend {
		// Keyed on what the parcel authorizes: Digest covers Bearer and Hop, which a
		// handoff changes, so keying on it would multiply the ceiling.
		authDigest, aderr := f.sealer.AuthDigest(pc)
		if aderr != nil {
			err = core.New(core.PERMISSION_DENIED, aderr.Error())
			return nil, err
		}
		if rcause, rerr := f.reserveRedemption(authDigest, pc.Exp); rerr != nil {
			cause = rcause
			err = rerr
			return nil, err
		}
		// Release the reservation on every path without a result. Registered after the
		// audit defer so it runs first (LIFO).
		defer func() {
			if res == nil {
				// The same key reserve took. Releasing `digest` would decrement
				// a counter nothing incremented and leave the real one burned.
				f.redemptions.release(authDigest)
			}
		}()
	}
	targets, links, limit := targetsFromAccesses(accesses, pc.Links)
	// A spend may not run under an agent-chosen limit, or truncation becomes a
	// binary-searchable row-count oracle.
	if spend && limit > 0 && limit < f.bounds.MaxRowsPerLeg {
		cause = "spend_limit_below_ceiling"
		err = core.New(core.PERMISSION_DENIED, spendLimitBelowCeilingMessage)
		return nil, err
	}
	// This prefix separates a spend's cache key from an Open of the same query; do
	// not remove it.
	reader := attrib.AgentID
	if spend {
		reader = "spend\x00" + reader
	}
	qres, qerr := f.query(ctx, attrib, FederatedQuery{Targets: targets, ResolvedLinks: links, Limit: limit}, reader)
	if qerr != nil {
		var ce *core.Error
		if errors.As(qerr, &ce) && ce.Code == core.PERMISSION_DENIED {
			cause = "bearer_not_authorized"
			err = core.New(core.PERMISSION_DENIED, "parcel: bearer not authorized for every access")
		} else {
			cause = causeReplayFailed
			err = collapseReplayError(qerr)
		}
		return nil, err
	}
	// Set on the local copy, so a cached result never carries another redemption's
	// digest.
	qres.ParcelDigest = digest
	// A spend turns rows into one bound value, so a leg that came back full is
	// refused: it is indistinguishable from a truncated read.
	if spend && qres.Truncated {
		cause = "spend_row_cap"
		err = core.New(core.PERMISSION_DENIED, parcelFloorMessage)
		return nil, err
	}
	res = &qres
	if spend {
		emitParcelChain(ctx, f.prov, attrib, "parcel_spend_effect", spendEffectDigest(digest), []string{digest})
	}
	payload = "parcel_" + op + " digest=" + digest + " decision=allow"
	return res, nil
}

// selectAccess narrows an AccessSet to the one Access a spend names, returning
// ok=false when no access matches or more than one does: ambiguity must refuse
// rather than pick. Table is matched exactly, including empty, since treating
// "" as a wildcard would let a binding draw from an access it did not name.
func selectAccess(accesses parcel.AccessSet, source, table string) (parcel.AccessSet, bool) {
	var out parcel.AccessSet
	for _, a := range accesses {
		if a.Source == source && a.Table == table {
			out = append(out, a)
		}
	}
	if len(out) != 1 {
		return nil, false
	}
	return out, true
}

// spendAccesses returns the named access plus every access transitively
// link-connected to it, or replay would return more rows than authorized.
func spendAccesses(accesses parcel.AccessSet, links []parcel.Link, source, table string) parcel.AccessSet {
	joined := map[string]bool{source: true}
	for grew := true; grew; {
		grew = false
		for _, l := range links {
			if joined[l.LeftSource] != joined[l.RightSource] {
				joined[l.LeftSource], joined[l.RightSource] = true, true
				grew = true
			}
		}
	}
	out := make(parcel.AccessSet, 0, len(accesses))
	for _, a := range accesses {
		switch {
		case a.Source == source:
			if a.Table == table {
				out = append(out, a)
			}
		case joined[a.Source]:
			out = append(out, a)
		}
	}
	return out
}
