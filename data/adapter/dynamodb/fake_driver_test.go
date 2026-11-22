package dynamodb

import (
	"bytes"
	"context"
	"math/big"
	"sort"
	"strings"
	"sync"
)

type FakeDriver struct {
	OpenErr error

	mu      sync.Mutex
	dialed  []DynamoConfig
	schemas map[string]TableDescription
	clients []*FakeClient
}

func NewFakeDriver() *FakeDriver { return &FakeDriver{} }

func (d *FakeDriver) RegisterTable(td TableDescription) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.schemas == nil {
		d.schemas = map[string]TableDescription{}
	}
	d.schemas[td.TableName] = td
}

func (d *FakeDriver) Open(_ context.Context, cfg DynamoConfig) (Client, error) {
	if d.OpenErr != nil {
		return nil, d.OpenErr
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	d.dialed = append(d.dialed, cfg)
	client := newFakeClient()
	for name, td := range d.schemas {
		client.tables[name] = &fakeTable{
			schema: td,
			items:  map[string]Item{},
		}
	}
	d.clients = append(d.clients, client)
	return client, nil
}

func (d *FakeDriver) LastClients() []*FakeClient {
	d.mu.Lock()
	defer d.mu.Unlock()
	out := make([]*FakeClient, len(d.clients))
	copy(out, d.clients)
	return out
}

func (d *FakeDriver) DialedConfigs() []DynamoConfig {
	d.mu.Lock()
	defer d.mu.Unlock()
	out := make([]DynamoConfig, len(d.dialed))
	copy(out, d.dialed)
	return out
}

type FakeClient struct {
	mu     sync.RWMutex
	tables map[string]*fakeTable
	closed bool

	nextErr             error
	nextCap             *ConsumedCapacity
	nextUnprocessedKeys map[string][]map[string]AttrValue
}

func newFakeClient() *FakeClient {
	return &FakeClient{tables: map[string]*fakeTable{}}
}

type fakeTable struct {
	schema TableDescription
	items  map[string]Item
}

func (c *FakeClient) RegisterTable(td TableDescription) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if t, ok := c.tables[td.TableName]; ok {
		t.schema = td
		return
	}
	c.tables[td.TableName] = &fakeTable{
		schema: td,
		items:  map[string]Item{},
	}
}

func (c *FakeClient) InjectNextError(err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.nextErr = err
}

func (c *FakeClient) InjectNextCapacity(capacity ConsumedCapacity) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.nextCap = &capacity
}

func (c *FakeClient) InjectNextUnprocessedKeys(keys map[string][]map[string]AttrValue) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.nextUnprocessedKeys = copyKeyMap(keys)
}

func (c *FakeClient) drainErr() error {
	e := c.nextErr
	c.nextErr = nil
	return e
}

func (c *FakeClient) drainCap() *ConsumedCapacity {
	cp := c.nextCap
	c.nextCap = nil
	return cp
}

func (c *FakeClient) drainUnprocessed() map[string][]map[string]AttrValue {
	u := c.nextUnprocessedKeys
	c.nextUnprocessedKeys = nil
	return u
}

func (c *FakeClient) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.closed = true
	return nil
}

func (c *FakeClient) IsClosed() bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.closed
}

func (c *FakeClient) GetItem(_ context.Context, in GetItemInput) (GetItemOutput, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.drainErr(); err != nil {
		return GetItemOutput{}, err
	}
	t, ok := c.tables[in.TableName]
	if !ok {
		return GetItemOutput{ConsumedCapacity: c.drainCap()}, nil
	}
	pk := canonicalKey(in.Key, t.schema)
	item, present := t.items[pk]
	if !present {
		return GetItemOutput{ConsumedCapacity: c.drainCap()}, nil
	}
	return GetItemOutput{
		Item:             copyItem(item),
		ConsumedCapacity: c.drainCap(),
	}, nil
}

func (c *FakeClient) BatchGetItem(_ context.Context, in BatchGetItemInput) (BatchGetItemOutput, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.drainErr(); err != nil {
		return BatchGetItemOutput{}, err
	}
	resp := map[string][]Item{}
	for tableName, keys := range in.RequestItems {
		t, ok := c.tables[tableName]
		if !ok {
			continue
		}
		for _, k := range keys {
			pk := canonicalKey(k, t.schema)
			if item, ok := t.items[pk]; ok {
				resp[tableName] = append(resp[tableName], copyItem(item))
			}
		}
	}
	out := BatchGetItemOutput{
		Responses:       resp,
		UnprocessedKeys: c.drainUnprocessed(),
	}
	if cp := c.drainCap(); cp != nil {
		out.ConsumedCapacity = []ConsumedCapacity{*cp}
	}
	return out, nil
}

func (c *FakeClient) Query(_ context.Context, in QueryInput) (QueryOutput, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.drainErr(); err != nil {
		return QueryOutput{}, err
	}
	t, ok := c.tables[in.TableName]
	if !ok {
		return QueryOutput{ConsumedCapacity: c.drainCap()}, nil
	}
	pkVal, hasPK := in.ExpressionAttributeValues[":pk"]
	pkName := partitionKeyName(t.schema)

	var matched []Item
	for _, item := range t.items {
		if hasPK && pkName != "" {
			got, present := item[pkName]
			if !present || !attrEqual(got, pkVal) {
				continue
			}
		}
		matched = append(matched, copyItem(item))
	}
	if skName := sortKeyName(t.schema); skName != "" {
		desc := in.ScanIndexForward != nil && !*in.ScanIndexForward
		sort.SliceStable(matched, func(i, j int) bool {
			c := compareKeyAttr(matched[i][skName], matched[j][skName])
			if desc {
				return c > 0
			}
			return c < 0
		})
	}
	return QueryOutput{
		Items:            matched,
		Count:            int32(len(matched)),
		ConsumedCapacity: c.drainCap(),
	}, nil
}

func (c *FakeClient) Scan(_ context.Context, in ScanInput) (ScanOutput, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.drainErr(); err != nil {
		return ScanOutput{}, err
	}
	t, ok := c.tables[in.TableName]
	if !ok {
		return ScanOutput{ConsumedCapacity: c.drainCap()}, nil
	}
	items := make([]Item, 0, len(t.items))
	for _, it := range t.items {
		items = append(items, copyItem(it))
	}
	return ScanOutput{
		Items:            items,
		Count:            int32(len(items)),
		ConsumedCapacity: c.drainCap(),
	}, nil
}

func (c *FakeClient) PutItem(_ context.Context, in PutItemInput) (PutItemOutput, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.drainErr(); err != nil {
		return PutItemOutput{}, err
	}
	t := c.tableOrCreate(in.TableName)
	pk := canonicalKey(in.Item, t.schema)

	if attr, ok := parseAttributeNotExists(in.ConditionExpression); ok {
		if _, present := t.items[pk]; present {
			if isKeyAttribute(t.schema, attr) {
				return PutItemOutput{}, NewAWSAPIErr(
					"ConditionalCheckFailedException",
					"item exists",
					0,
				)
			}
		}
	}

	t.items[pk] = copyItem(in.Item)
	return PutItemOutput{ConsumedCapacity: c.drainCap()}, nil
}

func (c *FakeClient) UpdateItem(_ context.Context, in UpdateItemInput) (UpdateItemOutput, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.drainErr(); err != nil {
		return UpdateItemOutput{}, err
	}
	t := c.tableOrCreate(in.TableName)
	pk := canonicalKey(in.Key, t.schema)

	item, present := t.items[pk]
	if !present {
		item = copyItem(Item(in.Key))
	} else {
		item = copyItem(item)
	}

	applyUpdateExpression(in.UpdateExpression, in.ExpressionAttributeNames, in.ExpressionAttributeValues, item)
	t.items[pk] = item

	return UpdateItemOutput{ConsumedCapacity: c.drainCap()}, nil
}

func (c *FakeClient) DeleteItem(_ context.Context, in DeleteItemInput) (DeleteItemOutput, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.drainErr(); err != nil {
		return DeleteItemOutput{}, err
	}
	if t, ok := c.tables[in.TableName]; ok {
		pk := canonicalKey(in.Key, t.schema)
		delete(t.items, pk)
	}
	return DeleteItemOutput{ConsumedCapacity: c.drainCap()}, nil
}

func (c *FakeClient) TransactWriteItems(_ context.Context, in TransactWriteItemsInput) (TransactWriteItemsOutput, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.drainErr(); err != nil {
		return TransactWriteItemsOutput{}, err
	}

	for _, item := range in.Items {
		if !validateTransactCondition(c.tables, item) {
			return TransactWriteItemsOutput{}, NewAWSAPIErr(
				"TransactionCanceledException",
				"a condition in the transaction failed",
				0,
			)
		}
	}

	for _, item := range in.Items {
		applyTransactItem(c, item)
	}

	out := TransactWriteItemsOutput{}
	if cp := c.drainCap(); cp != nil {
		out.ConsumedCapacity = []ConsumedCapacity{*cp}
	}
	return out, nil
}

func (c *FakeClient) DescribeTable(_ context.Context, in DescribeTableInput) (DescribeTableOutput, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.drainErr(); err != nil {
		return DescribeTableOutput{}, err
	}
	t, ok := c.tables[in.TableName]
	if !ok {
		return DescribeTableOutput{}, NewAWSAPIErr(
			"ResourceNotFoundException",
			"table not found",
			0,
		)
	}
	return DescribeTableOutput{Table: t.schema}, nil
}

func (c *FakeClient) tableOrCreate(name string) *fakeTable {
	if t, ok := c.tables[name]; ok {
		return t
	}
	t := &fakeTable{items: map[string]Item{}}
	c.tables[name] = t
	return t
}

func canonicalKey(m map[string]AttrValue, schema TableDescription) string {
	pkName := partitionKeyName(schema)
	skName := sortKeyName(schema)

	if pkName == "" {
		return fallbackKey(m)
	}
	return attrString(m[pkName]) + "|" + attrString(m[skName])
}

func partitionKeyName(schema TableDescription) string {
	for _, e := range schema.KeySchema {
		if e.KeyType == "HASH" {
			return e.AttributeName
		}
	}
	return ""
}

func compareKeyAttr(a, b AttrValue) int {
	switch {
	case a.N != nil && b.N != nil:
		x, okx := new(big.Rat).SetString(*a.N)
		y, oky := new(big.Rat).SetString(*b.N)
		if okx && oky {
			return x.Cmp(y)
		}
		return strings.Compare(*a.N, *b.N)
	case a.S != nil && b.S != nil:
		return strings.Compare(*a.S, *b.S)
	case a.B != nil && b.B != nil:
		return bytes.Compare(a.B, b.B)
	}
	return 0
}

func sortKeyName(schema TableDescription) string {
	for _, e := range schema.KeySchema {
		if e.KeyType == "RANGE" {
			return e.AttributeName
		}
	}
	return ""
}

func isKeyAttribute(schema TableDescription, attr string) bool {
	for _, e := range schema.KeySchema {
		if e.AttributeName == attr {
			return true
		}
	}
	return false
}

func attrString(v AttrValue) string {
	switch {
	case v.S != nil:
		return *v.S
	case v.N != nil:
		return *v.N
	case v.B != nil:
		return string(v.B)
	case v.BOOL != nil:
		if *v.BOOL {
			return "true"
		}
		return "false"
	case v.NULL != nil && *v.NULL:
		return "null"
	}
	return ""
}

func fallbackKey(m map[string]AttrValue) string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var b strings.Builder
	for _, k := range keys {
		b.WriteString(k)
		b.WriteString("=")
		b.WriteString(attrString(m[k]))
		b.WriteString(";")
	}
	return b.String()
}

func attrEqual(a, b AttrValue) bool {
	if a.S != nil && b.S != nil {
		return *a.S == *b.S
	}
	if a.N != nil && b.N != nil {
		return *a.N == *b.N
	}
	if a.B != nil && b.B != nil {
		return string(a.B) == string(b.B)
	}
	if a.BOOL != nil && b.BOOL != nil {
		return *a.BOOL == *b.BOOL
	}
	return false
}

func parseAttributeNotExists(expr string) (string, bool) {
	const prefix = "attribute_not_exists("
	const suffix = ")"
	expr = strings.TrimSpace(expr)
	if !strings.HasPrefix(expr, prefix) || !strings.HasSuffix(expr, suffix) {
		return "", false
	}
	return strings.TrimSpace(expr[len(prefix) : len(expr)-len(suffix)]), true
}

func applyUpdateExpression(expr string, names map[string]string, values map[string]AttrValue, item Item) {
	expr = strings.TrimSpace(expr)
	for _, clause := range splitTopLevelClauses(expr) {
		clause = strings.TrimSpace(clause)
		switch {
		case strings.HasPrefix(clause, "SET "):
			applySet(strings.TrimPrefix(clause, "SET "), names, values, item)
		case strings.HasPrefix(clause, "REMOVE "):
			applyRemove(strings.TrimPrefix(clause, "REMOVE "), names, item)
		}
	}
}

func splitTopLevelClauses(expr string) []string {
	keywords := []string{"SET ", "REMOVE ", "ADD ", "DELETE "}
	if expr == "" {
		return nil
	}
	var indices []int
	for i := 0; i < len(expr); i++ {
		for _, kw := range keywords {
			if strings.HasPrefix(expr[i:], kw) {
				indices = append(indices, i)
				break
			}
		}
	}
	if len(indices) == 0 {
		return []string{expr}
	}
	clauses := make([]string, 0, len(indices))
	for i, start := range indices {
		end := len(expr)
		if i+1 < len(indices) {
			end = indices[i+1]
		}
		clauses = append(clauses, expr[start:end])
	}
	return clauses
}

func applySet(body string, names map[string]string, values map[string]AttrValue, item Item) {
	parts := strings.SplitN(body, "=", 2)
	if len(parts) != 2 {
		return
	}
	lhs := strings.TrimSpace(parts[0])
	rhs := strings.TrimSpace(parts[1])
	attr := resolveName(lhs, names)
	val, ok := values[rhs]
	if !ok || attr == "" {
		return
	}
	item[attr] = val
}

func applyRemove(body string, names map[string]string, item Item) {
	body = strings.TrimSpace(body)
	attr := resolveName(body, names)
	if attr == "" {
		return
	}
	delete(item, attr)
}

func resolveName(s string, names map[string]string) string {
	if strings.HasPrefix(s, "#") {
		return names[s]
	}
	return s
}

func validateTransactCondition(tables map[string]*fakeTable, item TransactWriteItem) bool {
	switch {
	case item.Put != nil:
		return checkAttributeNotExists(tables, item.Put.TableName, item.Put.Item, item.Put.ConditionExpression)
	case item.Update != nil:
		return checkAttributeNotExists(tables, item.Update.TableName, item.Update.Key, item.Update.ConditionExpression)
	case item.Delete != nil:
		return checkAttributeNotExists(tables, item.Delete.TableName, item.Delete.Key, item.Delete.ConditionExpression)
	case item.ConditionCheck != nil:
		return checkAttributeNotExists(tables, item.ConditionCheck.TableName, item.ConditionCheck.Key, item.ConditionCheck.ConditionExpression)
	}
	return true
}

func checkAttributeNotExists(tables map[string]*fakeTable, tableName string, key map[string]AttrValue, expr string) bool {
	if expr == "" {
		return true
	}
	attr, ok := parseAttributeNotExists(expr)
	if !ok {
		return true
	}
	t, ok := tables[tableName]
	if !ok {
		return true
	}
	if !isKeyAttribute(t.schema, attr) {
		return true
	}
	pk := canonicalKey(key, t.schema)
	_, present := t.items[pk]
	return !present
}

func applyTransactItem(c *FakeClient, item TransactWriteItem) {
	switch {
	case item.Put != nil:
		t := c.tableOrCreate(item.Put.TableName)
		pk := canonicalKey(item.Put.Item, t.schema)
		t.items[pk] = copyItem(item.Put.Item)
	case item.Update != nil:
		t := c.tableOrCreate(item.Update.TableName)
		pk := canonicalKey(item.Update.Key, t.schema)
		existing, present := t.items[pk]
		var target Item
		if present {
			target = copyItem(existing)
		} else {
			target = copyItem(Item(item.Update.Key))
		}
		applyUpdateExpression(item.Update.UpdateExpression, item.Update.ExpressionAttributeNames, item.Update.ExpressionAttributeValues, target)
		t.items[pk] = target
	case item.Delete != nil:
		if t, ok := c.tables[item.Delete.TableName]; ok {
			pk := canonicalKey(item.Delete.Key, t.schema)
			delete(t.items, pk)
		}
	case item.ConditionCheck != nil:
	}
}

func copyAttr(v AttrValue) AttrValue {
	out := AttrValue{}
	if v.S != nil {
		s := *v.S
		out.S = &s
	}
	if v.N != nil {
		n := *v.N
		out.N = &n
	}
	if v.B != nil {
		b := make([]byte, len(v.B))
		copy(b, v.B)
		out.B = b
	}
	if v.BOOL != nil {
		b := *v.BOOL
		out.BOOL = &b
	}
	if v.NULL != nil {
		n := *v.NULL
		out.NULL = &n
	}
	if v.L != nil {
		l := make([]AttrValue, len(v.L))
		for i, e := range v.L {
			l[i] = copyAttr(e)
		}
		out.L = l
	}
	if v.M != nil {
		m := make(map[string]AttrValue, len(v.M))
		for k, e := range v.M {
			m[k] = copyAttr(e)
		}
		out.M = m
	}
	if v.SS != nil {
		ss := make([]string, len(v.SS))
		copy(ss, v.SS)
		out.SS = ss
	}
	if v.NS != nil {
		ns := make([]string, len(v.NS))
		copy(ns, v.NS)
		out.NS = ns
	}
	if v.BS != nil {
		bs := make([][]byte, len(v.BS))
		for i, e := range v.BS {
			cp := make([]byte, len(e))
			copy(cp, e)
			bs[i] = cp
		}
		out.BS = bs
	}
	return out
}

func copyItem(item Item) Item {
	if item == nil {
		return nil
	}
	out := make(Item, len(item))
	for k, v := range item {
		out[k] = copyAttr(v)
	}
	return out
}

func copyKeyMap(m map[string][]map[string]AttrValue) map[string][]map[string]AttrValue {
	if m == nil {
		return nil
	}
	out := make(map[string][]map[string]AttrValue, len(m))
	for table, keys := range m {
		cp := make([]map[string]AttrValue, len(keys))
		for i, k := range keys {
			cp[i] = copyItem(Item(k))
		}
		out[table] = cp
	}
	return out
}

var _ Driver = (*FakeDriver)(nil)
var _ Client = (*FakeClient)(nil)
