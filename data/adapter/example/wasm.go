package example

import (
	"encoding/binary"
	"encoding/json"

	"github.com/ericx057/supercluster-dataplane/data/adapter-sdk/abi"
	core "github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

const (
	adapterID      = "example"
	adapterVersion = "v1.0.0"

	// Every method from Connect through Version gets one fixed-size response slot.
	methodCount   = int(abi.MethodVersion)
	dataBaseAddr  = 1024
	slotSize      = 512
	slotLenOffset = slotSize - 4

	// The host never calls alloc on this static module, so alloc returns a fixed scratch address.
	allocScratchAddr = 0x20
	initialMemPages  = 2
	maxMemPages      = 4096
)

func ReferenceModule() []byte {
	data := buildExampleData()
	return buildModule(data)
}

type response struct {
	CallID string      `json:"call_id"`
	OK     bool        `json:"ok"`
	Result interface{} `json:"result"`
	Error  interface{} `json:"error"`
}

// buildExampleData lays out one slot per method ID; the last 4 bytes of each slot hold the
// response's little-endian length.
func buildExampleData() []byte {
	blobs := buildExampleResponses()

	data := make([]byte, methodCount*slotSize)
	for method := 1; method <= methodCount; method++ {
		raw := blobs[method]
		slot := (method - 1) * slotSize
		copy(data[slot:], raw)
		binary.LittleEndian.PutUint32(data[slot+slotLenOffset:], uint32(len(raw)))
	}
	return data
}

func buildExampleResponses() map[int][]byte {
	type healthResult struct {
		Status          int     `json:"status"`
		LatencyMs       float64 `json:"latency_ms"`
		ConnPoolUsed    int     `json:"conn_pool_used"`
		ConnPoolMax     int     `json:"conn_pool_max"`
		CircuitState    int     `json:"circuit_state"`
		LastSuccessUnix int64   `json:"last_success_unix"`
	}

	type schemaColumn struct {
		Name     string `json:"name"`
		DataType string `json:"data_type"`
		Nullable bool   `json:"nullable"`
	}

	type schemaObject struct {
		Name    string         `json:"name"`
		Kind    string         `json:"kind"`
		Columns []schemaColumn `json:"columns,omitempty"`
	}

	type schemaResult struct {
		TenantID       string         `json:"tenant_id"`
		SourceID       string         `json:"source_id"`
		AdapterID      string         `json:"adapter_id"`
		AdapterVersion string         `json:"adapter_version"`
		SchemaVersion  int64          `json:"schema_version,omitempty"`
		RefreshedAt    string         `json:"refreshed_at"`
		Objects        []schemaObject `json:"objects,omitempty"`
	}

	type queryResult struct {
		ResultID       string `json:"result_id"`
		AdapterID      string `json:"adapter_id"`
		AdapterVersion string `json:"adapter_version"`
		RowCount       int64  `json:"row_count"`
		BytesRead      int64  `json:"bytes_read"`
	}

	type capsResult struct {
		SupportsStreaming     bool  `json:"supports_streaming"`
		SupportsTransactions  bool  `json:"supports_transactions"`
		SupportsSubscriptions bool  `json:"supports_subscriptions"`
		SupportsSchemaWrite   bool  `json:"supports_schema_write"`
		SupportsAggregation   bool  `json:"supports_aggregation"`
		SupportsAsyncQuery    bool  `json:"supports_async_query"`
		MaxResultBytes        int64 `json:"max_result_bytes"`
		MaxRowsPerQuery       int64 `json:"max_rows_per_query"`
		ConsistencyModel      int   `json:"consistency_model"`
	}

	rawResponses := map[int]interface{}{
		int(abi.MethodConnect): response{OK: true, Result: map[string]string{"id": "example-conn"}},

		int(abi.MethodPing): response{OK: true, Result: nil},

		// HealthCheck: Degraded, not Healthy, so a closed connection never reports Healthy.
		int(abi.MethodHealthCheck): response{OK: true, Result: healthResult{
			Status:       int(core.HealthDegraded),
			LatencyMs:    1.0,
			ConnPoolUsed: 1,
			ConnPoolMax:  8,
			CircuitState: int(core.CircuitClosed),
		}},

		int(abi.MethodClose): response{OK: true, Result: nil},

		int(abi.MethodIntrospect): response{OK: true, Result: schemaResult{
			TenantID:       "echo-tenant",
			SourceID:       "echo-source",
			AdapterID:      adapterID,
			AdapterVersion: adapterVersion,
			// A fixed RFC3339 time keeps the schema deterministic.
			RefreshedAt: "2026-01-01T00:00:00Z",
			Objects: []schemaObject{
				{
					Name: "kv",
					Kind: "table",
					Columns: []schemaColumn{
						{Name: "key", DataType: "string", Nullable: false},
						{Name: "value", DataType: "string", Nullable: true},
					},
				},
			},
		}},

		int(abi.MethodQuery): response{OK: true, Result: queryResult{
			ResultID:       "example-result-1",
			AdapterID:      adapterID,
			AdapterVersion: adapterVersion,
			RowCount:       3,
			BytesRead:      120,
		}},

		int(abi.MethodMutate): response{OK: true, Result: queryResult{
			ResultID:       "example-mutate-1",
			AdapterID:      adapterID,
			AdapterVersion: adapterVersion,
			RowCount:       1,
			BytesRead:      24,
		}},

		int(abi.MethodCapabilities): response{OK: true, Result: capsResult{
			SupportsStreaming:     false,
			SupportsTransactions:  false,
			SupportsSubscriptions: false,
			SupportsSchemaWrite:   false,
			SupportsAggregation:   false,
			SupportsAsyncQuery:    false,
			MaxResultBytes:        0,
			MaxRowsPerQuery:       0,
			ConsistencyModel:      0,
		}},

		int(abi.MethodID): response{OK: true, Result: adapterID},

		int(abi.MethodVersion): response{OK: true, Result: adapterVersion},
	}

	out := make(map[int][]byte, len(rawResponses))
	for method, resp := range rawResponses {
		encoded, err := json.Marshal(resp)
		if err != nil {
			panic(err)
		}
		out[method] = encoded
	}
	return out
}

func buildModule(data []byte) []byte {
	allocType := funcType([]byte{typeI32}, []byte{typeI32})
	freeType := funcType([]byte{typeI32, typeI32}, []byte{})
	invokeType := funcType([]byte{typeI32, typeI32, typeI32, typeI32, typeI32}, []byte{typeI32})
	typeSec := section(sectionType, vec(3, concat(allocType, freeType, invokeType)))

	memSec := section(sectionMemory, vec(1, concat([]byte{limitsHasMax}, leb128u32(initialMemPages), leb128u32(maxMemPages))))

	funcSec := section(sectionFunction, vec(3, concat(leb128u32(0), leb128u32(1), leb128u32(2))))

	exportSec := section(sectionExport, vec(4, concat(
		exportEntry("memory", exportMemory, 0),
		exportEntry("alloc", exportFunc, 0),
		exportEntry("free", exportFunc, 1),
		exportEntry("invoke", exportFunc, 2),
	)))

	dataSeg := concat(
		[]byte{0x00}, // active segment, memory 0
		[]byte{opI32Const},
		leb128s32(int32(dataBaseAddr)),
		[]byte{opEnd},
		leb128u32(uint32(len(data))),
		data,
	)
	dataSec := wrapDataSection(dataSeg)

	allocBody := codeBody([]byte{opI32Const, allocScratchAddr})
	freeBody := codeBody([]byte{opNop})
	invokeBody := codeBody(buildDispatch())

	codeSec := section(sectionCode, vec(3, concat(allocBody, freeBody, invokeBody)))

	// Section order per the WASM spec; unused sections are omitted.
	return concat(wasmHeader(), typeSec, funcSec, memSec, exportSec, codeSec, dataSec)
}

// buildDispatch emits the body of
// invoke(method i32, in_ptr i32, in_len i32, out_ptr_ptr i32, out_len_ptr i32) -> i32.
func buildDispatch() []byte {
	const (
		opI32Eq   = 0x46
		opI32Load = 0x28

		localMethod    = 0x00
		localOutPtrPtr = 0x03
		localOutLenPtr = 0x04
	)

	var ops []byte

	for method := 1; method <= methodCount; method++ {
		respAddr := int32(dataBaseAddr + (method-1)*slotSize)
		lenAddr := respAddr + slotLenOffset

		ops = append(ops, opLocalGet, localMethod)
		ops = append(ops, opI32Const)
		ops = append(ops, leb128s32(int32(method))...)
		ops = append(ops, opI32Eq)
		ops = append(ops, opIf, blockTypeVoid)

		// *out_ptr_ptr = respAddr
		ops = append(ops, opLocalGet, localOutPtrPtr)
		ops = append(ops, opI32Const)
		ops = append(ops, leb128s32(respAddr)...)
		ops = append(ops, opI32Store, 0x02, 0x00)

		// *out_len_ptr = i32.load(lenAddr)
		ops = append(ops, opLocalGet, localOutLenPtr)
		ops = append(ops, opI32Const)
		ops = append(ops, leb128s32(lenAddr)...)
		ops = append(ops, opI32Load, 0x02, 0x00)
		ops = append(ops, opI32Store, 0x02, 0x00)

		ops = append(ops, opI32Const, 0x00) // return value 0 = success
		ops = append(ops, opReturn)

		ops = append(ops, opEnd) // end if
	}

	// Unknown method: return 0 with no output, which the host treats as an empty response.
	ops = append(ops, opI32Const, 0x00)
	return ops
}

func wrapDataSection(seg []byte) []byte {
	payload := append(leb128u32(1), seg...)
	out := []byte{sectionData}
	out = append(out, leb128u32(uint32(len(payload)))...)
	return append(out, payload...)
}

// Self-contained binary encoding helpers so this package has no testdata dependency.

const (
	// Section IDs per WebAssembly Core Specification §5.5.
	sectionType     = 0x01
	sectionFunction = 0x03
	sectionMemory   = 0x05
	sectionExport   = 0x07
	sectionCode     = 0x0a
	sectionData     = 0x0b

	typeI32       = 0x7f
	funcTypeForm  = 0x60
	blockTypeVoid = 0x40
	limitsHasMax  = 0x01

	exportFunc   = 0x00
	exportMemory = 0x02

	opIf       = 0x04
	opEnd      = 0x0b
	opNop      = 0x01
	opReturn   = 0x0f
	opLocalGet = 0x20
	opI32Const = 0x41
	opI32Store = 0x36
)

const (
	leb128PayloadMask = 0x7f
	leb128Continue    = 0x80
	leb128SignBit     = 0x40
)

func leb128u32(n uint32) []byte {
	if n == 0 {
		return []byte{0x00}
	}
	var out []byte
	for n != 0 {
		b := byte(n & leb128PayloadMask)
		n >>= 7
		if n != 0 {
			b |= leb128Continue
		}
		out = append(out, b)
	}
	return out
}

func leb128s32(n int32) []byte {
	var out []byte
	more := true
	for more {
		b := byte(n & leb128PayloadMask)
		n >>= 7
		signBitSet := b&leb128SignBit != 0
		remainderIsSignExtension := (n == 0 && !signBitSet) || (n == -1 && signBitSet)
		if remainderIsSignExtension {
			more = false
		} else {
			b |= leb128Continue
		}
		out = append(out, b)
	}
	return out
}

func strBytes(s string) []byte {
	b := []byte(s)
	return append(leb128u32(uint32(len(b))), b...)
}

func section(id byte, payload []byte) []byte {
	out := []byte{id}
	out = append(out, leb128u32(uint32(len(payload)))...)
	return append(out, payload...)
}

func vec(count uint32, items []byte) []byte {
	return append(leb128u32(count), items...)
}

func wasmHeader() []byte {
	return []byte{0x00, 0x61, 0x73, 0x6d, 0x01, 0x00, 0x00, 0x00}
}

func funcType(params, results []byte) []byte {
	out := []byte{funcTypeForm}
	out = append(out, leb128u32(uint32(len(params)))...)
	out = append(out, params...)
	out = append(out, leb128u32(uint32(len(results)))...)
	return append(out, results...)
}

func codeBody(ops []byte) []byte {
	body := []byte{0x00} // local declaration count = 0
	body = append(body, ops...)
	body = append(body, opEnd)
	return append(leb128u32(uint32(len(body))), body...)
}

func exportEntry(name string, kind byte, idx uint32) []byte {
	out := strBytes(name)
	out = append(out, kind)
	return append(out, leb128u32(idx)...)
}

func concat(slices ...[]byte) []byte {
	var total int
	for _, s := range slices {
		total += len(s)
	}
	out := make([]byte, 0, total)
	for _, s := range slices {
		out = append(out, s...)
	}
	return out
}
