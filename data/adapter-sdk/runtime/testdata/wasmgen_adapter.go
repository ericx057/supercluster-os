package testdata

import (
	"encoding/binary"
	"encoding/json"

	"github.com/ericx057/supercluster-dataplane/data/adapter-sdk/abi"
	core "github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type adapterResponse struct {
	json []byte
}

func buildAdapterEchoResponses() map[int]adapterResponse {
	type response struct {
		CallID string      `json:"call_id"`
		OK     bool        `json:"ok"`
		Result interface{} `json:"result"`
		Error  interface{} `json:"error"`
	}

	responses := map[int]interface{}{
		int(abi.MethodConnect): response{OK: true, Result: map[string]string{"id": "wasm-echo-conn"}},
		int(abi.MethodPing):    response{OK: true, Result: nil},
		int(abi.MethodHealthCheck): response{OK: true, Result: map[string]interface{}{
			"status":            int(core.HealthHealthy),
			"latency_ms":        1.0,
			"conn_pool_used":    1,
			"conn_pool_max":     8,
			"circuit_state":     int(core.CircuitClosed),
			"last_success_unix": 0,
		}},
		int(abi.MethodClose):        response{OK: true, Result: nil},
		int(abi.MethodIntrospect):   response{OK: true, Result: map[string]interface{}{"tenant_id": "echo-tenant", "source_id": "echo-source", "adapter_id": "echo", "adapter_version": "0.1.0"}},
		int(abi.MethodQuery):        response{OK: true, Result: map[string]interface{}{"result_id": "echo-result-1", "adapter_id": "echo", "adapter_version": "0.1.0", "row_count": 1, "bytes_read": 42}},
		int(abi.MethodMutate):       response{OK: true, Result: map[string]interface{}{"result_id": "echo-mutate-1", "adapter_id": "echo", "adapter_version": "0.1.0", "row_count": 1, "bytes_read": 10}},
		int(abi.MethodCapabilities): response{OK: true, Result: map[string]interface{}{"supports_streaming": false, "supports_transactions": false, "supports_subscriptions": false, "supports_schema_write": false, "supports_aggregation": false, "supports_async_query": false, "max_result_bytes": 0, "max_rows_per_query": 0, "consistency_model": 0}},
		int(abi.MethodID):           response{OK: true, Result: "echo-adapter"},
		int(abi.MethodVersion):      response{OK: true, Result: "0.1.0"},
	}

	out := make(map[int]adapterResponse, len(responses))
	for id, r := range responses {
		b, err := json.Marshal(r)
		if err != nil {
			panic(err)
		}
		out[id] = adapterResponse{json: b}
	}
	return out
}

func AdapterEchoModule() []byte {
	const (
		baseAddr      = 1024
		slotSize      = 512
		slotLenOffset = slotSize - 4
	)

	allResponses := buildAdapterEchoResponses()
	data := make([]byte, 10*slotSize)
	for m := 1; m <= 10; m++ {
		resp := allResponses[m]
		slot := (m - 1) * slotSize
		copy(data[slot:], resp.json)
		n := len(resp.json)
		binary.LittleEndian.PutUint32(data[slot+slotLenOffset:], uint32(n))
	}

	t0 := funcType([]byte{typeI32}, []byte{typeI32})                                     // alloc
	t1 := funcType([]byte{typeI32, typeI32}, []byte{})                                   // free
	t2 := funcType([]byte{typeI32, typeI32, typeI32, typeI32, typeI32}, []byte{typeI32}) // invoke

	typePayload := vec(3, concat(t0, t1, t2))
	typeSec := section(sectionType, typePayload)

	memPayload := vec(1, concat([]byte{0x01}, leb128u32(2), leb128u32(4096)))
	memSec := section(sectionMemory, memPayload)

	funcPayload := vec(3, concat(leb128u32(0), leb128u32(1), leb128u32(2)))
	funcSec := section(sectionFunction, funcPayload)

	exportPayload := vec(4, concat(
		exportEntry("memory", exportMemory, 0),
		exportEntry("alloc", exportFunc, 0),
		exportEntry("free", exportFunc, 1),
		exportEntry("invoke", exportFunc, 2),
	))
	exportSec := section(sectionExport, exportPayload)

	dataSeg := concat(
		[]byte{0x00}, // active segment, memory 0
		[]byte{opI32Const},
		leb128s32(int32(baseAddr)),
		[]byte{opEnd},
		leb128u32(uint32(len(data))),
		data,
	)
	dataSec := wrapDataSection(dataSeg)

	allocBody := codeBody([]byte{opI32Const, 0x20})
	freeBody := codeBody([]byte{opNop})
	invokeBody := codeBody(buildEchoDispatch(baseAddr, slotSize, slotLenOffset))

	codePayload := vec(3, concat(allocBody, freeBody, invokeBody))
	codeSec := section(sectionCode, codePayload)

	// The data section must follow code.
	return concat(wasmHeader(), typeSec, funcSec, memSec, exportSec, codeSec, dataSec)
}

func wrapDataSection(seg []byte) []byte {
	payload := append(leb128u32(1), seg...)
	out := []byte{0x0b}
	out = append(out, leb128u32(uint32(len(payload)))...)
	return append(out, payload...)
}

func AdapterQueryPanicModule() []byte {
	return buildAdapterModuleWithPanicOn(6)
}

func AdapterConnectPanicModule() []byte {
	return buildAdapterModuleWithPanicOn(1)
}

func AdapterPingPanicModule() []byte {
	return buildAdapterModuleWithPanicOn(2)
}

func AdapterHealthCheckPanicModule() []byte {
	return buildAdapterModuleWithPanicOn(3)
}

func AdapterClosePanicModule() []byte {
	return buildAdapterModuleWithPanicOn(4)
}

func AdapterIntrospectPanicModule() []byte {
	return buildAdapterModuleWithPanicOn(5)
}

func AdapterMutatePanicModule() []byte {
	return buildAdapterModuleWithPanicOn(7)
}

func AdapterCapabilitiesPanicModule() []byte {
	return buildAdapterModuleWithPanicOn(8)
}

func buildAdapterModuleWithPanicOn(panicMethodID int) []byte {
	const (
		baseAddr      = 1024
		slotSize      = 512
		slotLenOffset = slotSize - 4
	)

	allResponses := buildAdapterEchoResponses()
	data := make([]byte, 10*slotSize)
	for m := 1; m <= 10; m++ {
		if m == panicMethodID {
			continue
		}
		resp := allResponses[m]
		slot := (m - 1) * slotSize
		copy(data[slot:], resp.json)
		n := len(resp.json)
		binary.LittleEndian.PutUint32(data[slot+slotLenOffset:], uint32(n))
	}

	t0 := funcType([]byte{typeI32}, []byte{typeI32})
	t1 := funcType([]byte{typeI32, typeI32}, []byte{})
	t2 := funcType([]byte{typeI32, typeI32, typeI32, typeI32, typeI32}, []byte{typeI32})

	typePayload := vec(3, concat(t0, t1, t2))
	typeSec := section(sectionType, typePayload)

	memPayload := vec(1, concat([]byte{0x01}, leb128u32(2), leb128u32(4096)))
	memSec := section(sectionMemory, memPayload)

	funcPayload := vec(3, concat(leb128u32(0), leb128u32(1), leb128u32(2)))
	funcSec := section(sectionFunction, funcPayload)

	exportPayload := vec(4, concat(
		exportEntry("memory", exportMemory, 0),
		exportEntry("alloc", exportFunc, 0),
		exportEntry("free", exportFunc, 1),
		exportEntry("invoke", exportFunc, 2),
	))
	exportSec := section(sectionExport, exportPayload)

	dataSeg := concat(
		[]byte{0x00},
		[]byte{opI32Const},
		leb128s32(int32(baseAddr)),
		[]byte{opEnd},
		leb128u32(uint32(len(data))),
		data,
	)
	dataSec := wrapDataSection(dataSeg)

	allocBody := codeBody([]byte{opI32Const, 0x20})
	freeBody := codeBody([]byte{opNop})
	invokeBody := codeBody(buildDispatchWithPanic(baseAddr, slotSize, slotLenOffset, panicMethodID))

	codePayload := vec(3, concat(allocBody, freeBody, invokeBody))
	codeSec := section(sectionCode, codePayload)

	return concat(wasmHeader(), typeSec, funcSec, memSec, exportSec, codeSec, dataSec)
}

func buildDispatchWithPanic(baseAddr, slotSize, slotLenOffset, panicMethodID int) []byte {
	const (
		opI32Eq   = 0x46
		opI32Load = 0x28
	)

	var ops []byte

	for m := 1; m <= 10; m++ {
		ops = append(ops, opLocalGet, 0x00)
		ops = append(ops, opI32Const)
		ops = append(ops, leb128s32(int32(m))...)
		ops = append(ops, opI32Eq)
		ops = append(ops, 0x04, 0x40) // if (blocktype void)

		if m == panicMethodID {
			ops = append(ops, opUnreachable)
		} else {
			respAddr := int32(baseAddr + (m-1)*slotSize)
			lenAddr := int32(baseAddr + (m-1)*slotSize + slotLenOffset)

			ops = append(ops, opLocalGet, 0x03)
			ops = append(ops, opI32Const)
			ops = append(ops, leb128s32(respAddr)...)
			ops = append(ops, opI32Store, 0x02, 0x00)

			ops = append(ops, opLocalGet, 0x04)
			ops = append(ops, opI32Const)
			ops = append(ops, leb128s32(lenAddr)...)
			ops = append(ops, opI32Load, 0x02, 0x00)
			ops = append(ops, opI32Store, 0x02, 0x00)

			ops = append(ops, opI32Const, 0x00)
			ops = append(ops, opReturn)
		}

		ops = append(ops, opEnd)
	}

	ops = append(ops, opI32Const, 0x00)
	return ops
}

func AdapterErrorResponseModule() []byte {
	const (
		baseAddr      = 1024
		slotSize      = 512
		slotLenOffset = slotSize - 4
	)

	type response struct {
		CallID string      `json:"call_id"`
		OK     bool        `json:"ok"`
		Result interface{} `json:"result"`
		Error  interface{} `json:"error"`
	}

	allResponses := buildAdapterEchoResponses()
	data := make([]byte, 10*slotSize)

	for m := 1; m <= 10; m++ {
		var raw []byte
		if m == 6 {
			errResp := response{
				OK: false,
				Error: map[string]interface{}{
					"code":      "PERMISSION_DENIED",
					"code_int":  1,
					"message":   "access denied",
					"retryable": false,
				},
			}
			var marshalErr error
			raw, marshalErr = jsonMarshal(errResp)
			if marshalErr != nil {
				panic(marshalErr)
			}
		} else {
			raw = allResponses[m].json
		}
		slot := (m - 1) * slotSize
		copy(data[slot:], raw)
		n := len(raw)
		binary.LittleEndian.PutUint32(data[slot+slotLenOffset:], uint32(n))
	}

	t0 := funcType([]byte{typeI32}, []byte{typeI32})
	t1 := funcType([]byte{typeI32, typeI32}, []byte{})
	t2 := funcType([]byte{typeI32, typeI32, typeI32, typeI32, typeI32}, []byte{typeI32})

	typePayload := vec(3, concat(t0, t1, t2))
	typeSec := section(sectionType, typePayload)

	memPayload := vec(1, concat([]byte{0x01}, leb128u32(2), leb128u32(4096)))
	memSec := section(sectionMemory, memPayload)

	funcPayload := vec(3, concat(leb128u32(0), leb128u32(1), leb128u32(2)))
	funcSec := section(sectionFunction, funcPayload)

	exportPayload := vec(4, concat(
		exportEntry("memory", exportMemory, 0),
		exportEntry("alloc", exportFunc, 0),
		exportEntry("free", exportFunc, 1),
		exportEntry("invoke", exportFunc, 2),
	))
	exportSec := section(sectionExport, exportPayload)

	dataSeg := concat(
		[]byte{0x00},
		[]byte{opI32Const},
		leb128s32(int32(baseAddr)),
		[]byte{opEnd},
		leb128u32(uint32(len(data))),
		data,
	)
	dataSec := wrapDataSection(dataSeg)

	allocBody := codeBody([]byte{opI32Const, 0x20})
	freeBody := codeBody([]byte{opNop})
	invokeBody := codeBody(buildEchoDispatch(baseAddr, slotSize, slotLenOffset))

	codePayload := vec(3, concat(allocBody, freeBody, invokeBody))
	codeSec := section(sectionCode, codePayload)

	return concat(wasmHeader(), typeSec, funcSec, memSec, exportSec, codeSec, dataSec)
}

func AdapterAllCapsModule() []byte {
	const (
		baseAddr      = 1024
		slotSize      = 512
		slotLenOffset = slotSize - 4
	)

	type response struct {
		CallID string      `json:"call_id"`
		OK     bool        `json:"ok"`
		Result interface{} `json:"result"`
		Error  interface{} `json:"error"`
	}

	allResponses := buildAdapterEchoResponses()

	capsResp := response{
		OK: true,
		Result: map[string]interface{}{
			"supports_streaming":     true,
			"supports_transactions":  true,
			"supports_subscriptions": true,
			"supports_schema_write":  false,
			"supports_aggregation":   false,
			"supports_async_query":   false,
			"max_result_bytes":       0,
			"max_rows_per_query":     0,
			"consistency_model":      0,
		},
	}
	capsJSON, err := json.Marshal(capsResp)
	if err != nil {
		panic(err)
	}

	data := make([]byte, 10*slotSize)
	for m := 1; m <= 10; m++ {
		slot := (m - 1) * slotSize
		var raw []byte
		if m == 8 {
			raw = capsJSON
		} else {
			raw = allResponses[m].json
		}
		copy(data[slot:], raw)
		n := len(raw)
		binary.LittleEndian.PutUint32(data[slot+slotLenOffset:], uint32(n))
	}

	t0 := funcType([]byte{typeI32}, []byte{typeI32})
	t1 := funcType([]byte{typeI32, typeI32}, []byte{})
	t2 := funcType([]byte{typeI32, typeI32, typeI32, typeI32, typeI32}, []byte{typeI32})

	typePayload := vec(3, concat(t0, t1, t2))
	typeSec := section(sectionType, typePayload)

	memPayload := vec(1, concat([]byte{0x01}, leb128u32(2), leb128u32(4096)))
	memSec := section(sectionMemory, memPayload)

	funcPayload := vec(3, concat(leb128u32(0), leb128u32(1), leb128u32(2)))
	funcSec := section(sectionFunction, funcPayload)

	exportPayload := vec(4, concat(
		exportEntry("memory", exportMemory, 0),
		exportEntry("alloc", exportFunc, 0),
		exportEntry("free", exportFunc, 1),
		exportEntry("invoke", exportFunc, 2),
	))
	exportSec := section(sectionExport, exportPayload)

	dataSeg := concat(
		[]byte{0x00},
		[]byte{opI32Const},
		leb128s32(int32(baseAddr)),
		[]byte{opEnd},
		leb128u32(uint32(len(data))),
		data,
	)
	dataSec := wrapDataSection(dataSeg)

	allocBody := codeBody([]byte{opI32Const, 0x20})
	freeBody := codeBody([]byte{opNop})
	invokeBody := codeBody(buildEchoDispatch(baseAddr, slotSize, slotLenOffset))

	codePayload := vec(3, concat(allocBody, freeBody, invokeBody))
	codeSec := section(sectionCode, codePayload)

	return concat(wasmHeader(), typeSec, funcSec, memSec, exportSec, codeSec, dataSec)
}

func AdapterMetaIDErrorModule() []byte {
	return buildMetaErrorModule(9)
}

func AdapterMetaVersionErrorModule() []byte {
	return buildMetaErrorModule(10)
}

func AdapterMetaCapsErrorModule() []byte {
	return buildMetaErrorModule(8)
}

func buildMetaErrorModule(errorMethodID int) []byte {
	const (
		baseAddr      = 1024
		slotSize      = 512
		slotLenOffset = slotSize - 4
	)

	type response struct {
		CallID string      `json:"call_id"`
		OK     bool        `json:"ok"`
		Result interface{} `json:"result"`
		Error  interface{} `json:"error"`
	}

	allResponses := buildAdapterEchoResponses()
	data := make([]byte, 10*slotSize)

	for m := 1; m <= 10; m++ {
		var raw []byte
		if m == errorMethodID {
			errResp := response{
				OK: false,
				Error: map[string]interface{}{
					"code":      "INIT_ERROR",
					"code_int":  23,
					"message":   "simulated metadata error",
					"retryable": false,
				},
			}
			var marshalErr error
			raw, marshalErr = json.Marshal(errResp)
			if marshalErr != nil {
				panic(marshalErr)
			}
		} else {
			raw = allResponses[m].json
		}
		slot := (m - 1) * slotSize
		copy(data[slot:], raw)
		n := len(raw)
		binary.LittleEndian.PutUint32(data[slot+slotLenOffset:], uint32(n))
	}

	t0 := funcType([]byte{typeI32}, []byte{typeI32})
	t1 := funcType([]byte{typeI32, typeI32}, []byte{})
	t2 := funcType([]byte{typeI32, typeI32, typeI32, typeI32, typeI32}, []byte{typeI32})

	typePayload := vec(3, concat(t0, t1, t2))
	typeSec := section(sectionType, typePayload)

	memPayload := vec(1, concat([]byte{0x01}, leb128u32(2), leb128u32(4096)))
	memSec := section(sectionMemory, memPayload)

	funcPayload := vec(3, concat(leb128u32(0), leb128u32(1), leb128u32(2)))
	funcSec := section(sectionFunction, funcPayload)

	exportPayload := vec(4, concat(
		exportEntry("memory", exportMemory, 0),
		exportEntry("alloc", exportFunc, 0),
		exportEntry("free", exportFunc, 1),
		exportEntry("invoke", exportFunc, 2),
	))
	exportSec := section(sectionExport, exportPayload)

	dataSeg := concat(
		[]byte{0x00},
		[]byte{opI32Const},
		leb128s32(int32(baseAddr)),
		[]byte{opEnd},
		leb128u32(uint32(len(data))),
		data,
	)
	dataSec := wrapDataSection(dataSeg)

	allocBody := codeBody([]byte{opI32Const, 0x20})
	freeBody := codeBody([]byte{opNop})
	invokeBody := codeBody(buildEchoDispatch(baseAddr, slotSize, slotLenOffset))

	codePayload := vec(3, concat(allocBody, freeBody, invokeBody))
	codeSec := section(sectionCode, codePayload)

	return concat(wasmHeader(), typeSec, funcSec, memSec, exportSec, codeSec, dataSec)
}

func AdapterConnectStringIDModule() []byte {
	const (
		baseAddr      = 1024
		slotSize      = 512
		slotLenOffset = slotSize - 4
	)

	type response struct {
		CallID string      `json:"call_id"`
		OK     bool        `json:"ok"`
		Result interface{} `json:"result"`
		Error  interface{} `json:"error"`
	}

	allResponses := buildAdapterEchoResponses()
	data := make([]byte, 10*slotSize)

	for m := 1; m <= 10; m++ {
		var raw []byte
		if m == 1 {
			connResp := response{
				OK:     true,
				Result: "string-conn-id",
			}
			var marshalErr error
			raw, marshalErr = json.Marshal(connResp)
			if marshalErr != nil {
				panic(marshalErr)
			}
		} else {
			raw = allResponses[m].json
		}
		slot := (m - 1) * slotSize
		copy(data[slot:], raw)
		n := len(raw)
		binary.LittleEndian.PutUint32(data[slot+slotLenOffset:], uint32(n))
	}

	t0 := funcType([]byte{typeI32}, []byte{typeI32})
	t1 := funcType([]byte{typeI32, typeI32}, []byte{})
	t2 := funcType([]byte{typeI32, typeI32, typeI32, typeI32, typeI32}, []byte{typeI32})

	typePayload := vec(3, concat(t0, t1, t2))
	typeSec := section(sectionType, typePayload)

	memPayload := vec(1, concat([]byte{0x01}, leb128u32(2), leb128u32(4096)))
	memSec := section(sectionMemory, memPayload)

	funcPayload := vec(3, concat(leb128u32(0), leb128u32(1), leb128u32(2)))
	funcSec := section(sectionFunction, funcPayload)

	exportPayload := vec(4, concat(
		exportEntry("memory", exportMemory, 0),
		exportEntry("alloc", exportFunc, 0),
		exportEntry("free", exportFunc, 1),
		exportEntry("invoke", exportFunc, 2),
	))
	exportSec := section(sectionExport, exportPayload)

	dataSeg := concat(
		[]byte{0x00},
		[]byte{opI32Const},
		leb128s32(int32(baseAddr)),
		[]byte{opEnd},
		leb128u32(uint32(len(data))),
		data,
	)
	dataSec := wrapDataSection(dataSeg)

	allocBody := codeBody([]byte{opI32Const, 0x20})
	freeBody := codeBody([]byte{opNop})
	invokeBody := codeBody(buildEchoDispatch(baseAddr, slotSize, slotLenOffset))

	codePayload := vec(3, concat(allocBody, freeBody, invokeBody))
	codeSec := section(sectionCode, codePayload)

	return concat(wasmHeader(), typeSec, funcSec, memSec, exportSec, codeSec, dataSec)
}

func AdapterConnectEmptyResultModule() []byte {
	const (
		baseAddr      = 1024
		slotSize      = 512
		slotLenOffset = slotSize - 4
	)

	type response struct {
		CallID string      `json:"call_id"`
		OK     bool        `json:"ok"`
		Result interface{} `json:"result"`
		Error  interface{} `json:"error"`
	}

	allResponses := buildAdapterEchoResponses()
	data := make([]byte, 10*slotSize)

	for m := 1; m <= 10; m++ {
		var raw []byte
		if m == 1 {
			connResp := response{OK: true, Result: nil}
			var marshalErr error
			raw, marshalErr = json.Marshal(connResp)
			if marshalErr != nil {
				panic(marshalErr)
			}
		} else {
			raw = allResponses[m].json
		}
		slot := (m - 1) * slotSize
		copy(data[slot:], raw)
		n := len(raw)
		binary.LittleEndian.PutUint32(data[slot+slotLenOffset:], uint32(n))
	}

	t0 := funcType([]byte{typeI32}, []byte{typeI32})
	t1 := funcType([]byte{typeI32, typeI32}, []byte{})
	t2 := funcType([]byte{typeI32, typeI32, typeI32, typeI32, typeI32}, []byte{typeI32})

	typePayload := vec(3, concat(t0, t1, t2))
	typeSec := section(sectionType, typePayload)

	memPayload := vec(1, concat([]byte{0x01}, leb128u32(2), leb128u32(4096)))
	memSec := section(sectionMemory, memPayload)

	funcPayload := vec(3, concat(leb128u32(0), leb128u32(1), leb128u32(2)))
	funcSec := section(sectionFunction, funcPayload)

	exportPayload := vec(4, concat(
		exportEntry("memory", exportMemory, 0),
		exportEntry("alloc", exportFunc, 0),
		exportEntry("free", exportFunc, 1),
		exportEntry("invoke", exportFunc, 2),
	))
	exportSec := section(sectionExport, exportPayload)

	dataSeg := concat(
		[]byte{0x00},
		[]byte{opI32Const},
		leb128s32(int32(baseAddr)),
		[]byte{opEnd},
		leb128u32(uint32(len(data))),
		data,
	)
	dataSec := wrapDataSection(dataSeg)

	allocBody := codeBody([]byte{opI32Const, 0x20})
	freeBody := codeBody([]byte{opNop})
	invokeBody := codeBody(buildEchoDispatch(baseAddr, slotSize, slotLenOffset))

	codePayload := vec(3, concat(allocBody, freeBody, invokeBody))
	codeSec := section(sectionCode, codePayload)

	return concat(wasmHeader(), typeSec, funcSec, memSec, exportSec, codeSec, dataSec)
}

func AdapterConnectErrorModule() []byte { return buildMethodErrorModule(1) }

func AdapterPingErrorModule() []byte { return buildMethodErrorModule(2) }

func AdapterHealthCheckErrorModule() []byte { return buildMethodErrorModule(3) }

func AdapterCloseErrorModule() []byte { return buildMethodErrorModule(4) }

func AdapterIntrospectErrorModule() []byte { return buildMethodErrorModule(5) }

func AdapterMutateErrorModule() []byte { return buildMethodErrorModule(7) }

func buildMethodErrorModule(errorMethodID int) []byte {
	const (
		baseAddr      = 1024
		slotSize      = 512
		slotLenOffset = slotSize - 4
	)

	type response struct {
		CallID string      `json:"call_id"`
		OK     bool        `json:"ok"`
		Result interface{} `json:"result"`
		Error  interface{} `json:"error"`
	}

	allResponses := buildAdapterEchoResponses()
	data := make([]byte, 10*slotSize)

	for m := 1; m <= 10; m++ {
		var raw []byte
		if m == errorMethodID {
			errResp := response{
				OK: false,
				Error: map[string]interface{}{
					"code":      "PERMISSION_DENIED",
					"code_int":  1,
					"message":   "simulated operation error",
					"retryable": false,
				},
			}
			var marshalErr error
			raw, marshalErr = json.Marshal(errResp)
			if marshalErr != nil {
				panic(marshalErr)
			}
		} else {
			raw = allResponses[m].json
		}
		slot := (m - 1) * slotSize
		copy(data[slot:], raw)
		n := len(raw)
		binary.LittleEndian.PutUint32(data[slot+slotLenOffset:], uint32(n))
	}

	t0 := funcType([]byte{typeI32}, []byte{typeI32})
	t1 := funcType([]byte{typeI32, typeI32}, []byte{})
	t2 := funcType([]byte{typeI32, typeI32, typeI32, typeI32, typeI32}, []byte{typeI32})

	typePayload := vec(3, concat(t0, t1, t2))
	typeSec := section(sectionType, typePayload)

	memPayload := vec(1, concat([]byte{0x01}, leb128u32(2), leb128u32(4096)))
	memSec := section(sectionMemory, memPayload)

	funcPayload := vec(3, concat(leb128u32(0), leb128u32(1), leb128u32(2)))
	funcSec := section(sectionFunction, funcPayload)

	exportPayload := vec(4, concat(
		exportEntry("memory", exportMemory, 0),
		exportEntry("alloc", exportFunc, 0),
		exportEntry("free", exportFunc, 1),
		exportEntry("invoke", exportFunc, 2),
	))
	exportSec := section(sectionExport, exportPayload)

	dataSeg := concat(
		[]byte{0x00},
		[]byte{opI32Const},
		leb128s32(int32(baseAddr)),
		[]byte{opEnd},
		leb128u32(uint32(len(data))),
		data,
	)
	dataSec := wrapDataSection(dataSeg)

	allocBody := codeBody([]byte{opI32Const, 0x20})
	freeBody := codeBody([]byte{opNop})
	invokeBody := codeBody(buildEchoDispatch(baseAddr, slotSize, slotLenOffset))

	codePayload := vec(3, concat(allocBody, freeBody, invokeBody))
	codeSec := section(sectionCode, codePayload)

	return concat(wasmHeader(), typeSec, funcSec, memSec, exportSec, codeSec, dataSec)
}

func AdapterBadJSONResultModule(badMethodID int) []byte {
	const (
		baseAddr      = 1024
		slotSize      = 512
		slotLenOffset = slotSize - 4
	)

	type response struct {
		CallID string      `json:"call_id"`
		OK     bool        `json:"ok"`
		Result interface{} `json:"result"`
		Error  interface{} `json:"error"`
	}

	allResponses := buildAdapterEchoResponses()
	data := make([]byte, 10*slotSize)

	for m := 1; m <= 10; m++ {
		var raw []byte
		if m == badMethodID {
			okResp := response{
				OK:     true,
				Result: "placeholder",
			}
			base, marshalErr := json.Marshal(okResp)
			if marshalErr != nil {
				panic(marshalErr)
			}
			raw = append([]byte(nil), base...)
			placeholder := []byte(`"placeholder"`)
			idx := 0
			for i := 0; i+len(placeholder) <= len(raw); i++ {
				match := true
				for j := 0; j < len(placeholder); j++ {
					if raw[i+j] != placeholder[j] {
						match = false
						break
					}
				}
				if match {
					idx = i
					break
				}
			}
			replacement := []byte(`{invalid-json`)
			patched := make([]byte, 0, len(raw)-len(placeholder)+len(replacement))
			patched = append(patched, raw[:idx]...)
			patched = append(patched, replacement...)
			patched = append(patched, raw[idx+len(placeholder):]...)
			raw = patched
		} else {
			raw = allResponses[m].json
		}
		slot := (m - 1) * slotSize
		copy(data[slot:], raw)
		n := len(raw)
		binary.LittleEndian.PutUint32(data[slot+slotLenOffset:], uint32(n))
	}

	t0 := funcType([]byte{typeI32}, []byte{typeI32})
	t1 := funcType([]byte{typeI32, typeI32}, []byte{})
	t2 := funcType([]byte{typeI32, typeI32, typeI32, typeI32, typeI32}, []byte{typeI32})

	typePayload := vec(3, concat(t0, t1, t2))
	typeSec := section(sectionType, typePayload)

	memPayload := vec(1, concat([]byte{0x01}, leb128u32(2), leb128u32(4096)))
	memSec := section(sectionMemory, memPayload)

	funcPayload := vec(3, concat(leb128u32(0), leb128u32(1), leb128u32(2)))
	funcSec := section(sectionFunction, funcPayload)

	exportPayload := vec(4, concat(
		exportEntry("memory", exportMemory, 0),
		exportEntry("alloc", exportFunc, 0),
		exportEntry("free", exportFunc, 1),
		exportEntry("invoke", exportFunc, 2),
	))
	exportSec := section(sectionExport, exportPayload)

	dataSeg := concat(
		[]byte{0x00},
		[]byte{opI32Const},
		leb128s32(int32(baseAddr)),
		[]byte{opEnd},
		leb128u32(uint32(len(data))),
		data,
	)
	dataSec := wrapDataSection(dataSeg)

	allocBody := codeBody([]byte{opI32Const, 0x20})
	freeBody := codeBody([]byte{opNop})
	invokeBody := codeBody(buildEchoDispatch(baseAddr, slotSize, slotLenOffset))

	codePayload := vec(3, concat(allocBody, freeBody, invokeBody))
	codeSec := section(sectionCode, codePayload)

	return concat(wasmHeader(), typeSec, funcSec, memSec, exportSec, codeSec, dataSec)
}

func AdapterVersionedModule(id, version string) []byte {
	const (
		baseAddr      = 1024
		slotSize      = 512
		slotLenOffset = slotSize - 4
	)

	type response struct {
		CallID string      `json:"call_id"`
		OK     bool        `json:"ok"`
		Result interface{} `json:"result"`
		Error  interface{} `json:"error"`
	}

	allResponses := buildAdapterEchoResponses()

	idResp := response{OK: true, Result: id}
	idJSON, err := json.Marshal(idResp)
	if err != nil {
		panic(err)
	}

	verResp := response{OK: true, Result: version}
	verJSON, err := json.Marshal(verResp)
	if err != nil {
		panic(err)
	}

	data := make([]byte, 10*slotSize)
	for m := 1; m <= 10; m++ {
		slot := (m - 1) * slotSize
		var raw []byte
		switch m {
		case 9:
			raw = idJSON
		case 10:
			raw = verJSON
		default:
			raw = allResponses[m].json
		}
		copy(data[slot:], raw)
		n := len(raw)
		binary.LittleEndian.PutUint32(data[slot+slotLenOffset:], uint32(n))
	}

	t0 := funcType([]byte{typeI32}, []byte{typeI32})
	t1 := funcType([]byte{typeI32, typeI32}, []byte{})
	t2 := funcType([]byte{typeI32, typeI32, typeI32, typeI32, typeI32}, []byte{typeI32})

	typePayload := vec(3, concat(t0, t1, t2))
	typeSec := section(sectionType, typePayload)

	memPayload := vec(1, concat([]byte{0x01}, leb128u32(2), leb128u32(4096)))
	memSec := section(sectionMemory, memPayload)

	funcPayload := vec(3, concat(leb128u32(0), leb128u32(1), leb128u32(2)))
	funcSec := section(sectionFunction, funcPayload)

	exportPayload := vec(4, concat(
		exportEntry("memory", exportMemory, 0),
		exportEntry("alloc", exportFunc, 0),
		exportEntry("free", exportFunc, 1),
		exportEntry("invoke", exportFunc, 2),
	))
	exportSec := section(sectionExport, exportPayload)

	dataSeg := concat(
		[]byte{0x00},
		[]byte{opI32Const},
		leb128s32(int32(baseAddr)),
		[]byte{opEnd},
		leb128u32(uint32(len(data))),
		data,
	)
	dataSec := wrapDataSection(dataSeg)

	allocBody := codeBody([]byte{opI32Const, 0x20})
	freeBody := codeBody([]byte{opNop})
	invokeBody := codeBody(buildEchoDispatch(baseAddr, slotSize, slotLenOffset))

	codePayload := vec(3, concat(allocBody, freeBody, invokeBody))
	codeSec := section(sectionCode, codePayload)

	return concat(wasmHeader(), typeSec, funcSec, memSec, exportSec, codeSec, dataSec)
}

var jsonMarshal = json.Marshal

func buildEchoDispatch(baseAddr, slotSize, slotLenOffset int) []byte {
	const (
		opI32Eq   = 0x46
		opI32Load = 0x28
	)

	var ops []byte

	for m := 1; m <= 10; m++ {
		respAddr := int32(baseAddr + (m-1)*slotSize)
		lenAddr := int32(baseAddr + (m-1)*slotSize + slotLenOffset)

		ops = append(ops,
			opLocalGet, 0x00,
		)
		ops = append(ops, opI32Const)
		ops = append(ops, leb128s32(int32(m))...)
		ops = append(ops, opI32Eq)
		ops = append(ops, 0x04, 0x40) // if (blocktype void)

		ops = append(ops, opLocalGet, 0x03)
		ops = append(ops, opI32Const)
		ops = append(ops, leb128s32(respAddr)...)
		ops = append(ops, opI32Store, 0x02, 0x00)

		ops = append(ops, opLocalGet, 0x04)
		ops = append(ops, opI32Const)
		ops = append(ops, leb128s32(lenAddr)...)
		ops = append(ops, opI32Load, 0x02, 0x00)
		ops = append(ops, opI32Store, 0x02, 0x00)

		ops = append(ops, opI32Const, 0x00)
		ops = append(ops, opReturn)

		ops = append(ops, opEnd)
	}

	ops = append(ops, opI32Const, 0x00)
	return ops
}
