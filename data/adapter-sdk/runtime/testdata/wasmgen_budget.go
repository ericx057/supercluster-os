package testdata

import "encoding/binary"

// CPUBombCallModule loops calling a helper so the function-entry CPU listener
// fires; CPUBombModule loops without calls, so only the deadline stops it.
func CPUBombCallModule() []byte {
	t0 := funcType([]byte{typeI32}, []byte{typeI32})
	t1 := funcType([]byte{typeI32, typeI32}, []byte{})
	t2 := funcType([]byte{}, []byte{})
	t3 := funcType([]byte{typeI32, typeI32, typeI32, typeI32, typeI32}, []byte{typeI32})

	typePayload := vec(4, concat(t0, t1, t2, t3))
	typeSec := section(sectionType, typePayload)

	memPayload := vec(1, concat([]byte{0x00}, leb128u32(1)))
	memSec := section(sectionMemory, memPayload)

	funcPayload := vec(4, concat(leb128u32(0), leb128u32(1), leb128u32(2), leb128u32(3)))
	funcSec := section(sectionFunction, funcPayload)

	e0 := exportEntry("memory", exportMemory, 0)
	e1 := exportEntry("alloc", exportFunc, 0)
	e2 := exportEntry("free", exportFunc, 1)
	e3 := exportEntry("invoke", exportFunc, 3)
	exportPayload := vec(4, concat(e0, e1, e2, e3))
	exportSec := section(sectionExport, exportPayload)

	allocBody := codeBody([]byte{opI32Const, 0x10})
	freeBody := codeBody([]byte{opNop})
	helperBody := codeBody([]byte{opNop})

	invokeBody := codeBody([]byte{
		opLoop, 0x40,
		0x10, 0x02, // call helper (func idx 2)
		opBr, 0x00,
		opEnd,
		opUnreachable,
	})

	codePayload := vec(4, concat(allocBody, freeBody, helperBody, invokeBody))
	codeSec := section(sectionCode, codePayload)

	return concat(wasmHeader(), typeSec, funcSec, memSec, exportSec, codeSec)
}

func CPUBombModule() []byte {
	t0 := funcType([]byte{typeI32}, []byte{typeI32})
	t1 := funcType([]byte{typeI32, typeI32}, []byte{})
	t2 := funcType([]byte{typeI32, typeI32, typeI32, typeI32, typeI32}, []byte{typeI32})

	typePayload := vec(3, concat(t0, t1, t2))
	typeSec := section(sectionType, typePayload)

	memPayload := vec(1, concat([]byte{0x00}, leb128u32(1)))
	memSec := section(sectionMemory, memPayload)

	funcPayload := vec(3, concat(leb128u32(0), leb128u32(1), leb128u32(2)))
	funcSec := section(sectionFunction, funcPayload)

	e0 := exportEntry("memory", exportMemory, 0)
	e1 := exportEntry("alloc", exportFunc, 0)
	e2 := exportEntry("free", exportFunc, 1)
	e3 := exportEntry("invoke", exportFunc, 2)
	exportPayload := vec(4, concat(e0, e1, e2, e3))
	exportSec := section(sectionExport, exportPayload)

	allocBody := codeBody([]byte{opI32Const, 0x10})
	freeBody := codeBody([]byte{opNop})
	invokeBody := codeBody([]byte{
		opLoop, 0x40,
		opBr, 0x00,
		opEnd,
		// Satisfies the i32 return type at validation.
		opUnreachable,
	})

	codePayload := vec(3, concat(allocBody, freeBody, invokeBody))
	codeSec := section(sectionCode, codePayload)

	return concat(wasmHeader(), typeSec, funcSec, memSec, exportSec, codeSec)
}

// MemoryBombModule reports an out-of-bounds response pointer with a length over
// MaxEnvelopeBytes rather than growing memory.
func MemoryBombModule() []byte {
	t0 := funcType([]byte{typeI32}, []byte{typeI32})
	t1 := funcType([]byte{typeI32, typeI32}, []byte{})
	t2 := funcType([]byte{typeI32, typeI32, typeI32, typeI32, typeI32}, []byte{typeI32})

	typePayload := vec(3, concat(t0, t1, t2))
	typeSec := section(sectionType, typePayload)

	memPayload := vec(1, concat([]byte{0x00}, leb128u32(1)))
	memSec := section(sectionMemory, memPayload)

	funcPayload := vec(3, concat(leb128u32(0), leb128u32(1), leb128u32(2)))
	funcSec := section(sectionFunction, funcPayload)

	e0 := exportEntry("memory", exportMemory, 0)
	e1 := exportEntry("alloc", exportFunc, 0)
	e2 := exportEntry("free", exportFunc, 1)
	e3 := exportEntry("invoke", exportFunc, 2)
	exportPayload := vec(4, concat(e0, e1, e2, e3))
	exportSec := section(sectionExport, exportPayload)

	allocBody := codeBody([]byte{opI32Const, 0x10})
	freeBody := codeBody([]byte{opNop})

	hugePtrBytes := leb128s32(0x7FFFFFFF)
	hugeLen := int32(16*1024*1024 + 1)
	hugeLenBytes := leb128s32(hugeLen)

	invokeBody := codeBody(concat(
		[]byte{opLocalGet, 0x03}, // out_ptr_ptr
		append([]byte{opI32Const}, hugePtrBytes...),
		[]byte{opI32Store, 0x02, 0x00},
		[]byte{opLocalGet, 0x04}, // out_len_ptr
		append([]byte{opI32Const}, hugeLenBytes...),
		[]byte{opI32Store, 0x02, 0x00},
		[]byte{opI32Const, 0x00},
	))

	codePayload := vec(3, concat(allocBody, freeBody, invokeBody))
	codeSec := section(sectionCode, codePayload)

	return concat(wasmHeader(), typeSec, funcSec, memSec, exportSec, codeSec)
}

func PanicModule() []byte {
	t0 := funcType([]byte{typeI32}, []byte{typeI32})
	t1 := funcType([]byte{typeI32, typeI32}, []byte{})
	t2 := funcType([]byte{typeI32, typeI32, typeI32, typeI32, typeI32}, []byte{typeI32})

	typePayload := vec(3, concat(t0, t1, t2))
	typeSec := section(sectionType, typePayload)

	memPayload := vec(1, concat([]byte{0x00}, leb128u32(1)))
	memSec := section(sectionMemory, memPayload)

	funcPayload := vec(3, concat(leb128u32(0), leb128u32(1), leb128u32(2)))
	funcSec := section(sectionFunction, funcPayload)

	e0 := exportEntry("memory", exportMemory, 0)
	e1 := exportEntry("alloc", exportFunc, 0)
	e2 := exportEntry("free", exportFunc, 1)
	e3 := exportEntry("invoke", exportFunc, 2)
	exportPayload := vec(4, concat(e0, e1, e2, e3))
	exportSec := section(sectionExport, exportPayload)

	allocBody := codeBody([]byte{opI32Const, 0x10})
	freeBody := codeBody([]byte{opNop})
	invokeBody := codeBody([]byte{opUnreachable})

	codePayload := vec(3, concat(allocBody, freeBody, invokeBody))
	codeSec := section(sectionCode, codePayload)

	return concat(wasmHeader(), typeSec, funcSec, memSec, exportSec, codeSec)
}

func AdapterCPUBombQueryModule() []byte {
	return buildAdapterModuleWithLoopOn(6)
}

func AdapterMemoryBombQueryModule() []byte {
	return buildAdapterModuleWithOOBOn(6)
}

func buildAdapterModuleWithLoopOn(loopMethodID int) []byte {
	const (
		baseAddr      = 1024
		slotSize      = 512
		slotLenOffset = slotSize - 4
	)

	allResponses := buildAdapterEchoResponses()
	data := make([]byte, 10*slotSize)
	for m := 1; m <= 10; m++ {
		if m == loopMethodID {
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
	invokeBody := codeBody(buildDispatchWithLoop(baseAddr, slotSize, slotLenOffset, loopMethodID))

	codePayload := vec(3, concat(allocBody, freeBody, invokeBody))
	codeSec := section(sectionCode, codePayload)

	return concat(wasmHeader(), typeSec, funcSec, memSec, exportSec, codeSec, dataSec)
}

func buildAdapterModuleWithOOBOn(oobMethodID int) []byte {
	const (
		baseAddr      = 1024
		slotSize      = 512
		slotLenOffset = slotSize - 4
	)

	allResponses := buildAdapterEchoResponses()
	data := make([]byte, 10*slotSize)
	for m := 1; m <= 10; m++ {
		if m == oobMethodID {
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
	invokeBody := codeBody(buildDispatchWithOOB(baseAddr, slotSize, slotLenOffset, oobMethodID))

	codePayload := vec(3, concat(allocBody, freeBody, invokeBody))
	codeSec := section(sectionCode, codePayload)

	return concat(wasmHeader(), typeSec, funcSec, memSec, exportSec, codeSec, dataSec)
}

func buildDispatchWithLoop(baseAddr, slotSize, slotLenOffset, loopMethodID int) []byte {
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

		if m == loopMethodID {
			ops = append(ops, opLoop, 0x40)
			ops = append(ops, opBr, 0x00)
			ops = append(ops, opEnd)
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

func buildDispatchWithOOB(baseAddr, slotSize, slotLenOffset, oobMethodID int) []byte {
	const (
		opI32Eq   = 0x46
		opI32Load = 0x28
	)

	hugePtrBytes := leb128s32(0x7FFFFFFF)
	hugeLen := int32(16*1024*1024 + 1)
	hugeLenBytes := leb128s32(hugeLen)

	var ops []byte

	for m := 1; m <= 10; m++ {
		ops = append(ops, opLocalGet, 0x00)
		ops = append(ops, opI32Const)
		ops = append(ops, leb128s32(int32(m))...)
		ops = append(ops, opI32Eq)
		ops = append(ops, 0x04, 0x40) // if (blocktype void)

		if m == oobMethodID {
			ops = append(ops, opLocalGet, 0x03) // out_ptr_ptr
			ops = append(ops, opI32Const)
			ops = append(ops, hugePtrBytes...)
			ops = append(ops, opI32Store, 0x02, 0x00)

			ops = append(ops, opLocalGet, 0x04) // out_len_ptr
			ops = append(ops, opI32Const)
			ops = append(ops, hugeLenBytes...)
			ops = append(ops, opI32Store, 0x02, 0x00)

			ops = append(ops, opI32Const, 0x00)
			ops = append(ops, opReturn)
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
