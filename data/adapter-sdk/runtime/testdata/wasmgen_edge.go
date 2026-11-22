package testdata

func ZeroOutputLenModule() []byte {
	t0 := funcType([]byte{typeI32}, []byte{typeI32})
	t1 := funcType([]byte{typeI32, typeI32}, []byte{})
	t2 := funcType([]byte{typeI32, typeI32, typeI32, typeI32, typeI32}, []byte{typeI32})

	typePayload := vec(3, concat(t0, t1, t2))
	typeSec := section(sectionType, typePayload)

	memPayload := vec(1, concat([]byte{0x01}, leb128u32(1), leb128u32(4096)))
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
		opLocalGet, 0x03, // out_ptr_ptr
		opLocalGet, 0x01, // in_ptr
		opI32Store, 0x02, 0x00,
		opLocalGet, 0x04, // out_len_ptr
		opI32Const, 0x00,
		opI32Store, 0x02, 0x00,
		opI32Const, 0x00,
	})

	codePayload := vec(3, concat(allocBody, freeBody, invokeBody))
	codeSec := section(sectionCode, codePayload)

	return concat(wasmHeader(), typeSec, funcSec, memSec, exportSec, codeSec)
}

func ZeroCallIDModule() []byte {
	t0 := funcType([]byte{typeI32}, []byte{typeI32})
	t1 := funcType([]byte{typeI32, typeI32}, []byte{})
	t2 := funcType([]byte{typeI32, typeI32, typeI32, typeI32, typeI32}, []byte{typeI32})

	typePayload := vec(3, concat(t0, t1, t2))
	typeSec := section(sectionType, typePayload)

	memPayload := vec(1, concat([]byte{0x01}, leb128u32(1), leb128u32(4096)))
	memSec := section(sectionMemory, memPayload)

	funcPayload := vec(3, concat(leb128u32(0), leb128u32(1), leb128u32(2)))
	funcSec := section(sectionFunction, funcPayload)

	e0 := exportEntry("memory", exportMemory, 0)
	e1 := exportEntry("alloc", exportFunc, 0)
	e2 := exportEntry("free", exportFunc, 1)
	e3 := exportEntry("invoke", exportFunc, 2)
	exportPayload := vec(4, concat(e0, e1, e2, e3))
	exportSec := section(sectionExport, exportPayload)

	responseJSON := []byte(`{"call_id":"","ok":true,"result":null,"error":null}`)
	responseLen := int32(len(responseJSON))

	var storeOps []byte
	for i, b := range responseJSON {
		addr := int32(64 + i)
		storeOps = append(storeOps, opI32Const)
		storeOps = append(storeOps, leb128s32(addr)...)
		storeOps = append(storeOps, opI32Const)
		storeOps = append(storeOps, leb128s32(int32(b))...)
		storeOps = append(storeOps, 0x3a, 0x00, 0x00) // i32.store8
	}

	storeOps = append(storeOps,
		opLocalGet, 0x03, // out_ptr_ptr
	)
	storeOps = append(storeOps, opI32Const)
	storeOps = append(storeOps, leb128s32(64)...)
	storeOps = append(storeOps, opI32Store, 0x02, 0x00)
	storeOps = append(storeOps, opLocalGet, 0x04) // out_len_ptr
	storeOps = append(storeOps, opI32Const)
	storeOps = append(storeOps, leb128s32(responseLen)...)
	storeOps = append(storeOps, opI32Store, 0x02, 0x00)
	storeOps = append(storeOps, opI32Const, 0x00)

	allocBody := codeBody([]byte{opI32Const, 0x10})
	freeBody := codeBody([]byte{opNop})
	invokeBody := codeBody(storeOps)

	codePayload := vec(3, concat(allocBody, freeBody, invokeBody))
	codeSec := section(sectionCode, codePayload)

	return concat(wasmHeader(), typeSec, funcSec, memSec, exportSec, codeSec)
}

func NonZeroReturnModule() []byte {
	t0 := funcType([]byte{typeI32}, []byte{typeI32})
	t1 := funcType([]byte{typeI32, typeI32}, []byte{})
	t2 := funcType([]byte{typeI32, typeI32, typeI32, typeI32, typeI32}, []byte{typeI32})

	typePayload := vec(3, concat(t0, t1, t2))
	typeSec := section(sectionType, typePayload)

	memPayload := vec(1, concat([]byte{0x01}, leb128u32(1), leb128u32(4096)))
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
	invokeBody := codeBody([]byte{opI32Const, 0x01})

	codePayload := vec(3, concat(allocBody, freeBody, invokeBody))
	codeSec := section(sectionCode, codePayload)

	return concat(wasmHeader(), typeSec, funcSec, memSec, exportSec, codeSec)
}

func NonJSONOutputModule() []byte {
	t0 := funcType([]byte{typeI32}, []byte{typeI32})
	t1 := funcType([]byte{typeI32, typeI32}, []byte{})
	t2 := funcType([]byte{typeI32, typeI32, typeI32, typeI32, typeI32}, []byte{typeI32})

	typePayload := vec(3, concat(t0, t1, t2))
	typeSec := section(sectionType, typePayload)

	memPayload := vec(1, concat([]byte{0x01}, leb128u32(1), leb128u32(4096)))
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

	helloBytes := []byte{'h', 'e', 'l', 'l', 'o'}
	var storeOps []byte
	for i, b := range helloBytes {
		addr := int32(32 + i)
		storeOps = append(storeOps, opI32Const)
		storeOps = append(storeOps, leb128s32(addr)...)
		storeOps = append(storeOps, opI32Const)
		storeOps = append(storeOps, leb128s32(int32(b))...)
		storeOps = append(storeOps, 0x3a, 0x00, 0x00) // i32.store8
	}
	storeOps = append(storeOps,
		opLocalGet, 0x03, // out_ptr_ptr
		opI32Const, 0x20,
		opI32Store, 0x02, 0x00,
		opLocalGet, 0x04, // out_len_ptr
		opI32Const, 0x05,
		opI32Store, 0x02, 0x00,
		opI32Const, 0x00,
	)
	invokeBody := codeBody(storeOps)

	codePayload := vec(3, concat(allocBody, freeBody, invokeBody))
	codeSec := section(sectionCode, codePayload)

	return concat(wasmHeader(), typeSec, funcSec, memSec, exportSec, codeSec)
}

func OutOfBoundsReadModule() []byte {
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

	// Within MaxEnvelopeBytes but past the 64 KiB page, so only mem.Read fails.
	outPtr := int32(65500)
	outLen := int32(200)

	invokeBody := codeBody(concat(
		[]byte{opLocalGet, 0x03},
		append([]byte{opI32Const}, leb128s32(outPtr)...),
		[]byte{opI32Store, 0x02, 0x00},
		[]byte{opLocalGet, 0x04},
		append([]byte{opI32Const}, leb128s32(outLen)...),
		[]byte{opI32Store, 0x02, 0x00},
		[]byte{opI32Const, 0x00},
	))

	codePayload := vec(3, concat(allocBody, freeBody, invokeBody))
	codeSec := section(sectionCode, codePayload)

	return concat(wasmHeader(), typeSec, funcSec, memSec, exportSec, codeSec)
}

func AllocTrapModule() []byte {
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

	// unreachable is type-polymorphic, so it satisfies alloc(i32) -> i32.
	allocBody := codeBody([]byte{opUnreachable})
	freeBody := codeBody([]byte{opNop})
	invokeBody := codeBody([]byte{opI32Const, 0x00})

	codePayload := vec(3, concat(allocBody, freeBody, invokeBody))
	codeSec := section(sectionCode, codePayload)

	return concat(wasmHeader(), typeSec, funcSec, memSec, exportSec, codeSec)
}

func AllocBadPtrModule() []byte {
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

	// Writing a ~50-byte request here runs past the 64 KiB page.
	badPtr := int32(65520)
	allocBody := codeBody(concat(
		[]byte{opI32Const},
		leb128s32(badPtr),
	))
	freeBody := codeBody([]byte{opNop})
	invokeBody := codeBody([]byte{opI32Const, 0x00})

	codePayload := vec(3, concat(allocBody, freeBody, invokeBody))
	codeSec := section(sectionCode, codePayload)

	return concat(wasmHeader(), typeSec, funcSec, memSec, exportSec, codeSec)
}

func AllocLowAddrModule() []byte {
	t0 := funcType([]byte{typeI32}, []byte{typeI32})
	t1 := funcType([]byte{typeI32, typeI32}, []byte{})
	t2 := funcType([]byte{typeI32, typeI32, typeI32, typeI32, typeI32}, []byte{typeI32})

	typePayload := vec(3, concat(t0, t1, t2))
	typeSec := section(sectionType, typePayload)

	memPayload := vec(1, concat([]byte{0x01}, leb128u32(1), leb128u32(4096)))
	memSec := section(sectionMemory, memPayload)

	funcPayload := vec(3, concat(leb128u32(0), leb128u32(1), leb128u32(2)))
	funcSec := section(sectionFunction, funcPayload)

	e0 := exportEntry("memory", exportMemory, 0)
	e1 := exportEntry("alloc", exportFunc, 0)
	e2 := exportEntry("free", exportFunc, 1)
	e3 := exportEntry("invoke", exportFunc, 2)
	exportPayload := vec(4, concat(e0, e1, e2, e3))
	exportSec := section(sectionExport, exportPayload)

	allocBody := codeBody([]byte{
		opI32Const, 0x10,
	})
	freeBody := codeBody([]byte{opNop})

	invokeBody := codeBody([]byte{
		opLocalGet, 0x03, // out_ptr_ptr
		opLocalGet, 0x01, // in_ptr
		opI32Store, 0x02, 0x00,
		opLocalGet, 0x04, // out_len_ptr
		opLocalGet, 0x02, // in_len
		opI32Store, 0x02, 0x00,
		opI32Const, 0x00,
	})

	codePayload := vec(3, concat(allocBody, freeBody, invokeBody))
	codeSec := section(sectionCode, codePayload)

	return concat(wasmHeader(), typeSec, funcSec, memSec, exportSec, codeSec)
}
