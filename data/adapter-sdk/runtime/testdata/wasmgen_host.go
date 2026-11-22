package testdata

func HostCallModule() []byte {
	tHostLog := funcType([]byte{typeI32, typeI32, typeI32}, []byte{})
	tHostNow := funcType([]byte{}, []byte{typeI64})
	tHostRand := funcType([]byte{typeI32, typeI32}, []byte{})
	tAlloc := funcType([]byte{typeI32}, []byte{typeI32})
	tFree := funcType([]byte{typeI32, typeI32}, []byte{})
	tInvoke := funcType([]byte{typeI32, typeI32, typeI32, typeI32, typeI32}, []byte{typeI32})

	typePayload := vec(6, concat(tHostLog, tHostNow, tHostRand, tAlloc, tFree, tInvoke))
	typeSec := section(sectionType, typePayload)

	imp0 := importEntry("env", "host_log", exportFunc, 0)
	imp1 := importEntry("env", "host_now_unix_nanos", exportFunc, 1)
	imp2 := importEntry("env", "host_random_bytes", exportFunc, 2)
	importPayload := vec(3, concat(imp0, imp1, imp2))
	importSec := section(sectionImport, importPayload)

	funcPayload := vec(3, concat(leb128u32(3), leb128u32(4), leb128u32(5)))
	funcSec := section(sectionFunction, funcPayload)

	memPayload := vec(1, concat([]byte{0x01}, leb128u32(1), leb128u32(4096)))
	memSec := section(sectionMemory, memPayload)

	e0 := exportEntry("memory", exportMemory, 0)
	e1 := exportEntry("alloc", exportFunc, 3)
	e2 := exportEntry("free", exportFunc, 4)
	e3 := exportEntry("invoke", exportFunc, 5)
	exportPayload := vec(4, concat(e0, e1, e2, e3))
	exportSec := section(sectionExport, exportPayload)

	allocBody := codeBody([]byte{opI32Const, 0x20})
	freeBody := codeBody([]byte{opNop})

	charH := append([]byte{opI32Const}, leb128s32('h')...)
	charI := append([]byte{opI32Const}, leb128s32('i')...)

	addr128 := append([]byte{opI32Const}, leb128s32(128)...)
	addr129 := append([]byte{opI32Const}, leb128s32(129)...)

	invokeBody := codeBody(concat(
		addr128, charH, []byte{0x3a, 0x00, 0x00},
		addr129, charI, []byte{0x3a, 0x00, 0x00},
		[]byte{opI32Const, 0x01},
		addr128,
		[]byte{opI32Const, 0x02, 0x10, 0x00},
		[]byte{0x10, 0x01, opDrop},
		addr128,
		[]byte{opI32Const, 0x04, 0x10, 0x02},
		[]byte{
			opLocalGet, 0x03,
			opLocalGet, 0x01,
			opI32Store, 0x02, 0x00,
			opLocalGet, 0x04,
			opLocalGet, 0x02,
			opI32Store, 0x02, 0x00,
			opI32Const, 0x00,
		},
	))

	codePayload := vec(3, concat(allocBody, freeBody, invokeBody))
	codeSec := section(sectionCode, codePayload)

	return concat(
		wasmHeader(),
		typeSec,
		importSec,
		funcSec,
		memSec,
		exportSec,
		codeSec,
	)
}

func OutOfBoundsLogModule() []byte {
	tHostLog := funcType([]byte{typeI32, typeI32, typeI32}, []byte{})
	tAlloc := funcType([]byte{typeI32}, []byte{typeI32})
	tFree := funcType([]byte{typeI32, typeI32}, []byte{})
	tInvoke := funcType([]byte{typeI32, typeI32, typeI32, typeI32, typeI32}, []byte{typeI32})

	typePayload := vec(4, concat(tHostLog, tAlloc, tFree, tInvoke))
	typeSec := section(sectionType, typePayload)

	imp0 := importEntry("env", "host_log", exportFunc, 0)
	importPayload := vec(1, imp0)
	importSec := section(sectionImport, importPayload)

	funcPayload := vec(3, concat(leb128u32(1), leb128u32(2), leb128u32(3)))
	funcSec := section(sectionFunction, funcPayload)

	memPayload := vec(1, concat([]byte{0x00}, leb128u32(1)))
	memSec := section(sectionMemory, memPayload)

	e0 := exportEntry("memory", exportMemory, 0)
	e1 := exportEntry("alloc", exportFunc, 1)
	e2 := exportEntry("free", exportFunc, 2)
	e3 := exportEntry("invoke", exportFunc, 3)
	exportPayload := vec(4, concat(e0, e1, e2, e3))
	exportSec := section(sectionExport, exportPayload)

	allocBody := codeBody([]byte{opI32Const, 0x20})
	freeBody := codeBody([]byte{opNop})
	ptr := int32(65500)
	length := int32(200)
	invokeBody := codeBody(concat(
		[]byte{opI32Const, 0x00},
		append([]byte{opI32Const}, leb128s32(ptr)...),
		append([]byte{opI32Const}, leb128s32(length)...),
		[]byte{0x10, 0x00}, // call host_log
		[]byte{opLocalGet, 0x03, opLocalGet, 0x01, opI32Store, 0x02, 0x00},
		[]byte{opLocalGet, 0x04, opLocalGet, 0x02, opI32Store, 0x02, 0x00},
		[]byte{opI32Const, 0x00},
	))

	codePayload := vec(3, concat(allocBody, freeBody, invokeBody))
	codeSec := section(sectionCode, codePayload)

	return concat(
		wasmHeader(),
		typeSec,
		importSec,
		funcSec,
		memSec,
		exportSec,
		codeSec,
	)
}

func ZeroRandBytesModule() []byte {
	tHostRand := funcType([]byte{typeI32, typeI32}, []byte{})
	tAlloc := funcType([]byte{typeI32}, []byte{typeI32})
	tFree := funcType([]byte{typeI32, typeI32}, []byte{})
	tInvoke := funcType([]byte{typeI32, typeI32, typeI32, typeI32, typeI32}, []byte{typeI32})

	typePayload := vec(4, concat(tHostRand, tAlloc, tFree, tInvoke))
	typeSec := section(sectionType, typePayload)

	imp0 := importEntry("env", "host_random_bytes", exportFunc, 0)
	importPayload := vec(1, imp0)
	importSec := section(sectionImport, importPayload)

	funcPayload := vec(3, concat(leb128u32(1), leb128u32(2), leb128u32(3)))
	funcSec := section(sectionFunction, funcPayload)

	memPayload := vec(1, concat([]byte{0x01}, leb128u32(1), leb128u32(4096)))
	memSec := section(sectionMemory, memPayload)

	e0 := exportEntry("memory", exportMemory, 0)
	e1 := exportEntry("alloc", exportFunc, 1)
	e2 := exportEntry("free", exportFunc, 2)
	e3 := exportEntry("invoke", exportFunc, 3)
	exportPayload := vec(4, concat(e0, e1, e2, e3))
	exportSec := section(sectionExport, exportPayload)

	allocBody := codeBody([]byte{opI32Const, 0x20})
	freeBody := codeBody([]byte{opNop})
	invokeBody := codeBody([]byte{
		opI32Const, 0x20,
		opI32Const, 0x00,
		0x10, 0x00, // call func 0 (host_random_bytes)
		opLocalGet, 0x03,
		opLocalGet, 0x01,
		opI32Store, 0x02, 0x00,
		opLocalGet, 0x04,
		opLocalGet, 0x02,
		opI32Store, 0x02, 0x00,
		opI32Const, 0x00,
	})

	codePayload := vec(3, concat(allocBody, freeBody, invokeBody))
	codeSec := section(sectionCode, codePayload)

	return concat(
		wasmHeader(),
		typeSec,
		importSec,
		funcSec,
		memSec,
		exportSec,
		codeSec,
	)
}

func OOMRandBytesModule() []byte {
	tHostRand := funcType([]byte{typeI32, typeI32}, []byte{})
	tAlloc := funcType([]byte{typeI32}, []byte{typeI32})
	tFree := funcType([]byte{typeI32, typeI32}, []byte{})
	tInvoke := funcType([]byte{typeI32, typeI32, typeI32, typeI32, typeI32}, []byte{typeI32})

	typePayload := vec(4, concat(tHostRand, tAlloc, tFree, tInvoke))
	typeSec := section(sectionType, typePayload)

	imp0 := importEntry("env", "host_random_bytes", exportFunc, 0)
	importPayload := vec(1, imp0)
	importSec := section(sectionImport, importPayload)

	funcPayload := vec(3, concat(leb128u32(1), leb128u32(2), leb128u32(3)))
	funcSec := section(sectionFunction, funcPayload)

	memPayload := vec(1, concat([]byte{0x01}, leb128u32(1), leb128u32(4096)))
	memSec := section(sectionMemory, memPayload)

	e0 := exportEntry("memory", exportMemory, 0)
	e1 := exportEntry("alloc", exportFunc, 1)
	e2 := exportEntry("free", exportFunc, 2)
	e3 := exportEntry("invoke", exportFunc, 3)
	exportPayload := vec(4, concat(e0, e1, e2, e3))
	exportSec := section(sectionExport, exportPayload)

	allocBody := codeBody([]byte{opI32Const, 0x20})
	freeBody := codeBody([]byte{opNop})

	invokeBody := codeBody(concat(
		[]byte{opI32Const, 0x00},
		[]byte{opI32Const, 0x7f}, // buf_len=-1 (= 0xFFFFFFFF as u32)
		[]byte{0x10, 0x00},       // call host_random_bytes
		[]byte{opLocalGet, 0x03},
		[]byte{opLocalGet, 0x01},
		[]byte{opI32Store, 0x02, 0x00},
		[]byte{opLocalGet, 0x04},
		[]byte{opLocalGet, 0x02},
		[]byte{opI32Store, 0x02, 0x00},
		[]byte{opI32Const, 0x00},
	))

	codePayload := vec(3, concat(allocBody, freeBody, invokeBody))
	codeSec := section(sectionCode, codePayload)

	return concat(
		wasmHeader(),
		typeSec,
		importSec,
		funcSec,
		memSec,
		exportSec,
		codeSec,
	)
}

func ReadRandBytesModule() []byte {
	tHostRand := funcType([]byte{typeI32, typeI32}, []byte{})
	tAlloc := funcType([]byte{typeI32}, []byte{typeI32})
	tFree := funcType([]byte{typeI32, typeI32}, []byte{})
	tInvoke := funcType([]byte{typeI32, typeI32, typeI32, typeI32, typeI32}, []byte{typeI32})

	typePayload := vec(4, concat(tHostRand, tAlloc, tFree, tInvoke))
	typeSec := section(sectionType, typePayload)

	imp0 := importEntry("env", "host_random_bytes", exportFunc, 0)
	importPayload := vec(1, imp0)
	importSec := section(sectionImport, importPayload)

	funcPayload := vec(3, concat(leb128u32(1), leb128u32(2), leb128u32(3)))
	funcSec := section(sectionFunction, funcPayload)

	memPayload := vec(1, concat([]byte{0x01}, leb128u32(1), leb128u32(4096)))
	memSec := section(sectionMemory, memPayload)

	e0 := exportEntry("memory", exportMemory, 0)
	e1 := exportEntry("alloc", exportFunc, 1)
	e2 := exportEntry("free", exportFunc, 2)
	e3 := exportEntry("invoke", exportFunc, 3)
	exportPayload := vec(4, concat(e0, e1, e2, e3))
	exportSec := section(sectionExport, exportPayload)

	allocBody := codeBody([]byte{opI32Const, 0x20})
	freeBody := codeBody([]byte{opNop})

	bufAddr := append([]byte{opI32Const}, leb128s32(256)...)
	invokeBody := codeBody(concat(
		bufAddr,
		[]byte{opI32Const, 0x08, 0x10, 0x00}, // call host_random_bytes(256, 8)
		[]byte{opLocalGet, 0x03},
		bufAddr,
		[]byte{opI32Store, 0x02, 0x00},
		[]byte{opLocalGet, 0x04},
		[]byte{opI32Const, 0x08},
		[]byte{opI32Store, 0x02, 0x00},
		[]byte{opI32Const, 0x00},
	))

	codePayload := vec(3, concat(allocBody, freeBody, invokeBody))
	codeSec := section(sectionCode, codePayload)

	return concat(
		wasmHeader(),
		typeSec,
		importSec,
		funcSec,
		memSec,
		exportSec,
		codeSec,
	)
}

func HostNowReturnModule() []byte {
	tHostNow := funcType([]byte{}, []byte{typeI64})
	tAlloc := funcType([]byte{typeI32}, []byte{typeI32})
	tFree := funcType([]byte{typeI32, typeI32}, []byte{})
	tInvoke := funcType([]byte{typeI32, typeI32, typeI32, typeI32, typeI32}, []byte{typeI32})

	typePayload := vec(4, concat(tHostNow, tAlloc, tFree, tInvoke))
	typeSec := section(sectionType, typePayload)

	imp0 := importEntry("env", "host_now_unix_nanos", exportFunc, 0)
	importPayload := vec(1, imp0)
	importSec := section(sectionImport, importPayload)

	funcPayload := vec(3, concat(leb128u32(1), leb128u32(2), leb128u32(3)))
	funcSec := section(sectionFunction, funcPayload)

	memPayload := vec(1, concat([]byte{0x01}, leb128u32(1), leb128u32(4096)))
	memSec := section(sectionMemory, memPayload)

	e0 := exportEntry("memory", exportMemory, 0)
	e1 := exportEntry("alloc", exportFunc, 1)
	e2 := exportEntry("free", exportFunc, 2)
	e3 := exportEntry("invoke", exportFunc, 3)
	exportPayload := vec(4, concat(e0, e1, e2, e3))
	exportSec := section(sectionExport, exportPayload)

	allocBody := codeBody([]byte{opI32Const, 0x20})
	freeBody := codeBody([]byte{opNop})

	storeAddr := append([]byte{opI32Const}, leb128s32(512)...)
	outAddrBytes := append([]byte{opI32Const}, leb128s32(512)...)
	invokeBody := codeBody(concat(
		storeAddr,
		[]byte{0x10, 0x00},       // call host_now_unix_nanos -> i64 on stack
		[]byte{0x37, 0x03, 0x00}, // i64.store align=3 offset=0
		[]byte{opLocalGet, 0x03},
		outAddrBytes,
		[]byte{opI32Store, 0x02, 0x00},
		[]byte{opLocalGet, 0x04},
		[]byte{opI32Const, 0x08},
		[]byte{opI32Store, 0x02, 0x00},
		[]byte{opI32Const, 0x00},
	))

	codePayload := vec(3, concat(allocBody, freeBody, invokeBody))
	codeSec := section(sectionCode, codePayload)

	return concat(
		wasmHeader(),
		typeSec,
		importSec,
		funcSec,
		memSec,
		exportSec,
		codeSec,
	)
}
