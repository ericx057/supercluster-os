package testdata

func BannedMemoryImportModule() []byte {
	t0 := funcType([]byte{typeI32}, []byte{typeI32})
	t1 := funcType([]byte{typeI32, typeI32}, []byte{})
	t2 := funcType([]byte{typeI32, typeI32, typeI32, typeI32, typeI32}, []byte{typeI32})

	typePayload := vec(3, concat(t0, t1, t2))
	typeSec := section(sectionType, typePayload)

	memImportModStr := strBytes("banned_mod")
	memImportNameStr := strBytes("mem")
	memImportLimits := []byte{0x00, 0x01}
	memImportEntry := concat(memImportModStr, memImportNameStr, []byte{0x02}, memImportLimits)
	importPayload := vec(1, memImportEntry)
	importSec := section(sectionImport, importPayload)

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
	invokeBody := codeBody([]byte{opI32Const, 0x00})

	codePayload := vec(3, concat(allocBody, freeBody, invokeBody))
	codeSec := section(sectionCode, codePayload)

	return concat(
		wasmHeader(),
		typeSec,
		importSec,
		funcSec,
		exportSec,
		codeSec,
	)
}

func BannedImportModule() []byte {
	t0 := funcType([]byte{typeI32, typeI32, typeI32, typeI32}, []byte{typeI32})
	t1 := funcType([]byte{typeI32}, []byte{typeI32})
	t2 := funcType([]byte{typeI32, typeI32}, []byte{})
	t3 := funcType([]byte{typeI32, typeI32, typeI32, typeI32, typeI32}, []byte{typeI32})

	typePayload := vec(4, concat(t0, t1, t2, t3))
	typeSec := section(sectionType, typePayload)

	imp0 := importEntry("wasi_snapshot_preview1", "fd_write", exportFunc, 0)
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

	allocBody := codeBody([]byte{opI32Const, 0x10})
	freeBody := codeBody([]byte{opNop})
	invokeBody := codeBody([]byte{opI32Const, 0x00})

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

func BadEnvImportModule() []byte {
	tBad := funcType([]byte{}, []byte{})
	tAlloc := funcType([]byte{typeI32}, []byte{typeI32})
	tFree := funcType([]byte{typeI32, typeI32}, []byte{})
	tInvoke := funcType([]byte{typeI32, typeI32, typeI32, typeI32, typeI32}, []byte{typeI32})

	typePayload := vec(4, concat(tBad, tAlloc, tFree, tInvoke))
	typeSec := section(sectionType, typePayload)

	imp0 := importEntry("env", "nonexistent_fn", exportFunc, 0)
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

	allocBody := codeBody([]byte{opI32Const, 0x10})
	freeBody := codeBody([]byte{opNop})
	invokeBody := codeBody([]byte{opI32Const, 0x00})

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
