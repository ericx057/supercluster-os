package testdata

func ValidModule() []byte {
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
		opLocalGet, 0x03, // push out_ptr_ptr
		opLocalGet, 0x01, // push in_ptr
		opI32Store, 0x02, 0x00, // i32.store align=2 offset=0
		opLocalGet, 0x04, // push out_len_ptr
		opLocalGet, 0x02, // push in_len
		opI32Store, 0x02, 0x00, // i32.store align=2 offset=0
		opI32Const, 0x00,
	})

	codePayload := vec(3, concat(allocBody, freeBody, invokeBody))
	codeSec := section(sectionCode, codePayload)

	return concat(wasmHeader(), typeSec, funcSec, memSec, exportSec, codeSec)
}

func MissingAllocModule() []byte {
	t0 := funcType([]byte{typeI32, typeI32}, []byte{})
	t1 := funcType([]byte{typeI32, typeI32, typeI32, typeI32, typeI32}, []byte{typeI32})

	typePayload := vec(2, concat(t0, t1))
	typeSec := section(sectionType, typePayload)

	memPayload := vec(1, concat([]byte{0x00}, leb128u32(1)))
	memSec := section(sectionMemory, memPayload)

	funcPayload := vec(2, concat(leb128u32(0), leb128u32(1)))
	funcSec := section(sectionFunction, funcPayload)

	e0 := exportEntry("memory", exportMemory, 0)
	e1 := exportEntry("free", exportFunc, 0)
	e2 := exportEntry("invoke", exportFunc, 1)
	exportPayload := vec(3, concat(e0, e1, e2))
	exportSec := section(sectionExport, exportPayload)

	freeBody := codeBody([]byte{opNop})
	invokeBody := codeBody([]byte{opI32Const, 0x00})
	codePayload := vec(2, concat(freeBody, invokeBody))
	codeSec := section(sectionCode, codePayload)

	return concat(wasmHeader(), typeSec, funcSec, memSec, exportSec, codeSec)
}

func MissingInvokeModule() []byte {
	t0 := funcType([]byte{typeI32}, []byte{typeI32})
	t1 := funcType([]byte{typeI32, typeI32}, []byte{})

	typePayload := vec(2, concat(t0, t1))
	typeSec := section(sectionType, typePayload)

	memPayload := vec(1, concat([]byte{0x00}, leb128u32(1)))
	memSec := section(sectionMemory, memPayload)

	funcPayload := vec(2, concat(leb128u32(0), leb128u32(1)))
	funcSec := section(sectionFunction, funcPayload)

	e0 := exportEntry("memory", exportMemory, 0)
	e1 := exportEntry("alloc", exportFunc, 0)
	e2 := exportEntry("free", exportFunc, 1)
	exportPayload := vec(3, concat(e0, e1, e2))
	exportSec := section(sectionExport, exportPayload)

	allocBody := codeBody([]byte{opLocalGet, 0x00})
	freeBody := codeBody([]byte{opNop})
	codePayload := vec(2, concat(allocBody, freeBody))
	codeSec := section(sectionCode, codePayload)

	return concat(wasmHeader(), typeSec, funcSec, memSec, exportSec, codeSec)
}
