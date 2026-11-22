// Package testdata hand-assembles WASM fixtures in the binary format, so no
// toolchain is required.
package testdata

const (
	wasmMagic0   = 0x00
	wasmMagic1   = 0x61
	wasmMagic2   = 0x73
	wasmMagic3   = 0x6d
	wasmVersion0 = 0x01
	wasmVersion1 = 0x00
	wasmVersion2 = 0x00
	wasmVersion3 = 0x00

	sectionType     = 0x01
	sectionImport   = 0x02
	sectionFunction = 0x03
	sectionMemory   = 0x05
	sectionExport   = 0x07
	sectionCode     = 0x0a

	typeI32 = 0x7f
	typeI64 = 0x7e

	exportFunc   = 0x00
	exportMemory = 0x02

	opUnreachable = 0x00
	opNop         = 0x01
	opLoop        = 0x03
	opBr          = 0x0c
	opEnd         = 0x0b
	opLocalGet    = 0x20
	opLocalSet    = 0x21
	opI32Const    = 0x41
	opI64Const    = 0x42
	opI32Store    = 0x36
	opMemoryGrow  = 0x40
	opDrop        = 0x1a
	opReturn      = 0x0f
	opI32Load     = 0x28
)

func leb128u32(n uint32) []byte {
	if n == 0 {
		return []byte{0x00}
	}
	var out []byte
	for n != 0 {
		b := byte(n & 0x7f)
		n >>= 7
		if n != 0 {
			b |= 0x80
		}
		out = append(out, b)
	}
	return out
}

func leb128s32(n int32) []byte {
	var out []byte
	more := true
	for more {
		b := byte(n & 0x7f)
		n >>= 7
		if (n == 0 && (b&0x40) == 0) || (n == -1 && (b&0x40) != 0) {
			more = false
		} else {
			b |= 0x80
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
	return []byte{
		wasmMagic0, wasmMagic1, wasmMagic2, wasmMagic3,
		wasmVersion0, wasmVersion1, wasmVersion2, wasmVersion3,
	}
}

func funcType(params, results []byte) []byte {
	out := []byte{0x60}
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

func importEntry(modName, fieldName string, kind byte, typeIdx uint32) []byte {
	out := strBytes(modName)
	out = append(out, strBytes(fieldName)...)
	out = append(out, kind)
	return append(out, leb128u32(typeIdx)...)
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
