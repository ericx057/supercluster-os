package testdata

import (
	"context"
	"testing"

	"github.com/tetratelabs/wazero"
)

func compile(t *testing.T, wasm []byte) {
	t.Helper()
	rt := wazero.NewRuntime(context.Background())
	defer rt.Close(context.Background())
	_, err := rt.CompileModule(context.Background(), wasm)
	if err != nil {
		t.Fatalf("CompileModule failed: %v", err)
	}
}

func TestValidModuleCompiles(t *testing.T) {
	compile(t, ValidModule())
}

func TestMissingAllocModuleCompiles(t *testing.T) {
	compile(t, MissingAllocModule())
}

func TestMissingInvokeModuleCompiles(t *testing.T) {
	compile(t, MissingInvokeModule())
}

func TestCPUBombModuleCompiles(t *testing.T) {
	compile(t, CPUBombModule())
}

func TestMemoryBombModuleCompiles(t *testing.T) {
	compile(t, MemoryBombModule())
}

func TestPanicModuleCompiles(t *testing.T) {
	compile(t, PanicModule())
}

func TestHostCallModuleCompiles(t *testing.T) {
	compile(t, HostCallModule())
}

func TestNonJSONOutputModuleCompiles(t *testing.T) {
	compile(t, NonJSONOutputModule())
}

func TestNonZeroReturnModuleCompiles(t *testing.T) {
	compile(t, NonZeroReturnModule())
}

func TestZeroCallIDModuleCompiles(t *testing.T) {
	compile(t, ZeroCallIDModule())
}

func TestZeroOutputLenModuleCompiles(t *testing.T) {
	compile(t, ZeroOutputLenModule())
}

func TestZeroRandBytesModuleCompiles(t *testing.T) {
	compile(t, ZeroRandBytesModule())
}

func TestOutOfBoundsLogModuleCompiles(t *testing.T) {
	compile(t, OutOfBoundsLogModule())
}

func TestOutOfBoundsReadModuleCompiles(t *testing.T) {
	compile(t, OutOfBoundsReadModule())
}

func TestBannedMemoryImportModuleCompiles(t *testing.T) {
	rt := wazero.NewRuntime(context.Background())
	defer rt.Close(context.Background())
	_, err := rt.CompileModule(context.Background(), BannedMemoryImportModule())
	if err != nil {
		t.Fatalf("CompileModule failed: %v", err)
	}
}

func TestBannedImportModuleCompiles(t *testing.T) {
	rt := wazero.NewRuntime(context.Background())
	defer rt.Close(context.Background())
	_, err := rt.CompileModule(context.Background(), BannedImportModule())
	if err != nil {
		t.Fatalf("CompileModule failed: %v", err)
	}
}

func TestAllocTrapModuleCompiles(t *testing.T) {
	compile(t, AllocTrapModule())
}

func TestBadEnvImportModuleCompiles(t *testing.T) {
	compile(t, BadEnvImportModule())
}

func TestAllocBadPtrModuleCompiles(t *testing.T) {
	compile(t, AllocBadPtrModule())
}

func TestLEB128U32Encoding(t *testing.T) {
	cases := []struct {
		in  uint32
		out []byte
	}{
		{0, []byte{0x00}},
		{1, []byte{0x01}},
		{127, []byte{0x7f}},
		{128, []byte{0x80, 0x01}},
		{255, []byte{0xff, 0x01}},
		{256, []byte{0x80, 0x02}},
		{624485, []byte{0xe5, 0x8e, 0x26}},
	}
	for _, c := range cases {
		got := leb128u32(c.in)
		if len(got) != len(c.out) {
			t.Errorf("leb128u32(%d): len %d want %d", c.in, len(got), len(c.out))
			continue
		}
		for i := range got {
			if got[i] != c.out[i] {
				t.Errorf("leb128u32(%d)[%d] = 0x%02x want 0x%02x", c.in, i, got[i], c.out[i])
			}
		}
	}
}

func TestLEB128S32Encoding(t *testing.T) {
	cases := []struct {
		in  int32
		out []byte
	}{
		{0, []byte{0x00}},
		{1, []byte{0x01}},
		{-1, []byte{0x7f}},
		{63, []byte{0x3f}},
		{64, []byte{0xc0, 0x00}},
		{-64, []byte{0x40}},
		{-65, []byte{0xbf, 0x7f}},
		{128, []byte{0x80, 0x01}},
	}
	for _, c := range cases {
		got := leb128s32(c.in)
		if len(got) != len(c.out) {
			t.Errorf("leb128s32(%d): got %v want %v", c.in, got, c.out)
			continue
		}
		for i := range got {
			if got[i] != c.out[i] {
				t.Errorf("leb128s32(%d)[%d] = 0x%02x want 0x%02x", c.in, i, got[i], c.out[i])
			}
		}
	}
}

func TestWasmHeaderIsMagicPlusVersion1(t *testing.T) {
	hdr := wasmHeader()
	if len(hdr) != 8 {
		t.Fatalf("header length: got %d want 8", len(hdr))
	}
	want := []byte{0x00, 0x61, 0x73, 0x6d, 0x01, 0x00, 0x00, 0x00}
	for i, b := range hdr {
		if b != want[i] {
			t.Errorf("hdr[%d] = 0x%02x want 0x%02x", i, b, want[i])
		}
	}
}
