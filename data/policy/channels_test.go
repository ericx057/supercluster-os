package policy

import "testing"

func TestParse_Channels(t *testing.T) {
	p, err := Parse([]byte("schema_version: 1\nchannels: [mcp]\nagents: {}\n"))
	if err != nil || len(p.Channels) != 1 || p.Channels[0] != "mcp" {
		t.Fatalf("p=%+v err=%v", p.Channels, err)
	}
	for _, bad := range []string{"channels: [mcp, mcp]", "channels: [ftp]", "channels: [MCP]"} {
		if _, err := Parse([]byte("schema_version: 1\n" + bad + "\nagents: {}\n")); err == nil {
			t.Fatalf("%s must be refused", bad)
		}
	}
	if p, err := Parse([]byte("schema_version: 1\nagents: {}\n")); err != nil || p.Channels != nil {
		t.Fatalf("absent channels must parse as nil: %v %v", p.Channels, err)
	}
}
