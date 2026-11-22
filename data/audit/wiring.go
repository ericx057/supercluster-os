package audit

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
)

type MasterKeyConfig struct {
	MEK         string
	ActiveKeyID string
	Keys        map[string]string
	LegacyKeyID string
}

func LoadMasterKeyConfig(getenv func(string) string) (MasterKeyConfig, error) {
	c := MasterKeyConfig{ActiveKeyID: getenv("AUDIT_ACTIVE_KEY_ID"), LegacyKeyID: getenv("AUDIT_LEGACY_KEY_ID")}
	raw := getenv("AUDIT_MASTER_KEYS")
	if raw == "" && c.ActiveKeyID == "" && c.LegacyKeyID == "" {
		return c, nil
	}
	if getenv("AUDIT_MEK") != "" {
		return MasterKeyConfig{}, errors.New("audit: AUDIT_MEK conflicts with audit keyring configuration")
	}
	if backend := getenv("AUDIT_SINK"); backend != "file" && backend != "cloud" {
		return MasterKeyConfig{}, errors.New("audit: audit keyring requires AUDIT_SINK=file or cloud")
	}
	invalid := errors.New("audit: AUDIT_MASTER_KEYS must be a JSON object of unique IDs and base64 keys")
	d := json.NewDecoder(strings.NewReader(raw))
	start, err := d.Token()
	if err != nil || start != json.Delim('{') {
		return MasterKeyConfig{}, invalid
	}
	c.Keys = make(map[string]string)
	for d.More() {
		token, err := d.Token()
		if err != nil {
			return MasterKeyConfig{}, invalid
		}
		id, ok := token.(string)
		if !ok {
			return MasterKeyConfig{}, invalid
		}
		if _, exists := c.Keys[id]; exists {
			return MasterKeyConfig{}, invalid
		}
		var value string
		if err := d.Decode(&value); err != nil {
			return MasterKeyConfig{}, invalid
		}
		c.Keys[id] = value
	}
	if _, err := d.Token(); err != nil {
		return MasterKeyConfig{}, invalid
	}
	if _, err := d.Token(); err != io.EOF {
		return MasterKeyConfig{}, invalid
	}
	if _, err := BuildMasterKey(c); err != nil {
		return MasterKeyConfig{}, err
	}
	return c, nil
}

func BuildMasterKey(c MasterKeyConfig) (MasterKey, error) {
	if c.ActiveKeyID == "" && c.Keys == nil && c.LegacyKeyID == "" {
		key, err := decodeKey(c.MEK, "AUDIT_MEK")
		if err != nil {
			return nil, err
		}
		return NewStaticMasterKey(key), nil
	}
	if c.MEK != "" {
		return nil, errors.New("audit: use either MEK or master keyring configuration")
	}
	keys := make(map[string][]byte, len(c.Keys))
	for id, encoded := range c.Keys {
		key, err := decodeKey(encoded, "AUDIT_MASTER_KEYS entry")
		if err != nil {
			return nil, err
		}
		keys[id] = key
	}
	return NewStaticMasterKeyring(c.ActiveKeyID, keys, c.LegacyKeyID)
}

type SinkConfig struct {
	MasterKeys MasterKeyConfig
	Backend    string
	FilePath   string
	SealKey    string
	MEK        string
	Prod       bool

	Service        string
	DynamoTable    string
	DynamoRegion   string
	DynamoEndpoint string
}

func BuildSink(c SinkConfig) (ChainSink, error) {
	if c.Backend != "cloud" && (c.DynamoTable != "" || c.DynamoRegion != "" || c.DynamoEndpoint != "") {
		return nil, fmt.Errorf("audit: AUDIT_DYNAMO_TABLE/_REGION/_ENDPOINT are set but AUDIT_SINK=%q — set AUDIT_SINK=cloud or unset them", c.Backend)
	}
	switch c.Backend {
	case "", "memory":
		if c.Prod {
			return nil, errors.New("audit: SUPERCLUSTER_ENV=production requires AUDIT_SINK=file (or cloud); in-memory audit is non-durable")
		}
		return NewInMemSink(), nil
	case "file":
		return buildSealedFileSink(c)
	case "cloud":
		return buildSealedCloudSink(c)
	default:
		return nil, fmt.Errorf("audit: unknown AUDIT_SINK %q (want memory|file|cloud)", c.Backend)
	}
}

type sealedTier struct {
	appender ChainSink
	signer   *HMACEnvelopeSigner
	enc      Encryptor
	writer   string
}

func (t sealedTier) signedDurable() ChainSink { return NewLinkedSink(t.appender, t.signer, t.writer) }

func buildSealedTier(c SinkConfig) (sealedTier, error) {
	sealKey, err := decodeKey(c.SealKey, "AUDIT_SEAL_KEY")
	if err != nil {
		return sealedTier{}, err
	}
	masterConfig := c.MasterKeys
	if c.MEK != "" {
		if masterConfig.MEK != "" || masterConfig.ActiveKeyID != "" || masterConfig.Keys != nil || masterConfig.LegacyKeyID != "" {
			return sealedTier{}, errors.New("audit: conflicting master key configuration")
		}
		masterConfig.MEK = c.MEK
	}
	mek, err := BuildMasterKey(masterConfig)
	if err != nil {
		return sealedTier{}, err
	}
	enc, err := NewCipherEncryptor(mek)
	if err != nil {
		return sealedTier{}, fmt.Errorf("audit: build encryptor: %w", err)
	}
	t := sealedTier{signer: NewHMACEnvelopeSigner(sealKey), enc: enc}

	switch c.Backend {
	case "file":
		if c.FilePath == "" {
			return sealedTier{}, errors.New("audit: AUDIT_SINK=file requires AUDIT_FILE_PATH")
		}
		writer, werr := newBootStreamID(c.Service)
		if werr != nil {
			return sealedTier{}, werr
		}
		fs, ferr := NewFileSink(c.FilePath)
		if ferr != nil {
			return sealedTier{}, ferr
		}
		t.appender, t.writer = fs, writer
	case "cloud":
		if c.DynamoTable == "" {
			return sealedTier{}, errors.New("audit: AUDIT_SINK=cloud requires AUDIT_DYNAMO_TABLE")
		}
		if c.DynamoRegion == "" {
			return sealedTier{}, errors.New("audit: AUDIT_SINK=cloud requires AUDIT_DYNAMO_REGION")
		}
		client, cerr := newDynamoClient(context.Background(), c.DynamoRegion, c.DynamoEndpoint)
		if cerr != nil {
			return sealedTier{}, cerr
		}
		stream, serr := newBootStreamID(c.Service)
		if serr != nil {
			return sealedTier{}, serr
		}
		sink, derr := NewDynamoSink(client, c.DynamoTable, stream)
		if derr != nil {
			return sealedTier{}, derr
		}
		t.appender, t.writer = sink, stream
	default:
		return sealedTier{}, fmt.Errorf("audit: unknown sealed backend %q", c.Backend)
	}
	return t, nil
}

func buildSealedFileSink(c SinkConfig) (ChainSink, error) {
	t, err := buildSealedTier(c)
	if err != nil {
		return nil, err
	}
	return NewSealingSink(t.signedDurable(), t.enc, t.signer), nil
}

func buildSealedCloudSink(c SinkConfig) (ChainSink, error) {
	t, err := buildSealedTier(c)
	if err != nil {
		return nil, err
	}
	return NewSealingSink(t.signedDurable(), t.enc, t.signer), nil
}

func decodeKey(k, name string) ([]byte, error) {
	if k == "" {
		return nil, fmt.Errorf("audit: %s is required for a sealed audit sink", name)
	}
	b, err := base64.StdEncoding.DecodeString(k)
	if err != nil {
		return nil, fmt.Errorf("audit: %s not valid base64: %w", name, err)
	}
	if len(b) != aes256KeyBytes {
		return nil, fmt.Errorf("audit: %s must decode to 32 bytes, got %d", name, len(b))
	}
	return b, nil
}

func BuildWriter(c SinkConfig) (Writer, error) {
	if c.Backend != "cloud" && (c.DynamoTable != "" || c.DynamoRegion != "" || c.DynamoEndpoint != "") {
		return nil, fmt.Errorf("audit: AUDIT_DYNAMO_TABLE/_REGION/_ENDPOINT are set but AUDIT_SINK=%q — set AUDIT_SINK=cloud or unset them", c.Backend)
	}
	switch c.Backend {
	case "", "memory":
		if c.Prod {
			return nil, errors.New("audit: SUPERCLUSTER_ENV=production requires AUDIT_SINK=file (or cloud); in-memory audit is non-durable")
		}
		return NewInMemoryWriter(), nil
	case "file", "cloud":
		t, err := buildSealedTier(c)
		if err != nil {
			return nil, err
		}
		return NewChainWriter(t.signedDurable(), NewContentScanner(), t.enc, WithSigner(t.signer)), nil
	default:
		return nil, fmt.Errorf("audit: unknown AUDIT_SINK %q (want memory|file|cloud)", c.Backend)
	}
}
