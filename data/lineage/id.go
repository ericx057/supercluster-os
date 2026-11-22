package lineage

import (
	"crypto/rand"
	"fmt"
)

const (
	resultIDLen      = 36
	uuidByteLen      = 16
	versionNibblePos = 14
	variantNibblePos = 19
)

var dashPositions = [...]int{8, 13, 18, 23}

type ResultID string

func NewResultID() (ResultID, error) {
	var b [uuidByteLen]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", fmt.Errorf("uuid generation: %w", err)
	}
	return ResultID(formatUUID(stampUUIDv4(b))), nil
}

// RFC 4122 section 4.4: version 4 in the high nibble of byte 6, variant 10xx in byte 8.
func stampUUIDv4(b [uuidByteLen]byte) [uuidByteLen]byte {
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	return b
}

func ParseResultID(s string) (ResultID, error) {
	if err := validateCanonicalV4(s); err != nil {
		return "", err
	}
	return ResultID(s), nil
}

func (r ResultID) Validate() error {
	return validateCanonicalV4(string(r))
}

func (r ResultID) String() string {
	return string(r)
}

func validateCanonicalV4(s string) error {
	if s == "" {
		return fmt.Errorf("empty: %w", ErrInvalidResultID)
	}
	if len(s) != resultIDLen {
		return fmt.Errorf("length %d != %d: %w", len(s), resultIDLen, ErrInvalidResultID)
	}
	for _, pos := range dashPositions {
		if s[pos] != '-' {
			return fmt.Errorf("missing dash at position %d: %w", pos, ErrInvalidResultID)
		}
	}
	for i := 0; i < len(s); i++ {
		if isDashPos(i) {
			continue
		}
		if !isLowerHex(s[i]) {
			return fmt.Errorf("non-canonical character at position %d: %w", i, ErrInvalidResultID)
		}
	}
	if s[versionNibblePos] != '4' {
		return fmt.Errorf("version nibble != 4: %w", ErrInvalidResultID)
	}
	switch s[variantNibblePos] {
	case '8', '9', 'a', 'b':
	default:
		return fmt.Errorf("variant nibble not RFC 4122: %w", ErrInvalidResultID)
	}
	return nil
}

func isDashPos(i int) bool {
	for _, pos := range dashPositions {
		if i == pos {
			return true
		}
	}
	return false
}

func isLowerHex(c byte) bool {
	switch {
	case c >= '0' && c <= '9':
		return true
	case c >= 'a' && c <= 'f':
		return true
	}
	return false
}

func formatUUID(b [uuidByteLen]byte) string {
	const hex = "0123456789abcdef"
	var out [resultIDLen]byte
	j := 0
	for i := 0; i < uuidByteLen; i++ {
		out[j] = hex[b[i]>>4]
		out[j+1] = hex[b[i]&0x0f]
		j += 2
		if isDashPos(j) {
			out[j] = '-'
			j++
		}
	}
	return string(out[:])
}
