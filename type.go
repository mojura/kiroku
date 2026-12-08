package kiroku

import (
	"encoding/json"
	"fmt"
)

const (
	// TypeInvalid represents an unrecognized or unset file type.
	TypeInvalid Type = iota
	// TypeChunk represents an incremental chunk file.
	TypeChunk
	// TypeSnapshot represents a full snapshot file.
	TypeSnapshot
	// TypeTemporary represents a temporary file.
	TypeTemporary
)

func parseType(str string) (t Type, err error) {
	switch str {
	case "chunk":
		return TypeChunk, nil
	case "snapshot":
		return TypeSnapshot, nil
	case "tmp":
		return TypeTemporary, nil
	default:
		return TypeInvalid, fmt.Errorf("type of <%s> is not supported", str)
	}
}

// Type identifies the kind of Kiroku file.
type Type uint8

// Validate reports whether the Type is a supported file type.
func (t Type) Validate() (err error) {
	switch t {
	case TypeChunk, TypeSnapshot, TypeTemporary:
		return nil
	default:
		return fmt.Errorf("invalid filetype, <%s> is not supported", t)
	}
}

// String returns the string representation of the Type.
func (t Type) String() (out string) {
	switch t {
	case TypeChunk:
		return "chunk"
	case TypeSnapshot:
		return "snapshot"
	case TypeTemporary:
		return "tmp"
	default:
		return "INVALID"
	}
}

// MarshalJSON encodes the Type as its JSON string representation.
func (t Type) MarshalJSON() (bs []byte, err error) {
	return json.Marshal(t.String())
}

// UnmarshalJSON decodes the Type from its JSON string representation.
func (t *Type) UnmarshalJSON(bs []byte) (err error) {
	var str string
	if err = json.Unmarshal(bs, &str); err != nil {
		return fmt.Errorf("unmarshal type: %w", err)
	}

	var val Type
	if val, err = parseType(str); err != nil {
		return err
	}

	*t = val
	return nil
}
