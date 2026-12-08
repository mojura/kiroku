package kiroku

import (
	"fmt"
	"strconv"
	"strings"
)

func makeFilename(name string, createdAt int64, filetype Type) (f Filename) {
	f.Name = name
	f.CreatedAt = createdAt
	f.Filetype = filetype
	return f
}

// ParseFilename parses a Kiroku filename string into its Filename components.
func ParseFilename(filename string) (parsed Filename, err error) {
	spl := strings.Split(filename, ".")
	if len(spl) != 4 {
		return parsed, fmt.Errorf("invalid number of filename parts, expected 4 and received %d", len(spl))
	}

	if parsed.CreatedAt, err = strconv.ParseInt(spl[1], 10, 64); err != nil {
		return parsed, fmt.Errorf("parse filename timestamp %q: %w", spl[1], err)
	}

	parsed.Name = spl[0]
	if parsed.Filetype, err = parseType(spl[2]); err != nil {
		return parsed, err
	}

	if spl[3] != "kir" {
		return parsed, fmt.Errorf("invalid file extension, expected <%s> and received <%s>", "kir", spl[3])
	}

	return parsed, nil
}

// Filename represents the parsed components of a Kiroku file name.
type Filename struct {
	Name      string
	CreatedAt int64
	Filetype  Type
}

// String formats the Filename in Kiroku's canonical dot-separated format.
func (f Filename) String() string {
	return fmt.Sprintf("%s.%d.%s.kir", f.Name, f.CreatedAt, f.Filetype)
}

func (f Filename) toMeta() (m Meta) {
	m.LastProcessedTimestamp = f.CreatedAt
	m.LastProcessedType = f.Filetype
	return m
}
