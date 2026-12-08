package kiroku

import "unsafe"

var (
	emptyMeta Meta
	metaSize  = int64(unsafe.Sizeof(Meta{}))
)

func newMetaFromBytes(bs []byte) (out *Meta) {
	return (*Meta)(unsafe.Pointer(&bs[0]))
}

func makeMetaFromFilename(filename string) (m Meta, err error) {
	var parsed Filename
	if parsed, err = ParseFilename(filename); err != nil {
		return m, err
	}

	m.LastProcessedTimestamp = parsed.CreatedAt
	m.LastProcessedType = parsed.Filetype
	return m, nil
}

// Meta represents historical processing and download metadata.
type Meta struct {
	// LastProcessedTimestamp is the last processed timestamp
	LastProcessedTimestamp int64 `json:"lastProcessedTimestamp"`
	LastProcessedType      Type  `json:"lastProcessedType"`

	LastDownloadedTimestamp int64 `json:"lastDownloadedTimestamp"`
	LastDownloadedType      Type  `json:"lastDownloadedType"`
}

// IsEmpty reports whether all metadata fields are at their zero values.
func (m *Meta) IsEmpty() bool {
	return *m == emptyMeta
}
