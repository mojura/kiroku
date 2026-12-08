package kiroku

import "io"

// File defines the read and seek operations required for a Kiroku file.
type File interface {
	io.Seeker
	io.Reader
	io.ReaderAt
}
