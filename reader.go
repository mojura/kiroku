package kiroku

import (
	"fmt"
	"io"
	"os"

	"github.com/mojura/enkodo"
)

// Read opens filename and passes a temporary Reader to p.
func Read(filename string, p Processor) (err error) {
	var f *os.File
	if f, err = os.Open(filename); err != nil {
		return fmt.Errorf("open file %q: %w", filename, err)
	}
	defer f.Close()

	r := NewReader(f)
	return p(r)
}

// NewReader initializes a new chunk reader for f.
func NewReader(f File) (rp *Reader) {
	var r Reader
	r.r = f
	return &r
}

// Reader parses and reads blocks from a history chunk.
type Reader struct {
	r io.ReadSeeker
}

// ForEach iterates through all blocks within the reader.
func (r *Reader) ForEach(seek int64, fn func(Block) error) (err error) {
	if _, err = r.r.Seek(0, 0); err != nil {
		return fmt.Errorf("error seeking to first block byte: %w", err)
	}

	rdr := enkodo.NewReader(r.r)

	for {
		var b Block
		if err = rdr.Decode(&b); err != nil {
			break
		}

		if err = fn(b); err != nil {
			return err
		}
	}

	return r.handleError(err)
}

// Copy seeks to the beginning of the reader and copies its contents to destination.
func (r *Reader) Copy(destination io.Writer) (n int64, err error) {
	if _, err = r.r.Seek(0, 0); err != nil {
		return 0, fmt.Errorf("error seeking to first byte: %w", err)
	}

	return io.Copy(destination, r.r)
}

// ReadSeeker returns the Reader's underlying io.ReadSeeker.
func (r *Reader) ReadSeeker() io.ReadSeeker {
	return r.r
}

func (r *Reader) handleError(inbound error) (err error) {
	switch inbound {
	case nil, io.EOF:
		return nil

	default:
		return fmt.Errorf("error decoding block: %w", inbound)
	}
}
