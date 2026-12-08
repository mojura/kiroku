package kiroku

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"sync"

	"github.com/mojura/enkodo"
)

// ErrEmptyBlock is returned when attempting to write an empty block.
var ErrEmptyBlock = errors.New("invalid block, cannot be empty")

func newWriter(dir string, filename Filename) (wp *Writer, err error) {
	var w Writer
	w.filename = filename
	w.filepath = path.Join(dir, w.filename.String())
	if w.f, err = createAppendFile(w.filepath); err != nil {
		return nil, fmt.Errorf("create writer file %q: %w", w.filepath, err)
	}

	w.w = enkodo.NewWriter(w.f)
	return &w, nil
}

// newDiscardWriter returns a Writer whose blocks are encoded and discarded,
// for a Producer with no Source to export them to.
func newDiscardWriter() (wp *Writer) {
	var w Writer
	w.w = enkodo.NewWriter(io.Discard)
	return &w
}

// Writer encodes and writes blocks to a history chunk.
type Writer struct {
	mux sync.RWMutex

	// Target file
	f *os.File
	// Enkodo writer
	w *enkodo.Writer

	// Location of file
	filename Filename
	filepath string

	blockCount int

	closed bool
}

// Write encodes and appends value to the chunk.
func (w *Writer) Write(value Block) (err error) {
	if len(value) == 0 {
		return ErrEmptyBlock
	}

	w.mux.Lock()
	defer w.mux.Unlock()

	if w.closed {
		return ErrIsClosed
	}

	if err = w.w.Encode(value); err != nil {
		return fmt.Errorf("encode block: %w", err)
	}

	w.blockCount++
	return nil
}

// Close flushes and closes the writer and its underlying file.
func (w *Writer) Close() (err error) {
	w.mux.Lock()
	defer w.mux.Unlock()

	if w.closed {
		return ErrIsClosed
	}

	w.closed = true

	var (
		encErr  error
		fileErr error
	)

	if w.w != nil {
		encErr = w.w.Close()
	}

	if w.f != nil {
		fileErr = w.f.Close()
	}

	return errors.Join(encErr, fileErr)
}
