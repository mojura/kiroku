package kiroku

import (
	"context"
	"io"
	"os"
)

var _ Source = &NOOP{}

// NOOP is a no-op Source implementation.
type NOOP struct {
}

// Export returns filename without storing any data.
func (n *NOOP) Export(ctx context.Context, prefix, filename string, r io.Reader) (newFilename string, err error) {
	return filename, nil
}

// Import always returns os.ErrNotExist.
func (n *NOOP) Import(ctx context.Context, prefix, filename string, w io.Writer) error {
	return os.ErrNotExist
}

// Get always returns os.ErrNotExist.
func (n *NOOP) Get(ctx context.Context, prefix, filename string, fn func(io.Reader) error) error {
	return n.Import(ctx, prefix, filename, nil)
}

// GetNext always returns io.EOF.
func (n *NOOP) GetNext(ctx context.Context, prefix, lastFilename string) (filename string, err error) {
	return "", io.EOF
}

// GetNextList always returns an empty slice and io.EOF.
func (n *NOOP) GetNextList(ctx context.Context, prefix, lastFilename string, maxKeys int64) (filenames []string, err error) {
	return []string{}, io.EOF
}

// GetInfo always returns an empty Info and io.EOF.
func (n *NOOP) GetInfo(ctx context.Context, prefix, filename string) (Info, error) {
	return Info{}, io.EOF
}
