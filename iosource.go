package kiroku

import (
	"context"
	"crypto/sha256"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"strings"
)

var _ Source = &IOSource{}

// NewIOSource initializes a filesystem-backed Source rooted under dir.
func NewIOSource(dir string) (ip *IOSource, err error) {
	var i IOSource
	i.dir = path.Join(dir, "source")

	if err = os.MkdirAll(i.dir, 0744); err != nil {
		return nil, fmt.Errorf("create source directory %q: %w", i.dir, err)
	}

	return &i, nil
}

// IOSource implements Source using the local filesystem.
type IOSource struct {
	dir string
}

// Export writes the contents of r to filename under prefix.
func (i *IOSource) Export(ctx context.Context, prefix, filename string, r io.Reader) (newFilename string, err error) {
	var f *os.File
	dir := path.Join(i.dir, prefix)
	if err = os.MkdirAll(dir, 0744); err != nil {
		return "", fmt.Errorf("create export directory %q: %w", dir, err)
	}

	filePath := path.Join(dir, filename)
	if f, err = os.Create(filePath); err != nil {
		return "", fmt.Errorf("error creating file <%s>: %w", filename, err)
	}
	defer f.Close()

	if _, err = io.Copy(f, r); err != nil {
		return "", fmt.Errorf("copy export file %q: %w", filename, err)
	}

	return filename, nil
}

// Import copies the contents of filename under prefix into w.
func (i *IOSource) Import(ctx context.Context, prefix, filename string, w io.Writer) (err error) {
	var f *os.File
	dir := path.Join(i.dir, prefix)
	filePath := path.Join(dir, filename)
	if f, err = os.Open(filePath); err != nil {
		return os.ErrNotExist
	}
	defer f.Close()

	if _, err = io.Copy(w, f); err != nil {
		return fmt.Errorf("copy import file %q: %w", filename, err)
	}

	return nil
}

// Get opens filename under prefix and passes its reader to fn.
func (i *IOSource) Get(ctx context.Context, prefix, filename string, fn func(io.Reader) error) (err error) {
	var f *os.File
	dir := path.Join(i.dir, prefix)
	filePath := path.Join(dir, filename)
	if f, err = os.Open(filePath); err != nil {
		return os.ErrNotExist
	}
	defer f.Close()

	return fn(f)
}

// GetNext returns the next filename under prefix lexicographically greater than lastFilename.
func (i *IOSource) GetNext(ctx context.Context, prefix, lastFilename string) (filename string, err error) {
	wfn := func(walkingFile string, info os.FileInfo, ierr error) (err error) {
		if ierr != nil {
			return nil
		}

		if info.IsDir() {
			return nil
		}

		walkingFile = filepath.Base(walkingFile)
		if walkingFile <= lastFilename {
			return nil
		}

		if strings.Index(walkingFile, prefix) != 0 {
			return nil
		}

		filename = walkingFile
		return errBreak
	}

	dir := path.Join(i.dir, prefix)
	if err = filepath.Walk(dir, wfn); err == errBreak {
		return filename, nil
	}

	return filename, io.EOF
}

// GetNextList returns up to maxKeys filenames under prefix lexicographically greater than lastFilename.
func (i *IOSource) GetNextList(ctx context.Context, prefix, lastFilename string, maxKeys int64) (filenames []string, err error) {
	if maxKeys <= 0 {
		return nil, io.EOF
	}

	wfn := func(walkingFile string, info os.FileInfo, ierr error) (err error) {
		if ierr != nil {
			return nil
		}

		if info.IsDir() {
			return nil
		}

		walkingFile = filepath.Base(walkingFile)
		if walkingFile <= lastFilename {
			return nil
		}

		if strings.Index(walkingFile, prefix) != 0 {
			return nil
		}

		filenames = append(filenames, walkingFile)

		if len(filenames) >= int(maxKeys) {
			return errBreak
		}

		return nil
	}

	dir := path.Join(i.dir, prefix)
	_ = filepath.Walk(dir, wfn)
	if len(filenames) == 0 {
		return nil, io.EOF
	}

	return filenames, nil
}

// GetInfo returns metadata and a SHA-256 hash for filename under prefix.
func (i *IOSource) GetInfo(ctx context.Context, prefix, filename string) (info Info, err error) {
	dir := path.Join(i.dir, prefix)
	filePath := path.Join(dir, filename)

	var fi os.FileInfo
	if fi, err = os.Stat(filePath); err != nil {
		return info, fmt.Errorf("stat file %q: %w", filePath, err)
	}

	info.Key = filename
	info.Size = fi.Size()
	info.LastModified = fi.ModTime().Unix()
	info.Hash, err = i.getFileHash(filePath)
	return info, err
}

func (i *IOSource) getFileHash(filePath string) (out string, err error) {
	var file *os.File
	if file, err = os.Open(filePath); err != nil {
		return "", fmt.Errorf("open file %q: %w", filePath, err)
	}
	defer file.Close()

	// Create a new SHA-256 hash instance
	hash := sha256.New()

	// Copy the file content into the hash
	if _, err = io.Copy(hash, file); err != nil {
		return "", fmt.Errorf("hash file %q: %w", filePath, err)
	}

	return string(hash.Sum(nil)), nil
}
