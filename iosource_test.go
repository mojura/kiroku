package kiroku

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

type errReader struct {
	err error
}

func (e errReader) Read([]byte) (int, error) {
	return 0, e.err
}

type errWriter struct {
	err error
}

func (e errWriter) Write([]byte) (int, error) {
	return 0, e.err
}

func TestNewIOSource(t *testing.T) {
	t.Run("basic", func(t *testing.T) {
		dir := t.TempDir()
		src, err := NewIOSource(dir)
		if err != nil {
			t.Fatalf("NewIOSource() unexpected error = %v", err)
		}

		if src == nil {
			t.Fatal("NewIOSource() returned nil")
		}

		fi, err := os.Stat(filepath.Join(dir, "source"))
		if err != nil {
			t.Fatalf("expected source directory to exist: %v", err)
		}
		if !fi.IsDir() {
			t.Fatal("expected source path to be a directory")
		}
	})

	t.Run("path blocked by file", func(t *testing.T) {
		dir := t.TempDir()
		blocker := filepath.Join(dir, "blocker")
		if err := os.WriteFile(blocker, []byte("x"), 0600); err != nil {
			t.Fatal(err)
		}

		if _, err := NewIOSource(blocker); err == nil {
			t.Fatal("NewIOSource() expected error when parent path is a file, got nil")
		}
	})
}

func TestIOSource_Export(t *testing.T) {
	ctx := context.Background()

	t.Run("basic", func(t *testing.T) {
		src, err := NewIOSource(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}

		wantName := "test.1.snapshot.kir"
		wantBody := "hello world"
		gotName, err := src.Export(ctx, "test", wantName, strings.NewReader(wantBody))
		if err != nil {
			t.Fatalf("Export() unexpected error = %v", err)
		}
		if gotName != wantName {
			t.Fatalf("Export() filename = %q, want %q", gotName, wantName)
		}

		data, err := os.ReadFile(filepath.Join(src.dir, "test", wantName))
		if err != nil {
			t.Fatalf("reading exported file: %v", err)
		}
		if string(data) != wantBody {
			t.Fatalf("exported content = %q, want %q", string(data), wantBody)
		}
	})

	t.Run("mkdir error", func(t *testing.T) {
		src, err := NewIOSource(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}

		if err := os.WriteFile(filepath.Join(src.dir, "blocked"), []byte("x"), 0600); err != nil {
			t.Fatal(err)
		}

		if _, err := src.Export(ctx, "blocked", "file.kir", strings.NewReader("data")); err == nil {
			t.Fatal("Export() expected error when prefix dir is blocked by file, got nil")
		}
	})

	t.Run("create error", func(t *testing.T) {
		src, err := NewIOSource(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}

		if err := os.MkdirAll(filepath.Join(src.dir, "test", "subdir"), 0744); err != nil {
			t.Fatal(err)
		}

		if _, err := src.Export(ctx, "test", "subdir", strings.NewReader("data")); err == nil {
			t.Fatal("Export() expected error when target filename is a directory, got nil")
		}
	})

	t.Run("reader error", func(t *testing.T) {
		src, err := NewIOSource(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}

		readErr := errors.New("read failed")
		if _, err := src.Export(ctx, "test", "test.1.block.kir", errReader{err: readErr}); !errors.Is(err, readErr) {
			t.Fatalf("Export() error = %v, want %v", err, readErr)
		}
	})
}

func TestIOSource_Import(t *testing.T) {
	ctx := context.Background()

	t.Run("basic", func(t *testing.T) {
		src, err := NewIOSource(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}

		wantBody := "imported payload"
		if _, err := src.Export(ctx, "test", "test.1.block.kir", strings.NewReader(wantBody)); err != nil {
			t.Fatal(err)
		}

		var buf bytes.Buffer
		if err := src.Import(ctx, "test", "test.1.block.kir", &buf); err != nil {
			t.Fatalf("Import() unexpected error = %v", err)
		}
		if buf.String() != wantBody {
			t.Fatalf("Import() body = %q, want %q", buf.String(), wantBody)
		}
	})

	t.Run("not found", func(t *testing.T) {
		src, err := NewIOSource(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}

		var buf bytes.Buffer
		if err := src.Import(ctx, "test", "missing.kir", &buf); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("Import() error = %v, want %v", err, os.ErrNotExist)
		}
	})

	t.Run("writer error", func(t *testing.T) {
		src, err := NewIOSource(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}

		if _, err := src.Export(ctx, "test", "test.1.block.kir", strings.NewReader("payload")); err != nil {
			t.Fatal(err)
		}

		writeErr := errors.New("write failed")
		if err := src.Import(ctx, "test", "test.1.block.kir", errWriter{err: writeErr}); !errors.Is(err, writeErr) {
			t.Fatalf("Import() error = %v, want %v", err, writeErr)
		}
	})
}

func TestIOSource_Get(t *testing.T) {
	ctx := context.Background()

	t.Run("basic", func(t *testing.T) {
		src, err := NewIOSource(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}

		wantBody := "get payload"
		if _, err := src.Export(ctx, "test", "test.1.block.kir", strings.NewReader(wantBody)); err != nil {
			t.Fatal(err)
		}

		var gotBody string
		err = src.Get(ctx, "test", "test.1.block.kir", func(r io.Reader) error {
			b, err := io.ReadAll(r)
			if err != nil {
				return err
			}
			gotBody = string(b)
			return nil
		})
		if err != nil {
			t.Fatalf("Get() unexpected error = %v", err)
		}
		if gotBody != wantBody {
			t.Fatalf("Get() body = %q, want %q", gotBody, wantBody)
		}
	})

	t.Run("not found", func(t *testing.T) {
		src, err := NewIOSource(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}

		err = src.Get(ctx, "test", "missing.kir", func(r io.Reader) error {
			t.Fatal("callback should not be invoked for missing file")
			return nil
		})
		if !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("Get() error = %v, want %v", err, os.ErrNotExist)
		}
	})

	t.Run("callback error", func(t *testing.T) {
		src, err := NewIOSource(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}

		if _, err := src.Export(ctx, "test", "test.1.block.kir", strings.NewReader("payload")); err != nil {
			t.Fatal(err)
		}

		cbErr := errors.New("callback failed")
		err = src.Get(ctx, "test", "test.1.block.kir", func(r io.Reader) error {
			return cbErr
		})
		if !errors.Is(err, cbErr) {
			t.Fatalf("Get() error = %v, want %v", err, cbErr)
		}
	})
}

func TestIOSource_GetNext(t *testing.T) {
	ctx := context.Background()

	t.Run("sequential and prefix scoped", func(t *testing.T) {
		src, err := NewIOSource(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}

		// Export files under "test", a non-matching filename under "test", and a sibling prefix "test2"
		exports := []struct {
			prefix string
			name   string
		}{
			{"test", "other.0.block.kir"},
			{"test", "test.1.snapshot.kir"},
			{"test", "test.2.block.kir"},
			{"test2", "test2.1.snapshot.kir"},
		}
		for _, e := range exports {
			if _, err := src.Export(ctx, e.prefix, e.name, strings.NewReader("x")); err != nil {
				t.Fatal(err)
			}
		}

		got, err := src.GetNext(ctx, "test", "")
		if err != nil {
			t.Fatalf("GetNext() first unexpected error = %v", err)
		}
		if got != "test.1.snapshot.kir" {
			t.Fatalf("GetNext() first = %q, want %q", got, "test.1.snapshot.kir")
		}

		got, err = src.GetNext(ctx, "test", got)
		if err != nil {
			t.Fatalf("GetNext() second unexpected error = %v", err)
		}
		if got != "test.2.block.kir" {
			t.Fatalf("GetNext() second = %q, want %q", got, "test.2.block.kir")
		}

		// Must not leak "test2.1.snapshot.kir" from sibling directory "test2"
		got, err = src.GetNext(ctx, "test", got)
		if !errors.Is(err, io.EOF) {
			t.Fatalf("GetNext() third error = %v (got=%q), want %v", err, got, io.EOF)
		}
	})

	t.Run("missing prefix directory", func(t *testing.T) {
		src, err := NewIOSource(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}

		got, err := src.GetNext(ctx, "nonexistent", "")
		if !errors.Is(err, io.EOF) {
			t.Fatalf("GetNext() error = %v, want %v", err, io.EOF)
		}
		if got != "" {
			t.Fatalf("GetNext() filename = %q, want empty", got)
		}
	})
}

func TestIOSource_GetNextList(t *testing.T) {
	ctx := context.Background()

	t.Run("pagination and filtering", func(t *testing.T) {
		src, err := NewIOSource(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}

		files := []string{
			"other.0.block.kir",
			"test.1.snapshot.kir",
			"test.2.block.kir",
			"test.3.block.kir",
		}
		for _, f := range files {
			if _, err := src.Export(ctx, "test", f, strings.NewReader("x")); err != nil {
				t.Fatal(err)
			}
		}

		got, err := src.GetNextList(ctx, "test", "", 2)
		if err != nil {
			t.Fatalf("GetNextList() page 1 error = %v", err)
		}
		want := []string{"test.1.snapshot.kir", "test.2.block.kir"}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("GetNextList() page 1 = %v, want %v", got, want)
		}

		got, err = src.GetNextList(ctx, "test", got[len(got)-1], 2)
		if err != nil {
			t.Fatalf("GetNextList() page 2 error = %v", err)
		}
		want = []string{"test.3.block.kir"}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("GetNextList() page 2 = %v, want %v", got, want)
		}

		got, err = src.GetNextList(ctx, "test", got[len(got)-1], 2)
		if !errors.Is(err, io.EOF) {
			t.Fatalf("GetNextList() page 3 error = %v, want %v", err, io.EOF)
		}
		if got != nil {
			t.Fatalf("GetNextList() page 3 = %v, want nil", got)
		}
	})

	t.Run("non-positive maxKeys", func(t *testing.T) {
		src, err := NewIOSource(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}

		if _, err := src.Export(ctx, "test", "test.1.snapshot.kir", strings.NewReader("x")); err != nil {
			t.Fatal(err)
		}

		for _, maxKeys := range []int64{0, -1} {
			got, err := src.GetNextList(ctx, "test", "", maxKeys)
			if !errors.Is(err, io.EOF) {
				t.Fatalf("GetNextList(maxKeys=%d) error = %v, want %v", maxKeys, err, io.EOF)
			}
			if got != nil {
				t.Fatalf("GetNextList(maxKeys=%d) = %v, want nil", maxKeys, got)
			}
		}
	})

	t.Run("missing prefix directory", func(t *testing.T) {
		src, err := NewIOSource(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}

		got, err := src.GetNextList(ctx, "nonexistent", "", 10)
		if !errors.Is(err, io.EOF) {
			t.Fatalf("GetNextList() error = %v, want %v", err, io.EOF)
		}
		if got != nil {
			t.Fatalf("GetNextList() = %v, want nil", got)
		}
	})
}

func TestIOSource_GetInfo(t *testing.T) {
	ctx := context.Background()

	t.Run("basic", func(t *testing.T) {
		src, err := NewIOSource(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}

		body := "some content for hashing"
		name := "test.1.snapshot.kir"
		if _, err := src.Export(ctx, "test", name, strings.NewReader(body)); err != nil {
			t.Fatal(err)
		}

		info, err := src.GetInfo(ctx, "test", name)
		if err != nil {
			t.Fatalf("GetInfo() unexpected error = %v", err)
		}

		if info.Key != name {
			t.Errorf("Info.Key = %q, want %q", info.Key, name)
		}
		if info.Size != int64(len(body)) {
			t.Errorf("Info.Size = %d, want %d", info.Size, len(body))
		}
		if info.LastModified <= 0 {
			t.Errorf("Info.LastModified = %d, want > 0", info.LastModified)
		}

		sum := sha256.Sum256([]byte(body))
		wantHash := string(sum[:])
		if info.Hash != wantHash {
			t.Errorf("Info.Hash = %x, want %x", info.Hash, wantHash)
		}
	})

	t.Run("not found", func(t *testing.T) {
		src, err := NewIOSource(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}

		if _, err := src.GetInfo(ctx, "test", "missing.kir"); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("GetInfo() error = %v, want %v", err, os.ErrNotExist)
		}
	})

	t.Run("directory returns hash error", func(t *testing.T) {
		src, err := NewIOSource(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}

		if err := os.MkdirAll(filepath.Join(src.dir, "test", "adir"), 0744); err != nil {
			t.Fatal(err)
		}

		if _, err := src.GetInfo(ctx, "test", "adir"); err == nil {
			t.Fatal("GetInfo() expected error when target is a directory, got nil")
		}
	})

	t.Run("getFileHash missing file", func(t *testing.T) {
		src, err := NewIOSource(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}

		if _, err := src.getFileHash(filepath.Join(src.dir, "does-not-exist")); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("getFileHash() error = %v, want %v", err, os.ErrNotExist)
		}
	})
}
