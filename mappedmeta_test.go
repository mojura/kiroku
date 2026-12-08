package kiroku

import (
	"errors"
	"io"
	"os"
	"testing"

	"github.com/edsrzf/mmap-go"
)

func Test_newMappedMeta(t *testing.T) {
	type args struct {
		opts Options

		avoidDirectory     bool
		setInvalidMetaSize bool
	}

	type testcase struct {
		name    string
		args    args
		wantErr bool
	}

	tests := []testcase{
		{
			name:    "basic",
			args:    args{opts: MakeOptions("./testing", "test")},
			wantErr: false,
		},
		{
			name:    "missing directory",
			args:    args{opts: MakeOptions("./testing", "test"), avoidDirectory: true},
			wantErr: true,
		},
		{
			name:    "invalid meta size",
			args:    args{opts: MakeOptions("./testing", "test"), setInvalidMetaSize: true},
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if !tt.args.avoidDirectory {
				if err := os.Mkdir(tt.args.opts.Dir, 0744); err != nil {
					t.Fatal(err)
				}
				defer os.RemoveAll(tt.args.opts.Dir)
			}

			if tt.args.setInvalidMetaSize {
				oldMeta := metaSize
				metaSize = -1
				defer func() { metaSize = oldMeta }()
			}
			_, err := newMappedMeta(tt.args.opts)
			if (err != nil) != tt.wantErr {
				t.Errorf("newMappedMeta() error = %v, wantErr %v", err, tt.wantErr)
				return
			}
		})
	}
}

func Test_mappedMeta_Get(t *testing.T) {
	type fields struct {
		opts Options

		setClosed bool
	}

	type testcase struct {
		name   string
		fields fields

		wantMeta Meta
	}

	tests := []testcase{
		{
			name:   "basic",
			fields: fields{opts: MakeOptions("./testing", "test")},
		},
		{
			name:   "closed",
			fields: fields{opts: MakeOptions("./testing", "test"), setClosed: true},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if err := os.Mkdir(tt.fields.opts.Dir, 0744); err != nil {
				t.Fatal(err)
			}
			defer os.RemoveAll(tt.fields.opts.Dir)

			m, err := newMappedMeta(tt.fields.opts)
			if err != nil {
				t.Fatal(err)
			}

			if tt.fields.setClosed {
				_ = m.Close()
			}

			meta := m.Get()
			if meta != tt.wantMeta {
				t.Errorf("mappedmeta.Get() error = %v, wantErr %v", meta, tt.wantMeta)
				return
			}
		})
	}
}

func Test_mappedMeta_Set(t *testing.T) {
	type fields struct {
		opts Options

		setClosed bool
	}

	type args struct {
		meta Meta
	}

	type testcase struct {
		name   string
		fields fields
		args   args
	}

	tests := []testcase{
		{
			name: "basic",
			args: args{
				meta: Meta{LastProcessedTimestamp: 12345, LastProcessedType: TypeSnapshot},
			},
			fields: fields{opts: MakeOptions("./testing", "test")},
		},
		{
			name:   "closed",
			fields: fields{opts: MakeOptions("./testing", "test"), setClosed: true},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if err := os.Mkdir(tt.fields.opts.Dir, 0744); err != nil {
				t.Fatal(err)
			}
			defer os.RemoveAll(tt.fields.opts.Dir)

			m, err := newMappedMeta(tt.fields.opts)
			if err != nil {
				t.Fatal(err)
			}

			if tt.fields.setClosed {
				_ = m.Close()
			}

			m.Set(tt.args.meta)

			if tt.fields.setClosed {
				return
			}

			if err = m.Close(); err != nil {
				t.Fatal(err)
			}

			if m, err = newMappedMeta(tt.fields.opts); err != nil {
				t.Fatal(err)
			}

			if *m.m != tt.args.meta {
				t.Fatalf("mappedmeta.Get() error = %v, wantErr %v", *m.m, tt.args.meta)
			}
		})
	}
}

func Test_mappedMeta_Close(t *testing.T) {
	type fields struct {
		opts Options

		setClosed       bool
		nilMemoryMap    bool
		alreadyUnmapped bool
	}

	type testcase struct {
		name   string
		fields fields

		wantErr bool
	}

	tests := []testcase{
		{
			name:   "basic",
			fields: fields{opts: MakeOptions("./testing", "test")},
		},
		{
			name:    "closed",
			fields:  fields{opts: MakeOptions("./testing", "test"), setClosed: true},
			wantErr: true,
		},
		{
			name:    "nil memory map",
			fields:  fields{opts: MakeOptions("./testing", "test"), nilMemoryMap: true},
			wantErr: false,
		},
		{
			name:    "already unmapped",
			fields:  fields{opts: MakeOptions("./testing", "test"), alreadyUnmapped: true},
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if err := os.Mkdir(tt.fields.opts.Dir, 0744); err != nil {
				t.Fatal(err)
			}
			defer os.RemoveAll(tt.fields.opts.Dir)

			m, err := newMappedMeta(tt.fields.opts)
			if err != nil {
				t.Fatal(err)
			}

			if tt.fields.setClosed {
				_ = m.Close()
			}

			if tt.fields.nilMemoryMap {
				m.mm = nil
			}

			if tt.fields.alreadyUnmapped {
				_ = m.mm.Unmap()
				m.mm = []byte{}
			}

			if err = m.Close(); (err != nil) != tt.wantErr {
				t.Errorf("mappedmeta.Close() error = %v, wantErr %v", err, tt.wantErr)
				return
			}
		})
	}
}

func Test_mappedMeta_setSize(t *testing.T) {
	type fields struct {
		opts Options

		setClosed bool
	}

	type testcase struct {
		name   string
		fields fields

		wantErr bool
	}

	tests := []testcase{
		{
			name:   "basic",
			fields: fields{opts: MakeOptions("./testing", "test")},
		},
		{
			name:    "closed",
			fields:  fields{opts: MakeOptions("./testing", "test"), setClosed: true},
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if err := os.Mkdir(tt.fields.opts.Dir, 0744); err != nil {
				t.Fatal(err)
			}
			defer os.RemoveAll(tt.fields.opts.Dir)

			m, err := newMappedMeta(tt.fields.opts)
			if err != nil {
				t.Fatal(err)
			}

			if tt.fields.setClosed {
				_ = m.Close()
			} else {
				defer m.Close()
			}

			if err = m.setSize(); (err != nil) != tt.wantErr {
				t.Errorf("mappedmeta.setSize() error = %v, wantErr %v", err, tt.wantErr)
				return
			}
		})
	}
}

func Test_mappedMeta_mapMeta(t *testing.T) {
	type fields struct {
		opts Options

		setClosed         bool
		useErrorMapRegion bool
	}

	type testcase struct {
		name   string
		fields fields

		wantErr bool
	}

	tests := []testcase{
		{
			name:   "basic",
			fields: fields{opts: MakeOptions("./testing", "test")},
		},
		{
			name: "error mapping",
			fields: fields{
				opts:              MakeOptions("./testing", "test"),
				useErrorMapRegion: true,
			},
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if err := os.Mkdir(tt.fields.opts.Dir, 0744); err != nil {
				t.Fatal(err)
			}
			defer os.RemoveAll(tt.fields.opts.Dir)

			m, err := newMappedMeta(tt.fields.opts)
			if err != nil {
				t.Fatal(err)
			}

			if tt.fields.setClosed {
				_ = m.Close()
			} else {
				defer m.Close()
			}

			if tt.fields.useErrorMapRegion {
				oldMapRegion := mapRegion
				defer func() {
					mapRegion = oldMapRegion
				}()

				mapRegion = func(f *os.File, length int, prot int, flags int, offset int64) (mmap.MMap, error) {
					return nil, io.EOF
				}
			}

			if err = m.mapMeta(); (err != nil) != tt.wantErr {
				t.Errorf("mappedmeta.setSize() error = %v, wantErr %v", err, tt.wantErr)
				return
			}
		})
	}
}

func Test_mappedMeta_SetDownloaded(t *testing.T) {
	t.Run("basic", func(t *testing.T) {
		opts := MakeOptions(t.TempDir(), "test")
		m, err := newMappedMeta(opts)
		if err != nil {
			t.Fatal(err)
		}

		m.SetDownloaded(12345, TypeChunk)
		got := m.Get()
		if got.LastDownloadedTimestamp != 12345 || got.LastDownloadedType != TypeChunk {
			t.Fatalf("SetDownloaded() meta = %+v, want timestamp=12345 type=%v", got, TypeChunk)
		}

		if err := m.Close(); err != nil {
			t.Fatal(err)
		}

		// Verify persistence across reopen
		m, err = newMappedMeta(opts)
		if err != nil {
			t.Fatal(err)
		}
		defer m.Close()

		got = m.Get()
		if got.LastDownloadedTimestamp != 12345 || got.LastDownloadedType != TypeChunk {
			t.Fatalf("persisted SetDownloaded() meta = %+v, want timestamp=12345 type=%v", got, TypeChunk)
		}
	})

	t.Run("closed", func(t *testing.T) {
		opts := MakeOptions(t.TempDir(), "test")
		m, err := newMappedMeta(opts)
		if err != nil {
			t.Fatal(err)
		}
		if err := m.Close(); err != nil {
			t.Fatal(err)
		}

		// Must be a safe no-op when closed
		m.SetDownloaded(99999, TypeSnapshot)
	})
}

func Test_mappedMeta_Update(t *testing.T) {
	t.Run("basic", func(t *testing.T) {
		opts := MakeOptions(t.TempDir(), "test")
		m, err := newMappedMeta(opts)
		if err != nil {
			t.Fatal(err)
		}
		defer m.Close()

		err = m.Update(func(meta Meta) (Meta, error) {
			meta.LastProcessedTimestamp = 54321
			meta.LastProcessedType = TypeSnapshot
			return meta, nil
		})
		if err != nil {
			t.Fatalf("Update() unexpected error = %v", err)
		}

		got := m.Get()
		if got.LastProcessedTimestamp != 54321 || got.LastProcessedType != TypeSnapshot {
			t.Fatalf("Update() meta = %+v, want timestamp=54321 type=%v", got, TypeSnapshot)
		}
	})

	t.Run("callback error leaves meta unchanged", func(t *testing.T) {
		opts := MakeOptions(t.TempDir(), "test")
		m, err := newMappedMeta(opts)
		if err != nil {
			t.Fatal(err)
		}
		defer m.Close()

		initial := Meta{LastProcessedTimestamp: 100, LastProcessedType: TypeChunk}
		m.Set(initial)

		cbErr := errors.New("update failed")
		err = m.Update(func(meta Meta) (Meta, error) {
			meta.LastProcessedTimestamp = 999
			return meta, cbErr
		})
		if !errors.Is(err, cbErr) {
			t.Fatalf("Update() error = %v, want %v", err, cbErr)
		}
		if got := m.Get(); got != initial {
			t.Fatalf("Update() meta changed on error: got %+v, want %+v", got, initial)
		}
	})

	t.Run("closed", func(t *testing.T) {
		opts := MakeOptions(t.TempDir(), "test")
		m, err := newMappedMeta(opts)
		if err != nil {
			t.Fatal(err)
		}
		if err := m.Close(); err != nil {
			t.Fatal(err)
		}

		called := false
		if err := m.Update(func(meta Meta) (Meta, error) {
			called = true
			return meta, nil
		}); err != nil {
			t.Fatalf("Update() on closed unexpected error = %v", err)
		}
		if called {
			t.Fatal("Update() callback should not be called when closed")
		}
	})
}
