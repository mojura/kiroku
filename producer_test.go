package kiroku

import (
	"bytes"
	"context"
	"io"
	"os"
	"reflect"
	"testing"
	"time"
)

func TestNewProducer(t *testing.T) {
	type args struct {
		o                    Options
		src                  Source
		avoidDirectoryCreate bool
	}

	type testcase struct {
		name    string
		args    args
		wantErr bool
	}

	tests := []testcase{
		{
			name: "basic",
			args: args{
				o: MakeOptions("./testing", "test"),
				src: newMockSource(
					func(ctx context.Context, prefix, filename string, r io.Reader) (string, error) { return filename, nil },
					func(ctx context.Context, prefix, filename string, w io.Writer) error { return nil },
					func(ctx context.Context, prefix, filename string, fn func(io.Reader) error) error { return nil },
					func(ctx context.Context, prefix, lastFilename string) (filename string, err error) { return "", nil },
					func(ctx context.Context, prefix, lastFilename string, maxKeys int64) (filenames []string, err error) {
						return []string{}, nil
					},
					func(ctx context.Context, prefix, filename string) (Info, error) {
						return Info{}, io.EOF
					},
				),
			},
			wantErr: false,
		},
		{
			name: "basic with namespace",
			args: args{
				o: Options{
					Dir:       "./testing",
					Name:      "testing",
					Namespace: "scoped",
				},
				src: newMockSource(
					func(ctx context.Context, prefix, filename string, r io.Reader) (string, error) { return filename, nil },
					func(ctx context.Context, prefix, filename string, w io.Writer) error { return nil },
					func(ctx context.Context, prefix, filename string, fn func(io.Reader) error) error { return nil },
					func(ctx context.Context, prefix, lastFilename string) (filename string, err error) { return "", nil },
					func(ctx context.Context, prefix, lastFilename string, maxKeys int64) (filenames []string, err error) {
						return []string{}, nil
					},
					func(ctx context.Context, prefix, filename string) (Info, error) {
						return Info{}, io.EOF
					},
				),
			},
			wantErr: false,
		},
		{
			name: "invalid",
			args: args{
				o: MakeOptions("", ""),
				src: newMockSource(
					func(ctx context.Context, prefix, filename string, r io.Reader) (string, error) { return filename, nil },
					func(ctx context.Context, prefix, filename string, w io.Writer) error { return nil },
					func(ctx context.Context, prefix, filename string, fn func(io.Reader) error) error { return nil },
					func(ctx context.Context, prefix, lastFilename string) (filename string, err error) { return "", nil },
					func(ctx context.Context, prefix, lastFilename string, maxKeys int64) (filenames []string, err error) {
						return []string{}, nil
					},
					func(ctx context.Context, prefix, filename string) (Info, error) {
						return Info{}, io.EOF
					},
				),
				avoidDirectoryCreate: true,
			},
			wantErr: true,
		},
		{
			name: "missing directory",
			args: args{
				o: MakeOptions("./testing", "test"),
				src: newMockSource(
					func(ctx context.Context, prefix, filename string, r io.Reader) (string, error) { return filename, nil },
					func(ctx context.Context, prefix, filename string, w io.Writer) error { return nil },
					func(ctx context.Context, prefix, filename string, fn func(io.Reader) error) error { return nil },
					func(ctx context.Context, prefix, lastFilename string) (filename string, err error) { return "", nil },
					func(ctx context.Context, prefix, lastFilename string, maxKeys int64) (filenames []string, err error) {
						return []string{}, nil
					},
					func(ctx context.Context, prefix, filename string) (Info, error) {
						return Info{}, io.EOF
					},
				),
				avoidDirectoryCreate: true,
			},
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if !tt.args.avoidDirectoryCreate {
				if err := os.Mkdir(tt.args.o.Dir, 0744); err != nil {
					t.Fatal(err)
				}
				defer os.RemoveAll(tt.args.o.Dir)
			}

			p, err := NewProducer(tt.args.o, tt.args.src)
			if err == nil {
				defer p.Close()
			}

			if (err != nil) != tt.wantErr {
				t.Errorf("NewProducer() error = %v, wantErr %v", err, tt.wantErr)
				return
			}
		})
	}
}

func TestProducer_BatchBlock(t *testing.T) {
	type fields struct {
		ctx  func() context.Context
		opts Options
		src  Source
	}

	type args struct {
		values [][]byte
	}

	type testcase struct {
		name    string
		fields  fields
		args    args
		wantErr bool
	}

	tests := []testcase{
		{
			name: "basic",
			fields: fields{
				ctx: func() context.Context {
					return context.Background()
				},
				opts: MakeOptions("./testing", "basic"),
				src: newMockSource(
					func(ctx context.Context, prefix, filename string, r io.Reader) (string, error) { return filename, nil },
					func(ctx context.Context, prefix, filename string, w io.Writer) error { return nil },
					func(ctx context.Context, prefix, filename string, fn func(io.Reader) error) error { return nil },
					func(ctx context.Context, prefix, lastFilename string) (filename string, err error) { return "", nil },
					func(ctx context.Context, prefix, lastFilename string, maxKeys int64) (filenames []string, err error) {
						return []string{}, nil
					},
					func(ctx context.Context, prefix, filename string) (Info, error) {
						return Info{}, io.EOF
					},
				),
			},
			args: args{
				values: [][]byte{
					[]byte("foobar"),
				},
			},
			wantErr: false,
		},
		{
			name: "multiple",
			fields: fields{
				ctx: func() context.Context {
					return context.Background()
				},
				opts: MakeOptions("./testing", "basic"),
				src: newMockSource(
					func(ctx context.Context, prefix, filename string, r io.Reader) (string, error) { return filename, nil },
					func(ctx context.Context, prefix, filename string, w io.Writer) error { return nil },
					func(ctx context.Context, prefix, filename string, fn func(io.Reader) error) error { return nil },
					func(ctx context.Context, prefix, lastFilename string) (filename string, err error) { return "", nil },
					func(ctx context.Context, prefix, lastFilename string, maxKeys int64) (filenames []string, err error) {
						return []string{}, nil
					},
					func(ctx context.Context, prefix, filename string) (Info, error) {
						return Info{}, io.EOF
					},
				),
			},
			args: args{
				values: [][]byte{
					[]byte("foo"),
					[]byte("bar"),
					[]byte("baz"),
				},
			},
			wantErr: false,
		},
		{
			name: "cancelled context",
			fields: fields{
				ctx: func() context.Context {
					ctx, cancel := context.WithCancel(context.Background())
					cancel()
					return ctx
				},
				opts: MakeOptions("./testing", "basic"),
				src: newMockSource(
					func(ctx context.Context, prefix, filename string, r io.Reader) (string, error) { return filename, nil },
					func(ctx context.Context, prefix, filename string, w io.Writer) error { return nil },
					func(ctx context.Context, prefix, filename string, fn func(io.Reader) error) error { return nil },
					func(ctx context.Context, prefix, lastFilename string) (filename string, err error) { return "", nil },
					func(ctx context.Context, prefix, lastFilename string, maxKeys int64) (filenames []string, err error) {
						return []string{}, nil
					},
					func(ctx context.Context, prefix, filename string) (Info, error) {
						return Info{}, io.EOF
					},
				),
			},
			args: args{
				values: [][]byte{
					[]byte("foobar"),
				},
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

			tt.fields.opts.BatchDuration = time.Millisecond * 10
			p, err := NewProducerWithContext(tt.fields.ctx(), tt.fields.opts, tt.fields.src)
			if err != nil {
				t.Fatal(err)
			}
			defer p.Close()

			for _, value := range tt.args.values {
				if err := p.BatchBlock(value); (err != nil) != tt.wantErr {
					t.Errorf("Producer.BatchBlock() error = %v, wantErr %v", err, tt.wantErr)
				}
			}
		})
	}
}

func TestProducer_Snapshot(t *testing.T) {
	type fields struct {
		ctx  func() context.Context
		opts Options
		src  Source
	}

	type args struct {
		values [][]byte
	}

	type testcase struct {
		name    string
		fields  fields
		args    args
		wantErr bool
	}

	tests := []testcase{
		{
			name: "basic",
			fields: fields{
				ctx: func() context.Context {
					return context.Background()
				},
				opts: MakeOptions("./testing", "basic"),
				src: newMockSource(
					func(ctx context.Context, prefix, filename string, r io.Reader) (string, error) { return filename, nil },
					func(ctx context.Context, prefix, filename string, w io.Writer) error { return nil },
					func(ctx context.Context, prefix, filename string, fn func(io.Reader) error) error { return nil },
					func(ctx context.Context, prefix, lastFilename string) (filename string, err error) { return "", nil },
					func(ctx context.Context, prefix, lastFilename string, maxKeys int64) (filenames []string, err error) {
						return []string{}, nil
					},
					func(ctx context.Context, prefix, filename string) (Info, error) {
						return Info{}, io.EOF
					},
				),
			},
			args: args{
				values: [][]byte{
					[]byte("foobar"),
				},
			},
			wantErr: false,
		},
		{
			name: "multiple",
			fields: fields{
				ctx: func() context.Context {
					return context.Background()
				},
				opts: MakeOptions("./testing", "basic"),
				src: newMockSource(
					func(ctx context.Context, prefix, filename string, r io.Reader) (string, error) { return filename, nil },
					func(ctx context.Context, prefix, filename string, w io.Writer) error { return nil },
					func(ctx context.Context, prefix, filename string, fn func(io.Reader) error) error { return nil },
					func(ctx context.Context, prefix, lastFilename string) (filename string, err error) { return "", nil },
					func(ctx context.Context, prefix, lastFilename string, maxKeys int64) (filenames []string, err error) {
						return []string{}, nil
					},
					func(ctx context.Context, prefix, filename string) (Info, error) {
						return Info{}, io.EOF
					},
				),
			},
			args: args{
				values: [][]byte{
					[]byte("foo"),
					[]byte("bar"),
					[]byte("baz"),
				},
			},
			wantErr: false,
		},
		{
			name: "cancelled context",
			fields: fields{
				ctx: func() context.Context {
					ctx, cancel := context.WithCancel(context.Background())
					cancel()
					return ctx
				},
				opts: MakeOptions("./testing", "basic"),
				src: newMockSource(
					func(ctx context.Context, prefix, filename string, r io.Reader) (string, error) { return filename, nil },
					func(ctx context.Context, prefix, filename string, w io.Writer) error { return nil },
					func(ctx context.Context, prefix, filename string, fn func(io.Reader) error) error { return nil },
					func(ctx context.Context, prefix, lastFilename string) (filename string, err error) { return "", nil },
					func(ctx context.Context, prefix, lastFilename string, maxKeys int64) (filenames []string, err error) {
						return []string{}, nil
					},
					func(ctx context.Context, prefix, filename string) (Info, error) {
						return Info{}, io.EOF
					},
				),
			},
			args: args{
				values: [][]byte{
					[]byte("foobar"),
				},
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

			p, err := NewProducerWithContext(tt.fields.ctx(), tt.fields.opts, tt.fields.src)
			if err != nil {
				t.Fatal(err)
			}
			defer p.Close()

			if err := p.Snapshot(func(ss *Snapshot) (err error) {
				for _, value := range tt.args.values {
					if err = ss.Write(value); err != nil {
						return
					}
				}

				return
			}); (err != nil) != tt.wantErr {
				t.Errorf("Producer.Snapshot() error = %v, wantErr %v", err, tt.wantErr)
			}
		})
	}
}

func TestProducer_Meta(t *testing.T) {
	type fields struct {
		opts       Options
		src        Source
		closeEarly bool
		onUpdate   func(Type, *Reader) error
	}

	type teststruct struct {
		name     string
		fields   fields
		wantMeta Meta
		wantErr  bool
	}

	tests := []teststruct{
		{
			name: "basic",
			fields: fields{
				opts: MakeOptions("./testing", "test"),
				src: newMockSource(
					func(ctx context.Context, prefix, filename string, r io.Reader) (string, error) { return filename, nil },
					func(ctx context.Context, prefix, filename string, w io.Writer) error { return nil },
					func(ctx context.Context, prefix, filename string, fn func(io.Reader) error) error { return nil },
					func(ctx context.Context, prefix, lastFilename string) (filename string, err error) { return "", nil },
					func(ctx context.Context, prefix, lastFilename string, maxKeys int64) (filenames []string, err error) {
						return []string{}, nil
					},
					func(ctx context.Context, prefix, filename string) (Info, error) {
						return Info{}, io.EOF
					},
				),
				onUpdate: func(typ Type, r *Reader) (err error) {
					return
				},
			},
			wantMeta: Meta{
				LastProcessedTimestamp: 0,
				LastProcessedType:      TypeInvalid,
			},
			wantErr: false,
		},
		{
			name: "closed",
			fields: fields{
				opts: MakeOptions("./testing", "test"),
				src: newMockSource(
					func(ctx context.Context, prefix, filename string, r io.Reader) (string, error) { return filename, nil },
					func(ctx context.Context, prefix, filename string, w io.Writer) error { return nil },
					func(ctx context.Context, prefix, filename string, fn func(io.Reader) error) error { return nil },
					func(ctx context.Context, prefix, lastFilename string) (filename string, err error) { return "", nil },
					func(ctx context.Context, prefix, lastFilename string, maxKeys int64) (filenames []string, err error) {
						return []string{}, nil
					},
					func(ctx context.Context, prefix, filename string) (Info, error) {
						return Info{}, io.EOF
					},
				),
				onUpdate: func(typ Type, r *Reader) (err error) {
					return
				},
				closeEarly: true,
			},
			wantMeta: Meta{
				LastProcessedTimestamp: 0,
				LastProcessedType:      TypeInvalid,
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

			p, err := NewProducer(tt.fields.opts, tt.fields.src)
			if err != nil {
				t.Fatal(err)
			}

			defer func() { _ = p.Close() }()

			if tt.fields.closeEarly {
				if err = p.Close(); err != nil {
					t.Fatal(err)
				}
			}

			gotMeta, err := p.Meta()
			if (err != nil) != tt.wantErr {
				t.Errorf("Consumer.Meta() error = %v, wantErr %v", err, tt.wantErr)
				return
			}

			if !reflect.DeepEqual(gotMeta, tt.wantMeta) {
				t.Errorf("Consumer.Meta() = %v, want %v", gotMeta, tt.wantMeta)
			}
		})
	}
}

func TestProducer_Close(t *testing.T) {
	type fields struct {
		ctx  func() context.Context
		opts Options
		src  Source
	}

	type testcase struct {
		name    string
		fields  fields
		wantErr bool
	}

	tests := []testcase{
		{
			name: "basic",
			fields: fields{
				ctx: func() context.Context {
					return context.Background()
				},
				opts: MakeOptions("./testing", "test"),
				src: newMockSource(
					func(ctx context.Context, prefix, filename string, r io.Reader) (string, error) { return filename, nil },
					func(ctx context.Context, prefix, filename string, w io.Writer) error { return nil },
					func(ctx context.Context, prefix, filename string, fn func(io.Reader) error) error { return nil },
					func(ctx context.Context, prefix, lastFilename string) (filename string, err error) { return "", nil },
					func(ctx context.Context, prefix, lastFilename string, maxKeys int64) (filenames []string, err error) {
						return []string{}, nil
					},
					func(ctx context.Context, prefix, filename string) (Info, error) {
						return Info{}, io.EOF
					},
				),
			},
			wantErr: false,
		},
		{
			name: "closed",
			fields: fields{
				ctx: func() context.Context {
					ctx, cancel := context.WithCancel(context.Background())
					cancel()
					return ctx
				},
				opts: MakeOptions("./testing", "test"),
				src: newMockSource(
					func(ctx context.Context, prefix, filename string, r io.Reader) (string, error) { return filename, nil },
					func(ctx context.Context, prefix, filename string, w io.Writer) error { return nil },
					func(ctx context.Context, prefix, filename string, fn func(io.Reader) error) error { return nil },
					func(ctx context.Context, prefix, lastFilename string) (filename string, err error) { return "", nil },
					func(ctx context.Context, prefix, lastFilename string, maxKeys int64) (filenames []string, err error) {
						return []string{}, nil
					},
					func(ctx context.Context, prefix, filename string) (Info, error) {
						return Info{}, io.EOF
					},
				),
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

			p, err := NewProducerWithContext(tt.fields.ctx(), tt.fields.opts, tt.fields.src)
			if err != nil {
				t.Fatal(err)
			}

			if err := p.Close(); (err != nil) != tt.wantErr {
				t.Errorf("Producer.Close() error = %v, wantErr %v", err, tt.wantErr)
			}
		})
	}
}

func TestProducer_exportAndRemove(t *testing.T) {
	type fields struct {
		ctx         func() context.Context
		opts        Options
		src         Source
		filetype    Type
		avoidCreate bool
	}

	type testcase struct {
		name    string
		fields  fields
		wantErr bool
	}

	tests := []testcase{
		{
			name: "basic",
			fields: fields{
				ctx: func() context.Context {
					return context.Background()
				},
				opts: MakeOptions("./testing", "test"),
				src: newMockSource(
					func(ctx context.Context, prefix, filename string, r io.Reader) (string, error) { return filename, nil },
					func(ctx context.Context, prefix, filename string, w io.Writer) error { return nil },
					func(ctx context.Context, prefix, filename string, fn func(io.Reader) error) error { return nil },
					func(ctx context.Context, prefix, lastFilename string) (filename string, err error) { return "", nil },
					func(ctx context.Context, prefix, lastFilename string, maxKeys int64) (filenames []string, err error) {
						return []string{}, nil
					},
					func(ctx context.Context, prefix, filename string) (Info, error) {
						return Info{}, io.EOF
					},
				),
				filetype: TypeChunk,
			},
			wantErr: false,
		},
		{
			name: "no source",
			fields: fields{
				ctx: func() context.Context {
					return context.Background()
				},
				opts:     MakeOptions("./testing", "test"),
				src:      nil,
				filetype: TypeChunk,
			},
			wantErr: false,
		},
		{
			name: "snapshot",
			fields: fields{
				ctx: func() context.Context {
					return context.Background()
				},
				opts: MakeOptions("./testing", "test"),
				src: newMockSource(
					func(ctx context.Context, prefix, filename string, r io.Reader) (string, error) { return filename, nil },
					func(ctx context.Context, prefix, filename string, w io.Writer) error { return nil },
					func(ctx context.Context, prefix, filename string, fn func(io.Reader) error) error { return nil },
					func(ctx context.Context, prefix, lastFilename string) (filename string, err error) { return "", nil },
					func(ctx context.Context, prefix, lastFilename string, maxKeys int64) (filenames []string, err error) {
						return []string{}, nil
					},
					func(ctx context.Context, prefix, filename string) (Info, error) {
						return Info{}, io.EOF
					},
				),
				filetype: TypeSnapshot,
			},
			wantErr: false,
		},
		{
			name: "missing file",
			fields: fields{
				ctx: func() context.Context {
					return context.Background()
				},
				opts: MakeOptions("./testing", "test"),
				src: newMockSource(
					func(ctx context.Context, prefix, filename string, r io.Reader) (string, error) { return filename, nil },
					func(ctx context.Context, prefix, filename string, w io.Writer) error { return nil },
					func(ctx context.Context, prefix, filename string, fn func(io.Reader) error) error { return nil },
					func(ctx context.Context, prefix, lastFilename string) (filename string, err error) { return "", nil },
					func(ctx context.Context, prefix, lastFilename string, maxKeys int64) (filenames []string, err error) {
						return []string{}, nil
					},
					func(ctx context.Context, prefix, filename string) (Info, error) {
						return Info{}, io.EOF
					},
				),
				filetype:    TypeSnapshot,
				avoidCreate: true,
			},
			wantErr: true,
		},
		{
			name: "error exporting chunk",
			fields: fields{
				ctx: func() context.Context {
					return context.Background()
				},
				opts: MakeOptions("./testing", "test"),
				src: newMockSource(
					func(ctx context.Context, prefix, filename string, r io.Reader) (string, error) {
						return filename, io.EOF
					},
					func(ctx context.Context, prefix, filename string, w io.Writer) error { return nil },
					func(ctx context.Context, prefix, filename string, fn func(io.Reader) error) error { return nil },
					func(ctx context.Context, prefix, lastFilename string) (filename string, err error) { return "", nil },
					func(ctx context.Context, prefix, lastFilename string, maxKeys int64) (filenames []string, err error) {
						return []string{}, nil
					},
					func(ctx context.Context, prefix, filename string) (Info, error) {
						return Info{}, io.EOF
					},
				),
				filetype: TypeChunk,
			},
			wantErr: true,
		},
		{
			name: "error exporting snapshot name",
			fields: fields{
				ctx: func() context.Context {
					return context.Background()
				},
				opts: MakeOptions("./testing", "test"),
				src: newMockSource(
					func() func(ctx context.Context, prefix, filename string, r io.Reader) (string, error) {
						var count int
						return func(ctx context.Context, prefix, filename string, r io.Reader) (string, error) {
							count++
							if count < 2 {
								return filename, nil
							}
							return filename, io.EOF
						}
					}(),
					func(ctx context.Context, prefix, filename string, w io.Writer) error { return nil },
					func(ctx context.Context, prefix, filename string, fn func(io.Reader) error) error { return nil },
					func(ctx context.Context, prefix, lastFilename string) (filename string, err error) { return "", nil },
					func(ctx context.Context, prefix, lastFilename string, maxKeys int64) (filenames []string, err error) {
						return []string{}, nil
					},
					func(ctx context.Context, prefix, filename string) (Info, error) {
						return Info{}, io.EOF
					},
				),
				filetype: TypeSnapshot,
			},
			wantErr: true,
		},
		{
			name: "bad export filename",
			fields: fields{
				ctx: func() context.Context {
					return context.Background()
				},
				opts: MakeOptions("./testing", "test"),
				src: newMockSource(
					func(ctx context.Context, prefix, filename string, r io.Reader) (string, error) {
						return "foo." + filename, nil
					},
					func(ctx context.Context, prefix, filename string, w io.Writer) error { return nil },
					func(ctx context.Context, prefix, filename string, fn func(io.Reader) error) error { return nil },
					func(ctx context.Context, prefix, lastFilename string) (filename string, err error) { return "", nil },
					func(ctx context.Context, prefix, lastFilename string, maxKeys int64) (filenames []string, err error) {
						return []string{}, nil
					},
					func(ctx context.Context, prefix, filename string) (Info, error) {
						return Info{}, io.EOF
					},
				),
				filetype: TypeChunk,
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

			ctx, cancel := context.WithCancel(tt.fields.ctx())
			p, err := NewProducerWithContext(ctx, tt.fields.opts, tt.fields.src)
			if err != nil {
				t.Fatal(err)
			}
			defer p.Close()

			// The producer's watcher exports and removes the chunks it finds in
			// its directory, so it is stopped before this test makes one and
			// calls exportAndRemove itself
			cancel()
			p.w.waitToComplete()

			fn := makeFilename(tt.fields.opts.FullName(), time.Now().UnixNano(), tt.fields.filetype)

			var w *Writer
			if !tt.fields.avoidCreate {
				if w, err = newWriter(tt.fields.opts.Dir, fn); err != nil {
					t.Fatal(err)
				}

				if err = w.Close(); err != nil {
					t.Fatal(err)
				}
			}

			if err = p.exportAndRemove(fn); (err != nil) != tt.wantErr {
				t.Errorf("Producer.exportAndRemove() error = %v, wantErr %v", err, tt.wantErr)
			}

			if err != nil {
				return
			}

			if _, err = os.Open(w.filepath); err == nil {
				t.Fatal("expected error for opening file, received nil")
			}
		})
	}
}

func TestProducer_transaction(t *testing.T) {
	type fields struct {
		ctx      func() context.Context
		opts     Options
		src      Source
		filetype Type

		avoidDirectoryCreate bool
		adjustFilename       bool
		errorCreatingWriter  bool
		returnError          bool
	}

	type testcase struct {
		name    string
		fields  fields
		wantErr bool
	}

	tests := []testcase{
		{
			name: "basic",
			fields: fields{
				ctx: func() context.Context {
					return context.Background()
				},
				opts: MakeOptions("./testing", "test"),
				src: newMockSource(
					func(ctx context.Context, prefix, filename string, r io.Reader) (string, error) { return filename, nil },
					func(ctx context.Context, prefix, filename string, w io.Writer) error { return nil },
					func(ctx context.Context, prefix, filename string, fn func(io.Reader) error) error { return nil },
					func(ctx context.Context, prefix, lastFilename string) (filename string, err error) { return "", nil },
					func(ctx context.Context, prefix, lastFilename string, maxKeys int64) (filenames []string, err error) {
						return []string{}, nil
					},
					func(ctx context.Context, prefix, filename string) (Info, error) {
						return Info{}, io.EOF
					},
				),
				filetype: TypeChunk,
			},
			wantErr: false,
		},
		{
			name: "missing file",
			fields: fields{
				ctx: func() context.Context {
					return context.Background()
				},
				opts: MakeOptions("./testing", "test"),
				src: newMockSource(
					func(ctx context.Context, prefix, filename string, r io.Reader) (string, error) { return filename, nil },
					func(ctx context.Context, prefix, filename string, w io.Writer) error { return nil },
					func(ctx context.Context, prefix, filename string, fn func(io.Reader) error) error { return nil },
					func(ctx context.Context, prefix, lastFilename string) (filename string, err error) { return "", nil },
					func(ctx context.Context, prefix, lastFilename string, maxKeys int64) (filenames []string, err error) {
						return []string{}, nil
					},
					func(ctx context.Context, prefix, filename string) (Info, error) {
						return Info{}, io.EOF
					},
				),
				filetype:       TypeChunk,
				adjustFilename: true,
			},
			wantErr: true,
		},
		{
			name: "missing filepath",
			fields: fields{
				ctx: func() context.Context {
					return context.Background()
				},
				opts: MakeOptions("./testing", "test"),
				src: newMockSource(
					func(ctx context.Context, prefix, filename string, r io.Reader) (string, error) { return filename, nil },
					func(ctx context.Context, prefix, filename string, w io.Writer) error { return nil },
					func(ctx context.Context, prefix, filename string, fn func(io.Reader) error) error { return nil },
					func(ctx context.Context, prefix, lastFilename string) (filename string, err error) { return "", nil },
					func(ctx context.Context, prefix, lastFilename string, maxKeys int64) (filenames []string, err error) {
						return []string{}, nil
					},
					func(ctx context.Context, prefix, filename string) (Info, error) {
						return Info{}, io.EOF
					},
				),
				filetype:    TypeChunk,
				returnError: true,
			},
			wantErr: true,
		},
		{
			name: "error creating writer",
			fields: fields{
				ctx: func() context.Context {
					return context.Background()
				},
				opts: MakeOptions("./testing", "test"),
				src: newMockSource(
					func(ctx context.Context, prefix, filename string, r io.Reader) (string, error) { return filename, nil },
					func(ctx context.Context, prefix, filename string, w io.Writer) error { return nil },
					func(ctx context.Context, prefix, filename string, fn func(io.Reader) error) error { return nil },
					func(ctx context.Context, prefix, lastFilename string) (filename string, err error) { return "", nil },
					func(ctx context.Context, prefix, lastFilename string, maxKeys int64) (filenames []string, err error) {
						return []string{}, nil
					},
					func(ctx context.Context, prefix, filename string) (Info, error) {
						return Info{}, io.EOF
					},
				),
				filetype:            TypeChunk,
				errorCreatingWriter: true,
			},
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if !tt.fields.avoidDirectoryCreate {
				if err := os.Mkdir(tt.fields.opts.Dir, 0744); err != nil {
					t.Fatal(err)
				}
				defer os.RemoveAll(tt.fields.opts.Dir)
			}

			if tt.fields.errorCreatingWriter {
				oldCreateAppend := createAppendFile
				defer func() { createAppendFile = oldCreateAppend }()
				createAppendFile = func(filename string) (*os.File, error) {
					return nil, io.EOF
				}
			}

			p, err := NewProducerWithContext(tt.fields.ctx(), tt.fields.opts, tt.fields.src)
			if err != nil {
				t.Fatal(err)
			}
			defer p.Close()

			if err = p.transaction(TypeChunk, func(w *Writer) (err error) {
				if err = w.Write(Block("hello world")); err != nil {
					return
				}

				if tt.fields.adjustFilename {
					w.filename.Name = "EMPTY"
				}

				if tt.fields.returnError {
					return io.EOF
				}

				return
			}); (err != nil) != tt.wantErr {
				t.Errorf("Producer.transaction() error = %v, wantErr %v", err, tt.wantErr)
			}
		})
	}
}

func TestProducer_TransactionWithoutSourceWritesNoChunk(t *testing.T) {
	dir := t.TempDir()
	p, err := NewProducer(MakeOptions(dir, "test"), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()

	// A producer without a Source has nowhere to export a chunk, so it must
	// not need to create one: its directory is made read-only
	if err = os.Chmod(dir, 0o500); err != nil {
		t.Fatal(err)
	}
	defer os.Chmod(dir, 0o700)

	if err = p.Transaction(func(txn *Transaction) error {
		return txn.Write([]byte("hello world"))
	}); err != nil {
		t.Fatalf("a transaction without a source answered <%v>", err)
	}

	if err = p.Snapshot(func(ss *Snapshot) error {
		return ss.Write([]byte("hello world"))
	}); err != nil {
		t.Fatalf("a snapshot without a source answered <%v>", err)
	}
}

func TestProducer_CloseReleasesMappedMeta(t *testing.T) {
	t.Run("normal close", func(t *testing.T) {
		p, err := NewProducer(MakeOptions(t.TempDir(), "test"), nil)
		if err != nil {
			t.Fatal(err)
		}

		if err = p.Close(); err != nil {
			t.Fatalf("Producer.Close() unexpected error: %v", err)
		}

		p.m.mux.RLock()
		closed := p.m.closed
		mm := p.m.mm
		p.m.mux.RUnlock()
		if !closed || mm != nil {
			t.Fatalf("expected mappedMeta to be closed and unmapped after Close(); closed=%v, mm=%v", closed, mm)
		}

		// Second close should return ErrIsClosed without erroring on double-close of mappedMeta
		if err = p.Close(); err == nil {
			t.Fatal("expected error on second Producer.Close(), got nil")
		}
	})

	t.Run("cancelled parent context", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		p, err := NewProducerWithContext(ctx, MakeOptions(t.TempDir(), "test"), nil)
		if err != nil {
			t.Fatal(err)
		}

		cancel()
		if err = p.Close(); err == nil {
			t.Fatal("expected ErrIsClosed when parent context is already cancelled")
		}

		p.m.mux.RLock()
		closed := p.m.closed
		mm := p.m.mm
		p.m.mux.RUnlock()
		if !closed || mm != nil {
			t.Fatalf("expected mappedMeta to be closed and unmapped even when parent ctx cancelled; closed=%v, mm=%v", closed, mm)
		}
	})
}

func TestProducer_transactionCleanupOnFailure(t *testing.T) {
	t.Run("removes temp file on rename failure", func(t *testing.T) {
		dir := t.TempDir()
		p, err := NewProducer(MakeOptions(dir, "test"), &NOOP{})
		if err != nil {
			t.Fatal(err)
		}
		defer p.Close()

		var tempPath string
		err = p.transaction(TypeChunk, func(w *Writer) error {
			tempPath = w.filepath
			if err := w.Write(Block("hello")); err != nil {
				return err
			}
			w.filename.Name = "NON_EXISTENT"
			return nil
		})
		if err == nil {
			t.Fatal("expected rename error, got nil")
		}

		if _, statErr := os.Stat(tempPath); !os.IsNotExist(statErr) {
			t.Fatalf("expected temp file %s to be removed after rename failure, statErr=%v", tempPath, statErr)
		}
	})

	t.Run("propagates writer close error and removes temp file", func(t *testing.T) {
		dir := t.TempDir()
		p, err := NewProducer(MakeOptions(dir, "test"), &NOOP{})
		if err != nil {
			t.Fatal(err)
		}
		defer p.Close()

		var tempPath string
		err = p.transaction(TypeChunk, func(w *Writer) error {
			tempPath = w.filepath
			if err := w.Write(Block("hello")); err != nil {
				return err
			}
			// Closing writer early causes transaction's w.Close() to return ErrIsClosed
			return w.Close()
		})
		if err == nil {
			t.Fatal("expected writer close error, got nil")
		}

		if _, statErr := os.Stat(tempPath); !os.IsNotExist(statErr) {
			t.Fatalf("expected temp file %s to be removed after close error, statErr=%v", tempPath, statErr)
		}
	})
}

func TestProducer_SnapshotUsesReturnedFilename(t *testing.T) {
	var (
		sourceDir   = t.TempDir()
		producerDir = t.TempDir()
		consumerDir = t.TempDir()
		wantPayload = []byte("snapshot payload")
		wantName    = makeFilename("test", 999999, TypeSnapshot).String()
	)

	ioSrc, err := NewIOSource(sourceDir)
	if err != nil {
		t.Fatal(err)
	}

	// Simulate a source-proxy that assigns its own timestamp on Export.
	proxySrc := newMockSource(
		func(ctx context.Context, prefix, filename string, r io.Reader) (string, error) {
			switch prefix {
			case "test":
				return ioSrc.Export(ctx, prefix, wantName, r)
			default:
				return ioSrc.Export(ctx, prefix, filename, r)
			}
		},
		ioSrc.Import,
		ioSrc.Get,
		ioSrc.GetNext,
		ioSrc.GetNextList,
		ioSrc.GetInfo,
	)

	var p *Producer
	if p, err = NewProducer(MakeOptions(producerDir, "test"), proxySrc); err != nil {
		t.Fatal(err)
	}

	if err = p.Snapshot(func(ss *Snapshot) error {
		return ss.Write(wantPayload)
	}); err != nil {
		t.Fatal(err)
	}

	if err = p.Close(); err != nil {
		t.Fatal(err)
	}

	var gotLatest string
	if err = ioSrc.Get(context.Background(), "_latestSnapshots", "test.txt", func(r io.Reader) error {
		bs, readErr := io.ReadAll(r)
		if readErr != nil {
			return readErr
		}

		gotLatest = string(bs)
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	if gotLatest != wantName {
		t.Fatalf("_latestSnapshots/test.txt = %q, want %q", gotLatest, wantName)
	}

	var (
		gotType    Type
		gotPayload []byte
	)

	err = NewOneShotConsumer(MakeOptions(consumerDir, "test"), proxySrc, func(tp Type, r *Reader) error {
		gotType = tp
		return r.ForEach(0, func(b Block) error {
			gotPayload = append(gotPayload, b...)
			return nil
		})
	})
	if err != nil {
		t.Fatal(err)
	}

	if gotType != TypeSnapshot {
		t.Fatalf("consumed type = %v, want %v", gotType, TypeSnapshot)
	}

	if !bytes.Equal(gotPayload, wantPayload) {
		t.Fatalf("consumed payload = %q, want %q", gotPayload, wantPayload)
	}
}
