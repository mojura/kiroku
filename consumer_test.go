package kiroku

import (
	"context"
	"fmt"
	"io"
	"os"
	"path"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gdbu/errors"
)

func TestNewConsumer(t *testing.T) {
	type args struct {
		opts     Options
		src      Source
		onUpdate func(Type, *Reader) error

		avoidDirectory bool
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
			wantErr: false,
		},
		{
			name: "avoid directory",
			args: args{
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
				avoidDirectory: true,
			},
			wantErr: true,
		},
		{
			name: "invalid opts",
			args: args{
				opts: MakeOptions("./testing", ""),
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

			c, err := NewConsumer(tt.args.opts, tt.args.src, tt.args.onUpdate)
			if err == nil {
				defer func() { _ = c.Close() }()
			}

			if (err != nil) != tt.wantErr {
				t.Errorf("NewConsumer() error = %v, wantErr %v", err, tt.wantErr)
				return
			}
		})
	}
}

func TestNewOneShotConsumer(t *testing.T) {
	type args struct {
		opts     Options
		src      Source
		onUpdate func(Type, *Reader) error

		avoidDirectory bool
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
				opts: MakeOptions("./testing", "test"),
				src: newMockSource(
					func(ctx context.Context, prefix, filename string, r io.Reader) (string, error) { return filename, nil },
					func(ctx context.Context, prefix, filename string, w io.Writer) error { return nil },
					func() getFn {
						var count int
						return func(ctx context.Context, prefix, filename string, fn func(io.Reader) error) error {
							count++
							if count < 2 {
								return fn(strings.NewReader("test.12345.snapshot.kir"))
							}

							return fn(strings.NewReader("hello world"))
						}

					}(),
					func() getNextFn {
						var count int
						return func(ctx context.Context, prefix, lastFilename string) (filename string, err error) {
							count++
							if count < 2 {
								return "test.12345.chunk.kir", nil
							}

							return "", io.EOF
						}
					}(),
					func() getNextListFn {
						var count int
						return func(ctx context.Context, prefix, lastFilename string, maxKeys int64) (filenames []string, err error) {
							count++
							if count < 2 {
								filename := "test.12345.chunk.kir"
								return []string{filename}, nil
							}

							return nil, io.EOF
						}
					}(),
					func(ctx context.Context, prefix, filename string) (Info, error) {
						return Info{}, io.EOF
					},
				),
				onUpdate: func(typ Type, r *Reader) (err error) {
					return
				},
			},
			wantErr: false,
		},
		{
			name: "avoid directory",
			args: args{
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
				avoidDirectory: true,
			},
			wantErr: true,
		},
		{
			name: "error",
			args: args{
				opts: MakeOptions("./testing", "test"),
				src: newMockSource(
					func(ctx context.Context, prefix, filename string, r io.Reader) (string, error) { return filename, nil },
					func(ctx context.Context, prefix, filename string, w io.Writer) error { return nil },
					func(ctx context.Context, prefix, filename string, fn func(io.Reader) error) error {
						return errors.ErrIsClosed
					},
					func() getNextFn {
						var count int
						return func(ctx context.Context, prefix, lastFilename string) (filename string, err error) {
							count++
							if count < 2 {
								return "test.12345.chunk.kir", nil
							}

							return "", io.EOF
						}
					}(),
					func() getNextListFn {
						var count int
						return func(ctx context.Context, prefix, lastFilename string, maxKeys int64) (filenames []string, err error) {
							count++
							if count < 2 {
								filename := "test.12345.chunk.kir"
								return []string{filename}, nil
							}

							return nil, io.EOF
						}
					}(),
					func(ctx context.Context, prefix, filename string) (Info, error) {
						return Info{}, io.EOF
					},
				),
				onUpdate: func(typ Type, r *Reader) (err error) {
					return
				},
			},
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

			err := NewOneShotConsumer(tt.args.opts, tt.args.src, tt.args.onUpdate)
			if (err != nil) != tt.wantErr {
				t.Errorf("NewConsumer() error = %v, wantErr %v", err, tt.wantErr)
				return
			}
		})
	}
}

func TestNewOneShotConsumer_with_delay(t *testing.T) {
	var err error
	if err = os.MkdirAll("./testing", 0744); err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll("./testing")

	var opts Options
	opts.Name = "testing"
	opts.ConsumerConcurrencyCount = 4
	opts.ConsumerFileLimit = 1000
	opts.Dir = "./testing"

	var src Source
	if src, err = NewIOSource("./test_assets"); err != nil {
		t.Fatal(err)
	}

	var count int64
	onUpdate := func(t Type, r *Reader) (err error) {
		atomic.AddInt64(&count, 1)
		time.Sleep(time.Second)
		return
	}

	if err = NewOneShotConsumer(opts, src, onUpdate); err != nil {
		t.Fatal(err)
	}

	if count != 3 {
		t.Fatalf("invalid count, expected 3 and received <%d>", count)
	}
}

func TestConsumer_Meta(t *testing.T) {
	type fields struct {
		opts     Options
		src      Source
		onUpdate func(Type, *Reader) error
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
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if err := os.Mkdir(tt.fields.opts.Dir, 0744); err != nil {
				t.Fatal(err)
			}
			defer os.RemoveAll(tt.fields.opts.Dir)

			c, err := newConsumer(context.Background(), tt.fields.opts, tt.fields.src, tt.fields.onUpdate)
			if err != nil {
				t.Fatal(err)
			}

			defer func() { _ = c.Close() }()
			gotMeta, err := c.Meta()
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

func TestConsumer_Close(t *testing.T) {
	type fields struct {
		opts       Options
		src        Source
		onUpdate   func(Type, *Reader) error
		closeEarly bool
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

			c, err := newConsumer(context.Background(), tt.fields.opts, tt.fields.src, tt.fields.onUpdate)
			if err != nil {
				t.Fatal(err)
			}

			if tt.fields.closeEarly {
				c.close()
			}

			if err = c.Close(); (err != nil) != tt.wantErr {
				t.Errorf("Consumer.Close() error = %v, wantErr %v", err, tt.wantErr)
				return
			}
		})
	}
}

func TestConsumer_sync(t *testing.T) {
	type fields struct {
		opts     Options
		src      Source
		onUpdate func(Type, *Reader) error
	}

	type teststruct struct {
		name    string
		fields  fields
		wantErr bool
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
					func() getNextFn {
						var count int
						return func(ctx context.Context, prefix, lastFilename string) (filename string, err error) {
							count++
							if count < 2 {
								fn := makeFilename("test", time.Now().UnixNano(), TypeChunk)
								return fn.String(), nil
							}

							return "", io.EOF
						}
					}(),
					func() getNextListFn {
						var count int
						return func(ctx context.Context, prefix, lastFilename string, maxKeys int64) (filenames []string, err error) {
							count++
							if count < 2 {
								filename := "test.12345.chunk.kir"
								return []string{filename}, nil
							}

							return nil, io.EOF
						}
					}(),
					func(ctx context.Context, prefix, filename string) (Info, error) {
						return Info{}, io.EOF
					},
				),
				onUpdate: func(typ Type, r *Reader) (err error) {
					return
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

			c, err := newConsumer(context.Background(), tt.fields.opts, tt.fields.src, tt.fields.onUpdate)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = c.Close() }()

			if err = c.sync(); (err != nil) != tt.wantErr {
				t.Errorf("Consumer.sync() error = %v, wantErr %v", err, tt.wantErr)
				return
			}
		})
	}
}

func TestConsumer_getLatestSnapshot(t *testing.T) {
	type fields struct {
		opts     Options
		src      Source
		onUpdate func(Type, *Reader) error
	}

	type teststruct struct {
		name    string
		fields  fields
		wantErr bool
	}

	tests := []teststruct{
		{
			name: "basic",
			fields: fields{
				opts: MakeOptions("./testing", "test"),
				src: newMockSource(
					func(ctx context.Context, prefix, filename string, r io.Reader) (string, error) { return filename, nil },
					func(ctx context.Context, prefix, filename string, w io.Writer) error { return nil },
					func(ctx context.Context, prefix, filename string, fn func(io.Reader) error) error {
						return fn(strings.NewReader("text.12345.chunk.kir"))
					},
					func(ctx context.Context, prefix, lastFilename string) (filename string, err error) {
						return "helloworld.txt", nil
					},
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
			wantErr: false,
		},
		{
			name: "os.ErrNotExists",
			fields: fields{
				opts: MakeOptions("./testing", "test"),
				src: newMockSource(
					func(ctx context.Context, prefix, filename string, r io.Reader) (string, error) { return filename, nil },
					func(ctx context.Context, prefix, filename string, w io.Writer) error { return os.ErrNotExist },
					func(ctx context.Context, prefix, filename string, fn func(io.Reader) error) error {
						return os.ErrNotExist
					},
					func(ctx context.Context, prefix, lastFilename string) (filename string, err error) {
						return "", nil
					},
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
			wantErr: false,
		},
		{
			name: "EOF",
			fields: fields{
				opts: MakeOptions("./testing", "test"),
				src: newMockSource(
					func(ctx context.Context, prefix, filename string, r io.Reader) (string, error) { return filename, nil },
					func(ctx context.Context, prefix, filename string, w io.Writer) error { return io.EOF },
					func(ctx context.Context, prefix, filename string, fn func(io.Reader) error) error {
						return fn(&mockReader{
							fn: func(bs []byte) (n int, err error) {
								return 0, io.EOF
							},
						})
					},
					func(ctx context.Context, prefix, lastFilename string) (filename string, err error) {
						return "", nil
					},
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
			wantErr: false,
		},
		{
			name: "default error",
			fields: fields{
				opts: MakeOptions("./testing", "test"),
				src: newMockSource(
					func(ctx context.Context, prefix, filename string, r io.Reader) (string, error) { return filename, nil },
					func(ctx context.Context, prefix, filename string, w io.Writer) error { return io.EOF },
					func(ctx context.Context, prefix, filename string, fn func(io.Reader) error) error {
						return fn(&mockReader{
							fn: func(bs []byte) (n int, err error) {
								return 0, errors.Error("no")
							},
						})
					},
					func(ctx context.Context, prefix, lastFilename string) (filename string, err error) {
						return "", nil
					},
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
			wantErr: true,
		},
		{
			name: "download error",
			fields: fields{
				opts: MakeOptions("./testing", "test"),
				src: newMockSource(
					func(ctx context.Context, prefix, filename string, r io.Reader) (string, error) {
						return filename, io.EOF
					},
					func(ctx context.Context, prefix, filename string, w io.Writer) error { return io.EOF },
					func(ctx context.Context, prefix, filename string, fn func(io.Reader) error) error {
						return fn(strings.NewReader("text.12345.snapshot.kir"))
					},
					func(ctx context.Context, prefix, lastFilename string) (filename string, err error) {
						return "text.12346.chunk.kir", nil
					},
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
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if err := os.Mkdir(tt.fields.opts.Dir, 0744); err != nil {
				t.Fatal(err)
			}
			defer os.RemoveAll(tt.fields.opts.Dir)

			c, err := newConsumer(context.Background(), tt.fields.opts, tt.fields.src, tt.fields.onUpdate)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = c.Close() }()

			if err = c.getLatestSnapshot(); (err != nil) != tt.wantErr {
				t.Errorf("Consumer.getLatestSnapshot() error = %v, wantErr %v", err, tt.wantErr)
				return
			}
		})
	}
}

func TestConsumer_shouldDownload(t *testing.T) {
	type args struct {
		latestSnapshot string
	}

	type fields struct {
		opts     Options
		src      Source
		onUpdate func(Type, *Reader) error

		closeEarly bool
	}

	type teststruct struct {
		name   string
		args   args
		fields fields

		wantAfter bool
		wantErr   bool
	}

	tests := []teststruct{
		{
			name: "basic",
			args: args{
				latestSnapshot: "test.12345.snapshot.kir",
			},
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
			wantAfter: true,
			wantErr:   false,
		},
		{
			name: "closed",
			args: args{
				latestSnapshot: "test.12345.snapshot.kir",
			},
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
			wantAfter: false,
			wantErr:   true,
		},
		{
			name: "empty latest",
			args: args{
				latestSnapshot: "",
			},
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
				closeEarly: false,
			},
			wantAfter: false,
			wantErr:   false,
		},
		{
			name: "invalid latest",
			args: args{
				latestSnapshot: "test.snapshot.kir",
			},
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
				closeEarly: false,
			},
			wantAfter: false,
			wantErr:   true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if err := os.Mkdir(tt.fields.opts.Dir, 0744); err != nil {
				t.Fatal(err)
			}
			defer os.RemoveAll(tt.fields.opts.Dir)

			c, err := newConsumer(context.Background(), tt.fields.opts, tt.fields.src, tt.fields.onUpdate)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = c.Close() }()

			if tt.fields.closeEarly {
				_ = c.Close()
			}

			gotAfter, err := c.shouldDownload(tt.args.latestSnapshot)
			if (err != nil) != tt.wantErr {
				t.Errorf("Consumer.Meta() error = %v, wantErr %v", err, tt.wantErr)
				return
			}

			if gotAfter != tt.wantAfter {
				t.Errorf("Consumer.shouldDownload() = %v, want %v", gotAfter, tt.wantAfter)
			}
		})
	}
}

func TestConsumer_onChunk(t *testing.T) {
	type args struct {
		filename Filename
	}

	type fields struct {
		opts     Options
		src      Source
		onUpdate func(Type, *Reader) error

		missingFile bool
	}

	type teststruct struct {
		name   string
		args   args
		fields fields

		wantErr bool
	}

	tests := []teststruct{
		{
			name: "basic",
			args: args{
				filename: makeFilename("test", time.Now().UnixNano(), TypeChunk),
			},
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
			wantErr: false,
		},
		{
			name: "file doesn't exist",
			args: args{
				filename: makeFilename("test", time.Now().UnixNano(), TypeChunk),
			},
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
				missingFile: true,
			},
			wantErr: true,
		},
		{
			name: "cannot rename",
			args: args{
				filename: makeFilename("test", time.Now().UnixNano(), TypeChunk),
			},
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
					f, ok := r.r.(*os.File)
					if !ok {
						err = fmt.Errorf("invalid type, expected <*os.File> and received <%T>", r.r)
						return
					}

					var stat os.FileInfo
					if stat, err = f.Stat(); err != nil {
						return
					}

					filepath := path.Join("./testing", stat.Name())
					newFilepath := path.Join("./testing", "hiding.txt")
					return renameFile(filepath, newFilepath)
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

			c, err := newConsumer(context.Background(), tt.fields.opts, tt.fields.src, tt.fields.onUpdate)
			if err != nil {
				t.Fatal(err)
			}

			if err = c.Close(); err != nil {
				t.Fatal(err)
			}

			if !tt.fields.missingFile {
				w, err := newWriter(tt.fields.opts.Dir, tt.args.filename)
				if err != nil {
					t.Errorf("Consumer.onChunk(): error initializing new writer: %v", err)
					return
				}

				if err = w.Write(Block("hello world!")); err != nil {
					t.Errorf("Consumer.onChunk(): error writing test file: %v", err)
					return
				}

				if err = w.Close(); err != nil {
					t.Errorf("Consumer.onChunk(): error closing writer for test file: %v", err)
					return
				}
			}

			if err = c.onChunk(tt.args.filename); (err != nil) != tt.wantErr {
				t.Errorf("Consumer.onChunk() error = %v, wantErr %v", err, tt.wantErr)
				return
			}
		})
	}
}

func TestConsumer_download(t *testing.T) {
	type args struct {
		filename string
	}

	type fields struct {
		opts     Options
		src      Source
		onUpdate func(Type, *Reader) error

		cannotCreate bool
		cannotRename bool
	}

	type teststruct struct {
		name   string
		args   args
		fields fields

		wantErr bool
	}

	tests := []teststruct{
		{
			name: "basic",
			args: args{
				filename: "test.12345.chunk.kir",
			},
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
				onUpdate: func(typ Type, r *Reader) (err error) { return },
			},
			wantErr: false,
		},
		{
			name: "import fail",
			args: args{
				filename: "test.12345.chunk.kir",
			},
			fields: fields{
				opts: MakeOptions("./testing", "test"),
				src: newMockSource(
					func(ctx context.Context, prefix, filename string, r io.Reader) (string, error) { return filename, nil },
					func(ctx context.Context, prefix, filename string, w io.Writer) error {
						return errors.Error("import fail")
					},
					func(ctx context.Context, prefix, filename string, fn func(io.Reader) error) error { return nil },
					func(ctx context.Context, prefix, lastFilename string) (filename string, err error) { return "", nil },
					func(ctx context.Context, prefix, lastFilename string, maxKeys int64) (filenames []string, err error) {
						return []string{}, nil
					},
					func(ctx context.Context, prefix, filename string) (Info, error) {
						return Info{}, io.EOF
					},
				),
				onUpdate: func(typ Type, r *Reader) (err error) { return },
			},
			wantErr: true,
		},
		{
			name: "cannot create",
			args: args{
				filename: "test.chunk.kir",
			},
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
				onUpdate:     func(typ Type, r *Reader) (err error) { return },
				cannotCreate: true,
			},
			wantErr: true,
		},
		{
			name: "cannot rename",
			args: args{
				filename: "test.chunk.kir",
			},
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
				onUpdate:     func(typ Type, r *Reader) (err error) { return },
				cannotRename: true,
			},
			wantErr: true,
		},
		{
			name: "invalid filename",
			args: args{
				filename: "test.chunk.kir",
			},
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
				onUpdate: func(typ Type, r *Reader) (err error) { return },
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

			if tt.fields.cannotCreate {
				ofc := createFile
				defer func() { createFile = ofc }()
				createFile = func(filename string) (f *os.File, err error) {
					err = errors.Error("no")
					return
				}
			}

			if tt.fields.cannotRename {
				ofr := renameFile
				defer func() { renameFile = ofr }()

				renameFile = func(oldFilename, newFilename string) (err error) {
					err = errors.Error("no")
					return
				}
			}

			c, err := newConsumer(context.Background(), tt.fields.opts, tt.fields.src, tt.fields.onUpdate)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = c.Close() }()

			if err = c.download(tt.args.filename); (err != nil) != tt.wantErr {
				t.Errorf("Consumer.onChunk() error = %v, wantErr %v", err, tt.wantErr)
				return
			}
		})
	}
}

func TestConsumer_getNext(t *testing.T) {
	type fields struct {
		opts     Options
		src      Source
		onUpdate func(Type, *Reader) error

		closeEarly bool
	}

	type teststruct struct {
		name   string
		fields fields

		wantErr bool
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
					func(ctx context.Context, prefix, lastFilename string) (filename string, err error) {
						return "test.12345.chunk.kir", nil
					},
					func(ctx context.Context, prefix, lastFilename string, maxKeys int64) (filenames []string, err error) {
						return []string{"test.12345.chunk.kir"}, nil
					},
					func(ctx context.Context, prefix, filename string) (Info, error) {
						return Info{}, io.EOF
					},
				),
				onUpdate: func(typ Type, r *Reader) (err error) { return },
			},
			wantErr: false,
		},
		{
			name: "close early",
			fields: fields{
				opts: MakeOptions("./testing", "test"),
				src: newMockSource(
					func(ctx context.Context, prefix, filename string, r io.Reader) (string, error) { return filename, nil },
					func(ctx context.Context, prefix, filename string, w io.Writer) error { return nil },
					func(ctx context.Context, prefix, filename string, fn func(io.Reader) error) error { return nil },
					func(ctx context.Context, prefix, lastFilename string) (filename string, err error) {
						return "test.12345.chunk.kir", nil
					},
					func(ctx context.Context, prefix, lastFilename string, maxKeys int64) (filenames []string, err error) {
						return []string{"test.12345.chunk.kir"}, nil
					},
					func(ctx context.Context, prefix, filename string) (Info, error) {
						return Info{}, io.EOF
					},
				),
				onUpdate:   func(typ Type, r *Reader) (err error) { return },
				closeEarly: true,
			},
			wantErr: true,
		},
		{
			name: "error getting next",
			fields: fields{
				opts: MakeOptions("./testing", "test"),
				src: newMockSource(
					func(ctx context.Context, prefix, filename string, r io.Reader) (string, error) { return filename, nil },
					func(ctx context.Context, prefix, filename string, w io.Writer) error { return nil },
					func(ctx context.Context, prefix, filename string, fn func(io.Reader) error) error { return nil },
					func(ctx context.Context, prefix, lastFilename string) (filename string, err error) {
						return "", errors.Error("nope")
					},
					func(ctx context.Context, prefix, lastFilename string, maxKeys int64) (filenames []string, err error) {
						return []string{}, errors.Error("nope")
					},
					func(ctx context.Context, prefix, filename string) (Info, error) {
						return Info{}, io.EOF
					},
				),
				onUpdate: func(typ Type, r *Reader) (err error) { return },
			},
			wantErr: true,
		},
		{
			name: "error downloading",
			fields: fields{
				opts: MakeOptions("./testing", "test"),
				src: newMockSource(
					func(ctx context.Context, prefix, filename string, r io.Reader) (string, error) {
						return filename, errors.Error("nope")
					},
					func(ctx context.Context, prefix, filename string, w io.Writer) error { return errors.Error("nope") },
					func(ctx context.Context, prefix, filename string, fn func(io.Reader) error) error { return nil },
					func(ctx context.Context, prefix, lastFilename string) (filename string, err error) {
						return "test.12345.chunk.kir", nil
					},
					func(ctx context.Context, prefix, lastFilename string, maxKeys int64) (filenames []string, err error) {
						return []string{"test.12345.chunk.kir"}, nil
					},
					func(ctx context.Context, prefix, filename string) (Info, error) {
						return Info{}, io.EOF
					},
				),
				onUpdate: func(typ Type, r *Reader) (err error) { return },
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

			c, err := newConsumer(context.Background(), tt.fields.opts, tt.fields.src, tt.fields.onUpdate)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = c.Close() }()

			if tt.fields.closeEarly {
				c.Close()
			}

			if err = c.getNext(); (err != nil) != tt.wantErr {
				t.Errorf("Consumer.onChunk() error = %v, wantErr %v", err, tt.wantErr)
				return
			}
		})
	}
}

func TestConsumer_scan(t *testing.T) {
	type fields struct {
		ctx      func() context.Context
		opts     Options
		src      Source
		onUpdate func(Type, *Reader) error

		closeEarly bool
	}

	type teststruct struct {
		name   string
		fields fields

		wantErr bool
	}

	tests := []teststruct{
		{
			name: "basic",
			fields: fields{
				opts: MakeOptions("./testing", "test"),
				ctx: func() context.Context {
					ctx, cancel := context.WithCancel(context.Background())
					go func() {
						time.Sleep(time.Millisecond * 10)
						cancel()
					}()
					return ctx
				},
				src: newMockSource(
					func(ctx context.Context, prefix, filename string, r io.Reader) (string, error) { return filename, nil },
					func(ctx context.Context, prefix, filename string, w io.Writer) error { return nil },
					func(ctx context.Context, prefix, filename string, fn func(io.Reader) error) error { return nil },
					func() getNextFn {
						var count int
						return func(ctx context.Context, prefix, lastFilename string) (filename string, err error) {
							count++
							if count < 2 {
								return "test.12345.chunk.kir", nil
							}

							return "", errors.ErrIsClosed
						}
					}(),
					func() getNextListFn {
						var count int
						return func(ctx context.Context, prefix, lastFilename string, maxKeys int64) (filenames []string, err error) {
							if count < 2 {
								filename := "test.12345.chunk.kir"
								return []string{filename}, nil
							}

							return nil, errors.ErrIsClosed
						}
					}(),
					func(ctx context.Context, prefix, filename string) (Info, error) {
						return Info{}, io.EOF
					},
				),
				onUpdate: func(typ Type, r *Reader) (err error) { return },
			},
			wantErr: false,
		},
		{
			name: "error downloading initial sync",
			fields: fields{
				opts: MakeOptions("./testing", "test"),
				ctx: func() context.Context {
					ctx, cancel := context.WithCancel(context.Background())
					go func() {
						time.Sleep(time.Millisecond * 10)
						cancel()
					}()
					return ctx
				},
				src: newMockSource(
					func(ctx context.Context, prefix, filename string, r io.Reader) (string, error) { return filename, nil },
					func(ctx context.Context, prefix, filename string, w io.Writer) error { return nil },
					func(ctx context.Context, prefix, filename string, fn func(io.Reader) error) error {
						return errors.ErrIsClosed
					},
					func() getNextFn {
						var count int
						return func(ctx context.Context, prefix, lastFilename string) (filename string, err error) {
							count++
							if count < 2 {
								return "test.12345.chunk.kir", nil
							}

							return "", errors.ErrIsClosed
						}
					}(),
					func() getNextListFn {
						var count int
						return func(ctx context.Context, prefix, lastFilename string, maxKeys int64) (filenames []string, err error) {
							if count < 2 {
								filename := "test.12345.chunk.kir"
								return []string{filename}, nil
							}

							return nil, errors.ErrIsClosed
						}
					}(),
					func(ctx context.Context, prefix, filename string) (Info, error) {
						return Info{}, io.EOF
					},
				),
				onUpdate: func(typ Type, r *Reader) (err error) { return },
			},
			wantErr: true,
		},
		{
			name: "EOF",
			fields: fields{
				opts: MakeOptions("./testing", "test"),
				ctx: func() context.Context {
					ctx, cancel := context.WithCancel(context.Background())
					go func() {
						time.Sleep(time.Millisecond * 10)
						cancel()
					}()
					return ctx
				},
				src: newMockSource(
					func(ctx context.Context, prefix, filename string, r io.Reader) (string, error) { return filename, nil },
					func(ctx context.Context, prefix, filename string, w io.Writer) error { return nil },
					func(ctx context.Context, prefix, filename string, fn func(io.Reader) error) error { return nil },
					func(ctx context.Context, prefix, lastFilename string) (filename string, err error) {
						return "", io.EOF
					},
					func(ctx context.Context, prefix, lastFilename string, maxKeys int64) (filenames []string, err error) {
						return []string{}, nil
					},
					func(ctx context.Context, prefix, filename string) (Info, error) {
						return Info{}, io.EOF
					},
				),
				onUpdate: func(typ Type, r *Reader) (err error) { return },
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

			c, err := newConsumer(tt.fields.ctx(), tt.fields.opts, tt.fields.src, tt.fields.onUpdate)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = c.Close() }()

			if tt.fields.closeEarly {
				c.Close()
			}

			// scan marks itself done on return, as NewConsumer and
			// NewOneShotConsumer count it before starting it
			c.swg.Add(1)
			c.scan(false)
		})
	}
}

func TestConsumer_isWithinCapcity(t *testing.T) {
	type fields struct {
		opts        Options
		queueLength int64
	}

	type testcase struct {
		name    string
		fields  fields
		prepare func(opts *Options, dir string) (err error)
		wantOk  bool
		wantErr bool
	}

	tests := []testcase{
		{
			name: "no capacity",
			fields: fields{
				opts: Options{
					Name: "foo",
				},
				queueLength: 0,
			},
			wantOk:  true,
			wantErr: false,
		},
		{
			name: "with capacity",
			fields: fields{
				opts: Options{
					Name:              "foo",
					ConsumerFileLimit: 3,
				},
				queueLength: 0,
			},
			prepare: func(opts *Options, dir string) (err error) {
				var c io.Closer
				if c, err = os.Create(path.Join(dir, "foo.12345.chunk.kir")); err != nil {
					return
				}
				_ = c.Close()
				return
			},
			wantOk:  true,
			wantErr: false,
		},
		{
			name: "at capacity",
			fields: fields{
				opts: Options{
					Name:              "foo",
					ConsumerFileLimit: 3,
				},
				queueLength: 0,
			},
			prepare: func(opts *Options, dir string) (err error) {
				var c io.Closer
				if c, err = os.Create(path.Join(dir, "foo.12345.chunk.kir")); err != nil {
					return
				}
				_ = c.Close()

				if c, err = os.Create(path.Join(dir, "foo.12346.chunk.kir")); err != nil {
					return
				}
				_ = c.Close()

				if c, err = os.Create(path.Join(dir, "foo.12347.chunk.kir")); err != nil {
					return
				}
				_ = c.Close()
				return
			},
			wantOk:  true,
			wantErr: false,
		},
		{
			name: "over capacity with unrelated file",
			fields: fields{
				opts: Options{
					Name:              "foo",
					ConsumerFileLimit: 3,
				},
				queueLength: 3,
			},
			prepare: func(opts *Options, dir string) (err error) {
				var c io.Closer
				if c, err = os.Create(path.Join(dir, "foo.12345.chunk.kir")); err != nil {
					return
				}
				_ = c.Close()

				if c, err = os.Create(path.Join(dir, "bar.12346.chunk.kir")); err != nil {
					return
				}
				_ = c.Close()

				if c, err = os.Create(path.Join(dir, "foo.12347.chunk.kir")); err != nil {
					return
				}
				_ = c.Close()
				return
			},
			wantOk:  true,
			wantErr: false,
		},
		{
			name: "over capacity",
			fields: fields{
				opts: Options{
					Name:              "foo",
					ConsumerFileLimit: 3,
				},
				queueLength: 0,
			},
			prepare: func(opts *Options, dir string) (err error) {
				var c io.Closer
				if c, err = os.Create(path.Join(dir, "foo.12345.chunk.kir")); err != nil {
					return
				}
				_ = c.Close()

				if c, err = os.Create(path.Join(dir, "foo.12346.chunk.kir")); err != nil {
					return
				}
				_ = c.Close()

				if c, err = os.Create(path.Join(dir, "foo.12347.chunk.kir")); err != nil {
					return
				}
				_ = c.Close()

				if c, err = os.Create(path.Join(dir, "foo.12348.chunk.kir")); err != nil {
					return
				}
				_ = c.Close()

				return
			},
			wantOk:  true,
			wantErr: false,
		},
		{
			name: "reset length",
			fields: fields{
				opts: Options{
					Name:              "foo",
					ConsumerFileLimit: 3,
				},
				queueLength: 3,
			},
			prepare: func(opts *Options, dir string) (err error) {
				var c io.Closer
				if c, err = os.Create(path.Join(dir, "foo.12345.chunk.kir")); err != nil {
					return
				}
				_ = c.Close()
				return
			},
			wantOk:  true,
			wantErr: false,
		},
		{
			name: "error walking",
			fields: fields{
				opts: Options{
					Name:              "foo",
					ConsumerFileLimit: 3,
				},
				queueLength: 10,
			},
			prepare: func(opts *Options, dir string) (err error) {
				opts.Dir = ""
				return
			},
			wantOk:  true,
			wantErr: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dirName := fmt.Sprintf("test_dir_%d", time.Now().UnixNano())
			if err := os.Mkdir(dirName, 0744); err != nil {
				t.Fatal(err)
			}
			defer os.RemoveAll(dirName)

			opts := tt.fields.opts
			opts.Dir = dirName
			if tt.prepare != nil {
				if err := tt.prepare(&opts, dirName); err != nil {
					t.Fatal(err)
				}
			}

			c := &Consumer{
				opts:        opts,
				queueLength: tt.fields.queueLength,
			}

			gotOk := c.isWithinCapcity()
			if gotOk != tt.wantOk {
				t.Errorf("Consumer.isWithinCapcity() = %v, want %v", gotOk, tt.wantOk)
			}
		})
	}
}

func TestConsumer_isWithinCapcity_concurrent(t *testing.T) {
	opts := MakeOptions(t.TempDir(), "test")
	opts.ConsumerFileLimit = 1 << 30
	c, err := newConsumer(context.Background(), opts, nil, func(Type, *Reader) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()

	// A consumer runs ConsumerConcurrencyCount scans at once, and each checks
	// its capacity before every download: every check must be counted
	const scans, checks = 8, 100_000
	var wg sync.WaitGroup
	for range scans {
		wg.Go(func() {
			for range checks {
				_ = c.isWithinCapcity()
			}
		})
	}
	wg.Wait()

	if c.queueLength != scans*checks {
		t.Fatalf("%d concurrent capacity checks counted <%d>", scans*checks, c.queueLength)
	}
}

func TestConsumer_isWithinCapcity_AtLimitAndDebugging(t *testing.T) {
	dir := t.TempDir()
	for _, name := range []string{"foo.1.chunk.kir", "foo.2.chunk.kir"} {
		if err := os.WriteFile(path.Join(dir, name), nil, 0644); err != nil {
			t.Fatal(err)
		}
	}

	opts := MakeOptions(dir, "foo")
	opts.ConsumerFileLimit = 2
	opts.Debugging = true

	c := &Consumer{
		opts:        opts,
		queueLength: 2,
	}

	if ok := c.isWithinCapcity(); ok {
		t.Fatalf("expected isWithinCapcity() = false when at file limit, got true")
	}
}

func TestNewConsumerWithContext_SnapshotError(t *testing.T) {
	dir := t.TempDir()
	var onErrCalled atomic.Bool
	opts := MakeOptions(dir, "test")
	opts.OnError = func(err error) {
		onErrCalled.Store(true)
	}

	src := newMockSource(
		func(ctx context.Context, prefix, filename string, r io.Reader) (string, error) { return filename, nil },
		func(ctx context.Context, prefix, filename string, w io.Writer) error { return nil },
		func(ctx context.Context, prefix, filename string, fn func(io.Reader) error) error {
			return errors.Error("snapshot fetch failed")
		},
		func(ctx context.Context, prefix, lastFilename string) (string, error) { return "", io.EOF },
		func(ctx context.Context, prefix, lastFilename string, maxKeys int64) ([]string, error) {
			return nil, io.EOF
		},
		func(ctx context.Context, prefix, filename string) (Info, error) { return Info{}, io.EOF },
	)

	c, err := NewConsumerWithContext(context.Background(), opts, src, func(Type, *Reader) error { return nil })
	if err == nil {
		_ = c.Close()
		t.Fatal("expected error from NewConsumerWithContext when snapshot fetch fails, got nil")
	}
	if c != nil {
		t.Fatalf("expected nil consumer on error, got %v", c)
	}
	if !onErrCalled.Load() {
		t.Fatal("expected OnError to be called on snapshot error")
	}
}

func TestNewConsumer_ResumeAndRangeStart(t *testing.T) {
	dir := t.TempDir()
	opts := MakeOptions(dir, "test")

	// Seed persisted mappedMeta with LastDownloadedTimestamp > 0
	mm, err := newMappedMeta(opts)
	if err != nil {
		t.Fatal(err)
	}
	mm.SetDownloaded(5000, TypeChunk)
	if err = mm.Close(); err != nil {
		t.Fatal(err)
	}

	// Opening consumer without RangeStart restores LastProcessed from LastDownloaded
	c1, err := newConsumer(context.Background(), opts, nil, func(Type, *Reader) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	meta1, err := c1.Meta()
	if err != nil {
		_ = c1.Close()
		t.Fatal(err)
	}
	if err = c1.Close(); err != nil {
		t.Fatal(err)
	}
	if meta1.LastProcessedTimestamp != 5000 || meta1.LastProcessedType != TypeChunk {
		t.Fatalf("expected restored (5000, chunk), got (%d, %v)", meta1.LastProcessedTimestamp, meta1.LastProcessedType)
	}

	// Opening consumer with RangeStart > LastProcessed advances LastProcessedTimestamp
	rangeStart := time.Unix(0, 10000)
	opts.RangeStart = rangeStart
	c2, err := newConsumer(context.Background(), opts, nil, func(Type, *Reader) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	meta2, err := c2.Meta()
	if err != nil {
		_ = c2.Close()
		t.Fatal(err)
	}
	if err = c2.Close(); err != nil {
		t.Fatal(err)
	}
	wantTS := rangeStart.UnixNano() - 1
	if meta2.LastProcessedTimestamp != wantTS {
		t.Fatalf("expected LastProcessedTimestamp = %d, got %d", wantTS, meta2.LastProcessedTimestamp)
	}
}

func TestConsumer_Close_ProcessErrorClosesMeta(t *testing.T) {
	dir := t.TempDir()
	opts := MakeOptions(dir, "test")
	processErr := errors.Error("processing failed")

	c, err := newConsumer(context.Background(), opts, nil, func(Type, *Reader) error {
		return processErr
	})
	if err != nil {
		t.Fatal(err)
	}

	// Write a chunk file so c.w.processAll() invokes onUpdate and fails
	fn := makeFilename("test", 12345, TypeChunk)
	w, err := newWriter(dir, fn)
	if err != nil {
		_ = c.Close()
		t.Fatal(err)
	}
	if err = w.Write(Block("payload")); err != nil {
		_ = w.Close()
		_ = c.Close()
		t.Fatal(err)
	}
	if err = w.Close(); err != nil {
		_ = c.Close()
		t.Fatal(err)
	}

	err = c.Close()
	if err == nil || !strings.Contains(err.Error(), processErr.Error()) {
		t.Fatalf("expected Close() to return process error containing %q, got %v", processErr, err)
	}

	// Verify mappedMeta was still closed despite processAll error
	if metaErr := c.m.Close(); metaErr != errors.ErrIsClosed {
		t.Fatalf("expected mappedMeta to already be closed (ErrIsClosed), got %v", metaErr)
	}
}

func TestConsumer_scan_Branches(t *testing.T) {
	dir := t.TempDir()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var (
		errCount    atomic.Int32
		resumeCount atomic.Int32
		listCalls   atomic.Int32
		resumedCh   = make(chan struct{}, 1)
	)

	opts := MakeOptions(dir, "test")
	opts.Debugging = true
	opts.ConsumerFileLimit = 1
	opts.EndOfResultsDelay = time.Millisecond
	opts.ErrorDelay = time.Millisecond
	opts.OnError = func(err error) {
		errCount.Add(1)
	}
	opts.OnResume = func() {
		resumeCount.Add(1)
		select {
		case resumedCh <- struct{}{}:
		default:
		}
	}

	// Create one existing file so queueLength >= ConsumerFileLimit triggers ErrQueueFull when set
	blockingFile := path.Join(dir, "test.99999.chunk.kir")

	var c *Consumer
	src := newMockSource(
		func(ctx context.Context, prefix, filename string, r io.Reader) (string, error) { return filename, nil },
		func(ctx context.Context, prefix, filename string, w io.Writer) error { return nil },
		func(ctx context.Context, prefix, filename string, fn func(io.Reader) error) error {
			return os.ErrNotExist
		},
		func(ctx context.Context, prefix, lastFilename string) (string, error) { return "", io.EOF },
		func(ctx context.Context, prefix, lastFilename string, maxKeys int64) ([]string, error) {
			call := listCalls.Add(1)
			switch call {
			case 1:
				// 1st call: transient error -> hits default:, sets hasError=true, sleeps ErrorDelay
				return nil, errors.Error("transient error")
			case 2:
				// 2nd call: empty slice -> ErrEmptyList -> hits case ErrEmptyList:, triggers OnResume, retries!
				return []string{}, nil
			case 3:
				// 3rd call: return EOF -> hits case io.EOF: (with endOnEOF=false), sleeps EndOfResultsDelay
				// Also seed queue full state for next iteration
				_ = os.WriteFile(blockingFile, nil, 0644)
				c.mux.Lock()
				c.queueLength = 1
				c.mux.Unlock()
				return nil, io.EOF
			default:
				cancel()
				return nil, io.EOF
			}
		},
		func(ctx context.Context, prefix, filename string) (Info, error) { return Info{}, io.EOF },
	)

	var err error
	c, err = newConsumer(ctx, opts, src, func(Type, *Reader) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	// Reset queueLength so calls 1-3 are within capacity; after call 3, ErrQueueFull fires once
	c.mux.Lock()
	c.queueLength = 0
	c.mux.Unlock()

	// Remove blockingFile shortly after so scan can proceed past ErrQueueFull to cancel
	go func() {
		time.Sleep(15 * time.Millisecond)
		_ = os.Remove(blockingFile)
	}()

	c.swg.Add(1)
	c.scan(false)
	_ = c.Close()

	// Wait briefly for async OnResume goroutine
	select {
	case <-resumedCh:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for OnResume callback")
	}

	if errCount.Load() < 1 {
		t.Fatalf("expected OnError to be called at least once, got %d", errCount.Load())
	}
	if resumeCount.Load() < 1 {
		t.Fatalf("expected OnResume to be called at least once, got %d", resumeCount.Load())
	}
	if listCalls.Load() < 4 {
		t.Fatalf("expected scan to retry after ErrEmptyList and reach >=4 list calls, got %d", listCalls.Load())
	}
}

func TestConsumer_getNext_EdgeCases(t *testing.T) {
	t.Run("queue full", func(t *testing.T) {
		dir := t.TempDir()
		if err := os.WriteFile(path.Join(dir, "test.1.chunk.kir"), nil, 0644); err != nil {
			t.Fatal(err)
		}
		opts := MakeOptions(dir, "test")
		opts.ConsumerFileLimit = 1
		c, err := newConsumer(context.Background(), opts, nil, func(Type, *Reader) error { return nil })
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = c.Close() }()

		if err = c.getNext(); err != ErrQueueFull {
			t.Fatalf("expected ErrQueueFull, got %v", err)
		}
	})

	t.Run("invalid filename from source", func(t *testing.T) {
		dir := t.TempDir()
		opts := MakeOptions(dir, "test")
		src := newMockSource(
			func(ctx context.Context, prefix, filename string, r io.Reader) (string, error) { return filename, nil },
			func(ctx context.Context, prefix, filename string, w io.Writer) error { return nil },
			func(ctx context.Context, prefix, filename string, fn func(io.Reader) error) error { return nil },
			func(ctx context.Context, prefix, lastFilename string) (string, error) { return "", io.EOF },
			func(ctx context.Context, prefix, lastFilename string, maxKeys int64) ([]string, error) {
				return []string{"not-a-valid-filename"}, nil
			},
			func(ctx context.Context, prefix, filename string) (Info, error) { return Info{}, io.EOF },
		)
		c, err := newConsumer(context.Background(), opts, src, func(Type, *Reader) error { return nil })
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = c.Close() }()

		if err = c.getNext(); err == nil {
			t.Fatal("expected error for invalid filename, got nil")
		}
	})

	t.Run("range end filtering", func(t *testing.T) {
		dir := t.TempDir()
		opts := MakeOptions(dir, "test")
		opts.RangeEnd = time.Unix(0, 2000)

		src := newMockSource(
			func(ctx context.Context, prefix, filename string, r io.Reader) (string, error) { return filename, nil },
			func(ctx context.Context, prefix, filename string, w io.Writer) error { return nil },
			func(ctx context.Context, prefix, filename string, fn func(io.Reader) error) error { return nil },
			func(ctx context.Context, prefix, lastFilename string) (string, error) { return "", io.EOF },
			func(ctx context.Context, prefix, lastFilename string, maxKeys int64) ([]string, error) {
				return []string{"test.1500.chunk.kir", "test.2500.chunk.kir"}, nil
			},
			func(ctx context.Context, prefix, filename string) (Info, error) { return Info{}, io.EOF },
		)
		c, err := newConsumer(context.Background(), opts, src, func(Type, *Reader) error { return nil })
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = c.Close() }()

		// First file (1500 <= 2000) is within range
		if err = c.getNext(); err != nil {
			t.Fatalf("expected first file within RangeEnd to succeed, got %v", err)
		}
		// Second file (2500 > 2000) exceeds RangeEnd and returns io.EOF
		if err = c.getNext(); err != io.EOF {
			t.Fatalf("expected io.EOF for file beyond RangeEnd, got %v", err)
		}
	})
}

func TestConsumer_shouldDownload_RangeEnd(t *testing.T) {
	dir := t.TempDir()
	opts := MakeOptions(dir, "test")
	opts.RangeEnd = time.Unix(0, 1000)

	c, err := newConsumer(context.Background(), opts, nil, func(Type, *Reader) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()

	should, err := c.shouldDownload("test.2000.snapshot.kir")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if should {
		t.Fatal("expected shouldDownload = false when snapshot CreatedAt > RangeEnd")
	}
}

func TestConsumer_getQueueLength_WalkError(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root bypasses directory permission errors")
	}

	dir := t.TempDir()
	if err := os.WriteFile(path.Join(dir, "test.1.chunk.kir"), nil, 0644); err != nil {
		t.Fatal(err)
	}
	unreadable := path.Join(dir, "unreadable")
	if err := os.Mkdir(unreadable, 0000); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = os.Chmod(unreadable, 0755) }()

	c := &Consumer{
		opts: MakeOptions(dir, "test"),
	}

	if got := c.getQueueLength(); got != 1 {
		t.Fatalf("expected getQueueLength() = 1 despite unreadable subdir, got %d", got)
	}
}

func TestConsumer_downloadTemp_CleansUpOnImportError(t *testing.T) {
	dir := t.TempDir()
	opts := MakeOptions(dir, "test")
	src := newMockSource(
		func(ctx context.Context, prefix, filename string, r io.Reader) (string, error) { return filename, nil },
		func(ctx context.Context, prefix, filename string, w io.Writer) error {
			return errors.Error("import failed")
		},
		func(ctx context.Context, prefix, filename string, fn func(io.Reader) error) error { return nil },
		func(ctx context.Context, prefix, lastFilename string) (string, error) { return "", io.EOF },
		func(ctx context.Context, prefix, lastFilename string, maxKeys int64) ([]string, error) {
			return nil, io.EOF
		},
		func(ctx context.Context, prefix, filename string) (Info, error) { return Info{}, io.EOF },
	)

	c, err := newConsumer(context.Background(), opts, src, func(Type, *Reader) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()

	const filename = "test.12345.chunk.kir"
	if err = c.download(filename); err == nil {
		t.Fatal("expected error from download when Import fails, got nil")
	}

	tmpPath := path.Join(dir, "_downloading."+filename)
	if _, statErr := os.Stat(tmpPath); !os.IsNotExist(statErr) {
		t.Fatalf("expected temp file %s to be removed on Import error, stat err = %v", tmpPath, statErr)
	}
}
