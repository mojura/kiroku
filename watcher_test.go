package kiroku

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func Test_watcher_getNext(t *testing.T) {
	type fields struct {
		opts       Options
		targetType Type

		prep func() error
	}

	type args struct {
		filename string
		info     os.FileInfo
	}

	type testcase struct {
		name   string
		fields fields
		args   args

		wantFilename Filename
		wantOk       bool
		wantErr      bool
	}

	tests := []testcase{
		{
			name: "basic",
			fields: fields{
				opts:       MakeOptions("./testing", "testing"),
				targetType: TypeChunk,
				prep: func() (err error) {
					var f *os.File
					if f, err = os.Create("./testing/testing.12346.chunk.kir"); err != nil {
						return
					}
					_ = f.Close()
					return
				},
			},
			args: args{
				filename: "testing.12345.chunk.kir",
				info:     &mockFileInfo{},
			},
			wantFilename: Filename{
				Name:      "testing",
				CreatedAt: 12346,
				Filetype:  TypeChunk,
			},
			wantOk:  true,
			wantErr: false,
		},
		{
			name: "contains unrelated file",
			fields: fields{
				opts:       MakeOptions("./testing", "testing"),
				targetType: TypeChunk,
				prep: func() (err error) {
					var f *os.File
					if f, err = os.Create("./testing/foobar.12346.chunk.kir"); err != nil {
						return
					}
					_ = f.Close()

					if f, err = os.Create("./testing/testing.12346.chunk.kir"); err != nil {
						return
					}
					_ = f.Close()
					return
				},
			},
			args: args{
				filename: "testing.12345.chunk.kir",
				info:     &mockFileInfo{},
			},
			wantFilename: Filename{
				Name:      "testing",
				CreatedAt: 12346,
				Filetype:  TypeChunk,
			},
			wantOk:  true,
			wantErr: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if err := os.Mkdir(tt.fields.opts.Dir, 0744); err != nil {
				t.Fatal(err)
			}
			defer os.RemoveAll(tt.fields.opts.Dir)

			if err := tt.fields.prep(); err != nil {
				t.Fatal(err)
			}

			ctx, cancel := context.WithCancel(context.Background())
			tt.fields.opts.fill()
			w := newWatcher(ctx, tt.fields.opts, func(f Filename) error { return nil }, tt.fields.targetType)
			defer w.waitToComplete()
			defer cancel()

			gotFilename, gotOk, gotErr := w.getNext()
			if gotFilename != tt.wantFilename {
				t.Errorf("watcher.getNext() = %v, want %v", gotFilename, tt.wantFilename)
			}

			if gotOk != tt.wantOk {
				t.Errorf("watcher.getNext() = %v, want %v", gotOk, tt.wantOk)
			}

			if (gotErr != nil) != tt.wantErr {
				t.Errorf("NewConsumer() error = %v, wantErr %v", gotErr, tt.wantErr)
				return
			}
		})
	}
}

func Test_watcher_process(t *testing.T) {
	type fields struct {
		opts                 Options
		targetType           Type
		avoidDirectoryCreate bool

		prep func() error
	}

	type args struct {
		filename string
		info     os.FileInfo
	}

	type testcase struct {
		name   string
		fields fields
		args   args

		wantOk  bool
		wantErr bool
	}

	tests := []testcase{
		{
			name: "basic",
			fields: fields{
				opts:       MakeOptions("./testing", "testing"),
				targetType: TypeChunk,
				prep: func() (err error) {
					var f *os.File
					if f, err = os.Create("./testing/testing.12346.chunk.kir"); err != nil {
						return
					}
					_ = f.Close()
					return
				},
			},
			args: args{
				filename: "testing.12345.chunk.kir",
				info:     &mockFileInfo{},
			},
			wantOk:  true,
			wantErr: false,
		},
		{
			name: "avoid directory",
			fields: fields{
				opts:       MakeOptions("./testing", "testing"),
				targetType: TypeChunk,
				prep: func() (err error) {
					return
				},
				avoidDirectoryCreate: true,
			},
			args: args{
				filename: "testing.12345.chunk.kir",
				info:     &mockFileInfo{},
			},
			wantOk:  false,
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

			if err := tt.fields.prep(); err != nil {
				t.Fatal(err)
			}

			ctx, cancel := context.WithCancel(context.Background())
			tt.fields.opts.fill()
			w := newWatcher(ctx, tt.fields.opts, func(f Filename) error { return nil }, tt.fields.targetType)
			defer w.waitToComplete()
			defer cancel()

			gotOk, gotErr := w.process()
			if gotOk != tt.wantOk {
				t.Errorf("watcher.getNext() = %v, want %v", gotOk, tt.wantOk)
			}

			if (gotErr != nil) != tt.wantErr {
				t.Errorf("NewConsumer() error = %v, wantErr %v", gotErr, tt.wantErr)
				return
			}
		})
	}
}

func Test_watcher_getNext_edgeCases(t *testing.T) {
	t.Run("skips files in subdirectories", func(t *testing.T) {
		dir := t.TempDir()
		subDir := filepath.Join(dir, "nested")
		if err := os.Mkdir(subDir, 0o744); err != nil {
			t.Fatal(err)
		}

		nestedFile := filepath.Join(subDir, "testing.12346.chunk.kir")
		if err := os.WriteFile(nestedFile, nil, 0o644); err != nil {
			t.Fatal(err)
		}

		opts := MakeOptions(dir, "testing")
		opts.fill()
		w := &watcher{
			ctx:  context.Background(),
			opts: opts,
			ts:   []Type{TypeChunk},
		}

		gotFilename, gotOk, gotErr := w.getNext()
		if gotErr != nil {
			t.Fatalf("unexpected error: %v", gotErr)
		}
		if gotOk {
			t.Fatalf("expected ok=false, got true with filename %v", gotFilename)
		}
		if gotFilename != (Filename{}) {
			t.Fatalf("expected zero Filename when ok=false, got %v", gotFilename)
		}
	})

	t.Run("does not leak non-matching filename when ok is false", func(t *testing.T) {
		dir := t.TempDir()
		for _, name := range []string{
			"other.12346.chunk.kir",
			"testing.12346.temp.kir",
			"not-a-valid-filename.txt",
		} {
			if err := os.WriteFile(filepath.Join(dir, name), nil, 0o644); err != nil {
				t.Fatal(err)
			}
		}

		opts := MakeOptions(dir, "testing")
		opts.fill()
		w := &watcher{
			ctx:  context.Background(),
			opts: opts,
			ts:   []Type{TypeChunk},
		}

		gotFilename, gotOk, gotErr := w.getNext()
		if gotErr != nil {
			t.Fatalf("unexpected error: %v", gotErr)
		}
		if gotOk {
			t.Fatalf("expected ok=false, got true with filename %v", gotFilename)
		}
		if gotFilename != (Filename{}) {
			t.Fatalf("expected zero Filename when ok=false, got %v", gotFilename)
		}
	})
}

func Test_watcher_process_onTriggerError(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "testing.12346.chunk.kir"), nil, 0o644); err != nil {
		t.Fatal(err)
	}

	opts := MakeOptions(dir, "testing")
	opts.fill()
	triggerErr := errors.New("export failed")
	w := &watcher{
		ctx:  context.Background(),
		opts: opts,
		ts:   []Type{TypeChunk},
		onTrigger: func(f Filename) error {
			return triggerErr
		},
	}

	gotOk, gotErr := w.process()
	if !gotOk {
		t.Fatalf("expected ok=true when matching file was found")
	}
	if gotErr == nil {
		t.Fatalf("expected error from onTrigger, got nil")
	}
}

func Test_watcher_sleep_cancelledContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	w := &watcher{ctx: ctx}
	start := time.Now()
	w.sleep(time.Hour)
	if time.Since(start) > time.Second {
		t.Fatalf("expected watcher.sleep to return promptly on cancelled context")
	}
}
