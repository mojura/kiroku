package kiroku

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"
)

func newWatcher(ctx context.Context, opts Options, onTrigger func(Filename) error, ts ...Type) (wp *watcher) {
	var w watcher
	w.ctx = ctx
	w.opts = opts
	w.onTrigger = onTrigger

	// Initialize semaphores
	w.s = make(semaphore, 1)
	// Set types
	w.ts = ts
	// Increment jobs waiter
	w.jobs.Add(1)

	// Initialize watch job
	go w.watch()
	return &w
}

type watcher struct {
	ctx context.Context

	onTrigger func(Filename) error

	// Merging semaphore
	s semaphore
	// Types
	ts []Type

	opts Options

	// Goroutine job waiter
	jobs sync.WaitGroup
}

func (w *watcher) watch() {
	var (
		ok  bool
		err error
	)

	// Decrement jobs waitgroup when func is done
	defer w.jobs.Done()
	// Iterate until Producer is closed
	for !isClosed(w.ctx) {
		if ok, err = w.process(); err != nil {
			err = fmt.Errorf("error processing: %w", err)
			w.opts.OnError(err)
			w.sleep(w.opts.ErrorDelay)
		}

		if !ok {
			w.waitForNext()
		}
	}
}

func (w *watcher) processAll() (err error) {
	var ok bool
	for {
		if ok, err = w.process(); !ok || err != nil {
			return err
		}
	}
}

// process will process matches until:
//   - No more matches are found
//   - Watcher has been closed
func (w *watcher) process() (ok bool, err error) {
	var filename Filename
	if filename, ok, err = w.getNext(); err != nil {
		return ok, fmt.Errorf("error getting next %+v filename: <%w>, sleeping for %v and trying again", w.ts, err, w.opts.EndOfResultsDelay)
	}

	if !ok {
		return false, nil
	}

	if err = w.onTrigger(filename); err != nil {
		return ok, fmt.Errorf("error encountered during action for <%s>: <%w>, sleeping for %v and trying again", filename, err, w.opts.ErrorDelay)
	}

	return ok, nil
}

func (w *watcher) getNext() (filename Filename, ok bool, err error) {
	cleanDir := filepath.Clean(w.opts.Dir)
	fn := func(iteratingName string, info os.FileInfo) (err error) {
		if info.IsDir() {
			return nil
		}

		if filepath.Dir(iteratingName) != cleanDir {
			return nil
		}

		truncated := filepath.Base(iteratingName)
		parsed, parseErr := ParseFilename(truncated)
		if parseErr != nil {
			return nil
		}

		if parsed.Name != w.opts.FullName() {
			return nil
		}

		for _, t := range w.ts {
			if parsed.Filetype == t {
				filename = parsed
				ok = true
				return errBreak
			}
		}

		return nil
	}

	err = walk(w.opts.Dir, fn)
	return filename, ok, err
}

func (w *watcher) waitForNext() {
	select {
	// Wait for semaphore signal
	case <-w.s:
	// Wait for context to be finished
	case <-w.ctx.Done():
	}
}

func (w *watcher) sleep(d time.Duration) {
	_ = sleep(w.ctx, d)
}

func (w *watcher) waitToComplete() {
	w.jobs.Wait()
}

func (w *watcher) trigger() {
	w.s.send()
}
