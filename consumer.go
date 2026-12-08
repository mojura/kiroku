package kiroku

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"io/fs"
	"log"
	"os"
	"path"
	"path/filepath"
	"sync"

	"github.com/gdbu/errors"
)

const (
	// ErrConsumerNilSource is returned when a mirror is initialized with a nil source
	ErrConsumerNilSource = errors.Error("mirrors cannot have a nil source")
	// ErrConsumerTransaction is returned when a mirror attempts a transaction
	ErrConsumerTransaction = errors.Error("mirrors cannot perform transactions")
	// ErrConsumerSnapshot is returned when a mirror attempts to snapshot
	ErrConsumerSnapshot = errors.Error("mirrors cannot perform snapshots")
	// ErrQueueFull is returned when the queue is full
	ErrQueueFull = errors.Error("cannot download more, queue full")
	// ErrEmptyList is returned when a list is empty
	ErrEmptyList = errors.Error("list is empty, please retrieve a new list")
)

// NewConsumer will initialize a new Consumer instance
func NewConsumer(opts Options, src Source, onUpdate UpdateFunc) (mp *Consumer, err error) {
	// Call NewConsumerWithContext with a background context
	return NewConsumerWithContext(context.Background(), opts, src, onUpdate)
}

// NewConsumerWithContext initializes a new Consumer instance with the provided context.
func NewConsumerWithContext(ctx context.Context, opts Options, src Source, onUpdate UpdateFunc) (c *Consumer, err error) {
	if c, err = newConsumer(ctx, opts, src, onUpdate); err != nil {
		return nil, err
	}

	if err = c.getLatestSnapshot(); err != nil {
		err = fmt.Errorf("Consumer.NewConsumerWithContext(): error getting latest snapshot: %w", err)
		c.opts.OnError(err)
		_ = c.Close()
		return nil, err
	}

	c.swg.Add(c.opts.ConsumerConcurrencyCount)
	for i := 0; i < c.opts.ConsumerConcurrencyCount; i++ {
		go c.scan(false)
	}

	return c, nil
}

// NewOneShotConsumer runs a one-shot Consumer instance with a background context until EOF.
func NewOneShotConsumer(opts Options, src Source, onUpdate UpdateFunc) (err error) {
	ctx := context.Background()
	return NewOneShotConsumerWithContext(ctx, opts, src, onUpdate)
}

// NewOneShotConsumerWithContext runs a one-shot Consumer instance with the provided context until EOF.
func NewOneShotConsumerWithContext(ctx context.Context, opts Options, src Source, onUpdate UpdateFunc) (err error) {
	var c *Consumer
	if c, err = newConsumer(ctx, opts, src, onUpdate); err != nil {
		return err
	}

	if err = c.getLatestSnapshot(); err != nil {
		err = fmt.Errorf("Consumer.NewOneShotConsumerWithContext(): error getting latest snapshot: %w", err)
		c.opts.OnError(err)
		_ = c.Close()
		return err
	}

	c.swg.Add(c.opts.ConsumerConcurrencyCount)
	for i := 0; i < c.opts.ConsumerConcurrencyCount; i++ {
		go c.scan(true)
	}

	c.swg.Wait()
	return c.Close()
}

func newConsumer(ctx context.Context, opts Options, src Source, onUpdate UpdateFunc) (ref *Consumer, err error) {
	var c Consumer
	if err = opts.Validate(); err != nil {
		return nil, err
	}

	if c.m, err = newMappedMeta(opts); err != nil {
		return nil, err
	}

	_ = c.m.Update(func(meta Meta) (out Meta, err error) {
		// Set the last processed values as the last downloaded values if the values are set
		// This will ensure that any downloads that did not complete will be re-tried
		// when this scan process begins
		if meta.LastDownloadedTimestamp > 0 {
			meta.LastProcessedTimestamp = meta.LastDownloadedTimestamp
			meta.LastProcessedType = meta.LastDownloadedType
		}

		// Ensure the last processed timestamp is not less than the range start
		if !opts.RangeStart.IsZero() {
			rangeStart := opts.RangeStart.UnixNano() - 1
			if meta.LastProcessedTimestamp < rangeStart {
				meta.LastProcessedTimestamp = rangeStart
			}
		}

		return meta, nil
	})

	c.ctx, c.close = context.WithCancel(ctx)
	c.opts = opts
	c.src = src
	c.onUpdate = onUpdate
	c.queueLength = c.getQueueLength()

	c.w = newWatcher(c.ctx, c.opts, c.onChunk, TypeChunk, TypeSnapshot)
	return &c, nil
}

// Consumer represents a read-only instance of historical DB entries
// Note: The mirror is updated through it's Importer
type Consumer struct {
	// mux is currently only used for queueLength checks: every scan checks
	// capacity, so it guards queueLength.
	mux sync.Mutex

	ctx   context.Context
	close func()

	m *mappedMeta

	w *watcher

	// Queue length is only used when capacity is set
	queueLength int64

	// List of filenames to download from, when this is empty - more can be replenished
	// Note: This is only accessed during mappedMeta.Update, this func is what protects
	// thread safety for filenames
	f filenames

	opts     Options
	src      Source
	onUpdate UpdateFunc

	swg sync.WaitGroup
}

// Meta returns a copy of the current Meta.
func (c *Consumer) Meta() (meta Meta, err error) {
	if isClosed(c.ctx) {
		return meta, errors.ErrIsClosed
	}

	return c.m.Get(), nil
}

// Close will close the selected instance of Kiroku
func (c *Consumer) Close() (err error) {
	if isClosed(c.ctx) {
		c.swg.Wait()
		c.w.waitToComplete()
		_ = c.m.Close()
		return errors.ErrIsClosed
	}

	c.close()
	c.swg.Wait()
	c.w.waitToComplete()
	processErr := c.w.processAll()
	closeErr := c.m.Close()
	return handleTwoErrors(processErr, closeErr)
}

func (c *Consumer) scan(endOnEOF bool) {
	var err error
	defer c.swg.Done()

	var hasError bool
	resume := func() {}
	if c.opts.OnResume != nil {
		resume = func() {
			if !hasError {
				return
			}

			hasError = false
			go c.opts.OnResume()
		}
	}

	for err == nil && !isClosed(c.ctx) {
		err = c.sync()
		switch err {
		case nil:
			resume()
		case io.EOF:
			if endOnEOF {
				return
			}

			if c.opts.Debugging {
				fmt.Println("End of results found, sleeping")
			}

			resume()
			err = sleep(c.ctx, c.opts.EndOfResultsDelay)
		case ErrQueueFull:
			if c.opts.Debugging {
				fmt.Println("Queue full, sleeping")
			}

			resume()
			err = sleep(c.ctx, c.opts.EndOfResultsDelay)
		case ErrEmptyList:
			if c.opts.Debugging {
				fmt.Println("Empty list, retrying")
			}

			resume()
			err = nil

		default:
			err = fmt.Errorf("Consumer.scan(): error updating: %w", err)
			c.opts.OnError(err)
			hasError = true
			err = sleep(c.ctx, c.opts.ErrorDelay)
		}
	}
}

func (c *Consumer) sync() (err error) {
	for err == nil && !isClosed(c.ctx) {
		err = c.getNext()
	}

	return err
}

func (c *Consumer) isWithinCapcity() (ok bool) {
	if c.opts.ConsumerFileLimit <= 0 {
		return true
	}

	c.mux.Lock()
	defer c.mux.Unlock()
	if c.queueLength >= c.opts.ConsumerFileLimit {
		c.queueLength = c.getQueueLength()
	}

	ok = c.queueLength < c.opts.ConsumerFileLimit
	c.queueLength++

	if c.opts.Debugging {
		fmt.Printf("Consumer[%s].isWithinCapacity(): Length %d / Limit %d / Ok %v\n", c.opts.FullName(), c.queueLength, c.opts.ConsumerFileLimit, ok)
	}

	return ok
}

func (c *Consumer) getQueueLength() (n int64) {
	_ = filepath.Walk(c.opts.Dir, func(p string, info fs.FileInfo, ierr error) (err error) {
		switch {
		case ierr == nil:
		case os.IsNotExist(ierr):
			return nil
		default:
			log.Printf("error opening iterating file: %v\n", ierr)
			return nil
		}

		var fn Filename
		base := filepath.Base(p)
		if fn, err = ParseFilename(base); err != nil {
			return nil
		}

		if fn.Name != c.opts.FullName() {
			return nil
		}

		n++
		return nil
	})

	return n
}

func (c *Consumer) getNextFilename(meta Meta) (filename string, err error) {
	var ok bool
	if filename, ok = c.f.Shift(); ok {
		return filename, nil
	}

	// Our filelist is empty, so we need to repopulate it.
	// Determine the filename of our last processed file by using the last processed timestamp and type
	lastFile := makeFilename(c.opts.FullName(), meta.LastProcessedTimestamp, meta.LastProcessedType)

	var list []string
	// Get next batch of filenames starting from immediately after the last file we processed
	list, err = c.src.GetNextList(c.ctx, c.opts.FullName(), lastFile.String(), c.opts.ConsumerGetNextListSize)
	switch err {
	case nil:
		c.f.Append(list)
		if filename, ok = c.f.Shift(); !ok {
			return "", ErrEmptyList
		}

		return filename, nil
	case io.EOF:
		return "", err

	default:
		return "", fmt.Errorf("error getting next list: %w", err)
	}
}

func (c *Consumer) getNext() (err error) {
	if !c.isWithinCapcity() {
		return ErrQueueFull
	}

	var filename string
	if err = c.m.Update(func(meta Meta) (out Meta, err error) {
		if filename, err = c.getNextFilename(meta); err != nil {
			return out, err
		}

		var parsed Filename
		if parsed, err = ParseFilename(filename); err != nil {
			return out, err
		}

		if !c.isWithinRange(parsed) {
			return out, io.EOF
		}

		// Set last processed
		meta.LastProcessedTimestamp = parsed.CreatedAt
		meta.LastProcessedType = parsed.Filetype
		return meta, nil
	}); err != nil {
		return err
	}

	if err = c.download(filename); err != nil {
		return fmt.Errorf("error downloading <%s>: %w", filename, err)
	}

	return nil
}

func (c *Consumer) isWithinRange(filename Filename) (inRange bool) {
	if c.opts.RangeEnd.IsZero() {
		return true
	}

	rangeEnd := c.opts.RangeEnd.UnixNano()
	return rangeEnd >= filename.CreatedAt
}

func (c *Consumer) shouldDownload(latestSnapshot string) (should bool, err error) {
	if len(latestSnapshot) == 0 {
		return false, nil
	}

	var meta Meta
	if meta, err = c.Meta(); err != nil {
		return false, err
	}

	var parsed Filename
	if parsed, err = ParseFilename(latestSnapshot); err != nil {
		return false, fmt.Errorf("error determining if should download snapshot <%s>: %w", latestSnapshot, err)
	}

	if !c.opts.RangeEnd.IsZero() && c.opts.RangeEnd.UnixNano() < parsed.CreatedAt {
		return false, nil
	}

	// If the latest snapshot timestamp is after the last processed timestamp, we should download
	return meta.LastProcessedTimestamp < parsed.CreatedAt, nil
}

func (c *Consumer) getLatestSnapshot() (err error) {
	var latestSnapshot string
	latestSnapshot, err = c.getLatestSnapshotFilename()
	switch err {
	case nil:
	case os.ErrNotExist:
		return nil

	default:
		return err
	}

	var should bool
	if should, err = c.shouldDownload(latestSnapshot); err != nil || !should {
		return err
	}

	filename, _ := ParseFilename(latestSnapshot)

	_ = c.m.Update(func(m Meta) (out Meta, err error) {
		m.LastProcessedTimestamp = filename.CreatedAt
		m.LastProcessedType = filename.Filetype
		return m, nil
	})

	if err = c.download(latestSnapshot); err != nil {
		return fmt.Errorf("error downloading initial snapshot <%s>: %w", latestSnapshot, err)
	}

	return nil
}

func (c *Consumer) getLatestSnapshotFilename() (filename string, err error) {
	snapshotFilename := getSnapshotName(c.opts.FullName())
	err = c.src.Get(c.ctx, "_latestSnapshots", snapshotFilename, func(r io.Reader) (err error) {
		buf := bytes.NewBuffer(nil)
		_, err = io.Copy(buf, r)
		switch err {
		case nil, io.EOF:
			filename = buf.String()
			return nil

		default:
			return err
		}
	})

	return filename, err
}

func (c *Consumer) download(filename string) (err error) {
	var tmpFilepath string
	c.opts.OnLog(fmt.Sprintf("downloading <%s>", filename))
	defer c.opts.OnLog(fmt.Sprintf("downloaded <%s>", filename))
	if tmpFilepath, err = c.downloadTemp(filename); err != nil {
		return err
	}
	// Always ensure temporary file is deleted after this function is over
	// Note: If there are no errors through this func, this will technically fail
	// due to the tmp filepath being renamed
	defer os.Remove(tmpFilepath)

	fp := path.Join(c.opts.Dir, filename)
	if err = renameFile(tmpFilepath, fp); err != nil {
		return fmt.Errorf("error renaming temporary file: %w", err)
	}

	var fnm Filename
	if fnm, err = ParseFilename(filename); err != nil {
		return fmt.Errorf("error parsing filename <%s>: %w", filename, err)
	}

	c.m.SetDownloaded(fnm.CreatedAt, fnm.Filetype)
	c.w.trigger()
	return nil
}

func (c *Consumer) downloadTemp(filename string) (tmpFilepath string, err error) {
	var tmp *os.File
	tmpFilepath = path.Join(c.opts.Dir, "_downloading."+filename)
	if tmp, err = createFile(tmpFilepath); err != nil {
		return tmpFilepath, fmt.Errorf("error creating chunk: %w", err)
	}
	defer tmp.Close()

	if err = c.src.Import(c.ctx, c.opts.FullName(), filename, tmp); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpFilepath)
		return tmpFilepath, fmt.Errorf("error downloading from source: %w", err)
	}

	return tmpFilepath, nil
}

func (c *Consumer) onChunk(filename Filename) (err error) {
	// Process chunk
	fp := path.Join(c.opts.Dir, filename.String())
	if err = Read(fp, func(r *Reader) (err error) {
		return c.onUpdate(filename.Filetype, r)
	}); err != nil {
		return fmt.Errorf("error encountered while processing: %w", err)
	}

	if err = os.Remove(fp); err != nil {
		return fmt.Errorf("error encountered while removing processed file <%s>: %w", filename, err)
	}

	return nil
}
