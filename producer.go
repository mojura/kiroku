package kiroku

import (
	"context"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/gdbu/errors"
)

const errBreak = errors.Error("break")

// NewProducer initializes a new Producer instance with a background context.
func NewProducer(o Options, src Source) (kp *Producer, err error) {
	return NewProducerWithContext(context.Background(), o, src)
}

// NewProducerWithContext initializes a new Producer instance with the provided context.
func NewProducerWithContext(ctx context.Context, o Options, src Source) (kp *Producer, err error) {
	if err = o.Validate(); err != nil {
		return nil, err
	}

	var p Producer
	// Set options
	p.opts = o
	// Set directory as a cleaned version of the provided directory
	p.opts.Dir = filepath.Clean(p.opts.Dir)
	if p.m, err = newMappedMeta(p.opts); err != nil {
		return nil, err
	}

	// Initialize cancel context with the provided context as the parent
	p.ctx, p.cancelFn = context.WithCancel(ctx)
	// Set exporter
	// Note: This field is optional and might be nil
	p.src = src
	// Set source state
	p.hasSource = !isNilSource(src)

	p.w = newWatcher(p.ctx, p.opts, p.exportAndRemove, TypeChunk, TypeSnapshot)
	p.b = newBatcher(p.opts.BatchDuration, p.Transaction)
	return &p, nil
}

// Producer represents historical DB entries
type Producer struct {
	mux sync.RWMutex

	// Context of history
	ctx context.Context
	// Context cancel func
	cancelFn func()

	// Producer options
	opts Options

	src       Source
	hasSource bool

	m *mappedMeta
	w *watcher
	b *batcher
}

// Transaction will engage a new history transaction
func (p *Producer) Transaction(fn TransactionFn) (err error) {
	p.mux.Lock()
	defer p.mux.Unlock()
	// Check to see if Producer is closed
	if isClosed(p.ctx) {
		return errors.ErrIsClosed
	}

	txnFn := func(w *Writer) (err error) {
		txn := newTransaction(w)

		// Call provided function
		return fn(txn)
	}

	return p.transaction(TypeChunk, txnFn)
}

// Snapshot will engage a new history snapshot
func (p *Producer) Snapshot(fn func(*Snapshot) error) (err error) {
	p.mux.Lock()
	defer p.mux.Unlock()

	// Check to see if Producer is closed
	if isClosed(p.ctx) {
		return errors.ErrIsClosed
	}

	txnFn := func(w *Writer) (err error) {
		// Initialize snapshot
		ss := newSnapshot(w)
		// Call provided function
		return fn(ss)
	}

	return p.transaction(TypeSnapshot, txnFn)
}

// Batch will engage a new history batch transaction
func (p *Producer) Batch(fn BatchFn) (err error) {
	return p.b.Batch(fn)
}

// BatchBlock writes a single block value within a batched history transaction.
func (p *Producer) BatchBlock(value []byte) (err error) {
	berr := p.Batch(func(txn *Transaction) {
		err = txn.Write(value)
	})
	return handleTwoErrors(berr, err)
}

// Meta returns a copy of the current Meta.
func (p *Producer) Meta() (meta Meta, err error) {
	if isClosed(p.ctx) {
		return meta, errors.ErrIsClosed
	}

	return p.m.Get(), nil
}

// Close will close the selected instance of Producer
func (p *Producer) Close() (err error) {
	p.mux.Lock()
	defer p.mux.Unlock()

	// Check to see if Producer is closed
	if isClosed(p.ctx) {
		// Wait for jobs to finish
		p.w.waitToComplete()
		_ = p.m.Close()
		return errors.ErrIsClosed
	}

	// Cancel the context
	p.cancelFn()

	// Wait for jobs to finish
	p.w.waitToComplete()

	var errs errors.ErrorList
	if !p.opts.AvoidExportOnClose {
		// Options do not request avoiding merge on close, process remaining merged chunks
		errs.Push(p.w.processAll())
	}

	errs.Push(p.m.Close())
	return errs.Err()
}

func (p *Producer) rename(f Filename, t Type) (err error) {
	newName := f
	newName.Filetype = t

	oldFilename := path.Join(p.opts.Dir, f.String())
	// Set filename as directory and name joined
	newFilename := path.Join(p.opts.Dir, newName.String())

	// Rename original filename as new filename
	return renameFile(oldFilename, newFilename)
}

func (p *Producer) export(filename Filename) (err error) {
	if !p.hasSource {
		// Exporter not set, return
		return nil
	}

	var f *os.File
	fp := path.Join(p.opts.Dir, filename.String())
	if f, err = os.Open(fp); err != nil {
		return fmt.Errorf("error opening <%s>: %w", filename, err)
	}
	defer f.Close()

	var newFilename string
	if newFilename, err = p.src.Export(context.Background(), p.opts.FullName(), filename.String(), f); err != nil {
		return fmt.Errorf("error exporting <%s>: %w", filename.String(), err)
	}

	var m Meta
	if m, err = makeMetaFromFilename(newFilename); err != nil {
		return fmt.Errorf("error getting meta from new filename <%s>: %w", newFilename, err)
	}

	p.m.Set(m)

	if filename.Filetype != TypeSnapshot {
		return nil
	}

	rdr := strings.NewReader(filename.String())
	snapshotName := getSnapshotName(p.opts.FullName())
	if _, err = p.src.Export(context.Background(), "_latestSnapshots", snapshotName, rdr); err != nil {
		return fmt.Errorf("error setting latest snapshot: %w", err)
	}

	return nil
}

func (p *Producer) exportAndRemove(f Filename) (err error) {
	// Export file
	if err = p.export(f); err != nil {
		return err
	}

	fp := path.Join(p.opts.Dir, f.String())
	return os.Remove(fp)
}

func (p *Producer) transaction(t Type, fn func(*Writer) error) (err error) {
	if !p.hasSource {
		// Without a Source there is nothing to export a chunk to, so the
		// blocks are discarded rather than written to a file that the watcher
		// would only remove
		return fn(newDiscardWriter())
	}

	// Get current timestamp
	now := time.Now()
	// Get Unix nano value from timestamp
	unix := now.UnixNano()
	// Set name of chunk with temporary prefix
	name := makeFilename(p.opts.FullName(), unix, TypeTemporary)

	var w *Writer
	// Initialize a new chunk Writer
	if w, err = newWriter(p.opts.Dir, name); err != nil {
		return err
	}

	// Call provided function
	err = fn(w)
	err = handleTwoErrors(err, w.Close())
	if err != nil || w.blockCount == 0 {
		_ = os.Remove(w.filepath)
		return err
	}

	// Rename to chunk with target type
	if err = p.rename(w.filename, t); err != nil {
		_ = os.Remove(w.filepath)
		return err
	}

	// Send signal to chunk watcher
	p.w.trigger()
	return nil
}
