package kiroku

import (
	stderrors "errors"
	"fmt"
	"os"
	"path"
	"sync"

	"github.com/gdbu/errors"
)

func newMappedMeta(opts Options) (mm *mappedMeta, err error) {
	var m mappedMeta
	filename := opts.FullName() + ".kir"
	filepath := path.Join(opts.Dir, filename)
	if m.f, err = os.OpenFile(filepath, os.O_CREATE|os.O_RDWR, 0744); err != nil {
		return nil, fmt.Errorf("open meta file %q: %w", filepath, err)
	}

	if err = m.mapMeta(); err != nil {
		return nil, stderrors.Join(err, m.f.Close())
	}

	return &m, nil
}

type mappedMeta struct {
	mux sync.RWMutex

	m  *Meta
	f  *os.File
	mm []byte

	closed bool
}

func (m *mappedMeta) Get() (meta Meta) {
	m.mux.RLock()
	defer m.mux.RUnlock()
	if m.closed {
		return meta
	}

	return *m.m
}

func (m *mappedMeta) Set(meta Meta) {
	m.mux.Lock()
	defer m.mux.Unlock()
	if m.closed {
		return
	}

	*m.m = meta
}

func (m *mappedMeta) Update(fn func(Meta) (Meta, error)) (err error) {
	m.mux.Lock()
	defer m.mux.Unlock()
	if m.closed {
		return nil
	}

	var meta Meta
	if meta, err = fn(*m.m); err != nil {
		return err
	}

	*m.m = meta
	return nil
}

func (m *mappedMeta) SetDownloaded(createdAt int64, t Type) {
	m.mux.Lock()
	defer m.mux.Unlock()
	if m.closed {
		return
	}

	m.m.LastDownloadedTimestamp = createdAt
	m.m.LastDownloadedType = t
}

func (m *mappedMeta) Close() (err error) {
	m.mux.Lock()
	defer m.mux.Unlock()
	if m.closed {
		return errors.ErrIsClosed
	}

	m.closed = true

	unmapErr := m.unmapMeta()
	closeErr := m.f.Close()
	return handleTwoErrors(unmapErr, closeErr)
}

func (m *mappedMeta) mapMeta() (err error) {
	if err = m.setSize(); err != nil {
		return fmt.Errorf("error setting file size: %w", err)
	}

	if m.mm, err = mapRegion(m.f, int(metaSize)); err != nil {
		return fmt.Errorf("error initializing MMAP: %w", err)
	}

	m.m = newMetaFromBytes(m.mm)
	return nil
}

func (m *mappedMeta) unmapMeta() (err error) {
	if m.mm == nil {
		return nil
	}

	err = unmapRegion(m.mm)
	m.mm = nil
	m.m = nil
	return err
}

func (m *mappedMeta) setSize() (err error) {
	var fi os.FileInfo
	if fi, err = m.f.Stat(); err != nil {
		return fmt.Errorf("error getting file information: %w", err)
	}

	if fi.Size() == metaSize {
		return nil
	}

	if err = m.f.Truncate(metaSize); err != nil {
		return fmt.Errorf("error setting file size to %d: %w", metaSize, err)
	}

	return nil
}
