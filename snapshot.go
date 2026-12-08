package kiroku

func newSnapshot(w *Writer) (out *Snapshot) {
	var s Snapshot
	s.w = w
	return &s
}

// Snapshot manages writing blocks to a Kiroku snapshot.
type Snapshot struct {
	w *Writer
}

// Write appends a block of data to the snapshot.
func (s *Snapshot) Write(value []byte) (err error) {
	return s.w.Write(value)
}
