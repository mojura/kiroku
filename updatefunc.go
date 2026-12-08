package kiroku

// UpdateFunc handles reading a file of the given Type during processing.
type UpdateFunc func(Type, *Reader) error
