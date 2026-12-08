package kiroku

// Processor handles reading chunks from a Reader.
type Processor func(*Reader) error
