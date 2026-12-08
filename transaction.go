package kiroku

func newTransaction(w *Writer) (out *Transaction) {
	var t Transaction
	t.w = w
	return &t
}

// Transaction manages writing blocks to a Kiroku transaction.
type Transaction struct {
	w *Writer
}

// Write appends a block of data to the transaction.
func (t *Transaction) Write(value []byte) (err error) {
	return t.w.Write(value)
}

// TransactionFn defines a callback executed within a Transaction.
type TransactionFn func(*Transaction) error
