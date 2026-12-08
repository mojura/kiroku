package kiroku

import "github.com/mojura/enkodo"

// Block represents a block of data stored within history.
type Block []byte

// MarshalEnkodo encodes the block into the provided encoder.
func (b Block) MarshalEnkodo(enc *enkodo.Encoder) (err error) {
	return enc.Bytes(b)
}

// UnmarshalEnkodo decodes the block from the provided decoder.
func (b *Block) UnmarshalEnkodo(dec *enkodo.Decoder) (err error) {
	var bs []byte
	if err = dec.Bytes(&bs); err != nil {
		return err
	}

	*b = bs
	return nil
}
