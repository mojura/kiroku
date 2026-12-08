package kiroku

import (
	"bytes"
	"testing"

	"github.com/mojura/enkodo"
)

func FuzzParseFilename(f *testing.F) {
	seeds := []string{
		"test.12345.chunk.kir",
		"test.12345.snapshot.kir",
		"test.12345.tmp.kir",
		"db.0.chunk.kir",
		"db.-1.snapshot.kir",
		"db.9223372036854775807.tmp.kir",
		"meta.json",
		"test.12345.meta.kir",
		"",
		".kir",
		"...",
		"test.12345.kir",
		"test.foo.snapshot.kir",
		"test.12345.INVALID.kir",
		"test.12345.snapshot.txt",
		"test.extra.12345.snapshot.kir",
		"a.9999999999999999999999999.chunk.kir",
	}
	for _, s := range seeds {
		f.Add(s)
	}

	f.Fuzz(func(t *testing.T, input string) {
		parsed, err := ParseFilename(input)
		if err != nil {
			return
		}

		roundTripped, err := ParseFilename(parsed.String())
		if err != nil {
			t.Fatalf("ParseFilename(%q) succeeded with %+v, but ParseFilename(%q) failed: %v", input, parsed, parsed.String(), err)
		}

		if roundTripped != parsed {
			t.Fatalf("round-trip mismatch for %q: got %+v, want %+v", input, roundTripped, parsed)
		}
	})
}

func encodeTestBlocks(blocks ...Block) []byte {
	var buf bytes.Buffer
	w := enkodo.NewWriter(&buf)
	for _, b := range blocks {
		if err := w.Encode(b); err != nil {
			panic(err)
		}
	}
	return buf.Bytes()
}

func FuzzReaderForEach(f *testing.F) {
	single := encodeTestBlocks(Block("hello world"))
	multi := encodeTestBlocks(
		Block("alpha"),
		Block{},
		Block{0x00, 0xff, 0x01, 0x02},
		Block("omega"),
	)

	seeds := [][]byte{
		{},
		single,
		multi,
		single[:1],
		single[:len(single)/2],
		multi[:len(multi)-1],
		{0x00},
		{0xff},
		{0x01, 0x02, 0x03, 0x04},
		{0x7f, 0xff, 0xff, 0xff},
		{0xff, 0xff, 0xff, 0xff, 0xff},
	}
	for _, s := range seeds {
		f.Add(s)
	}

	f.Fuzz(func(t *testing.T, data []byte) {
		r := NewReader(bytes.NewReader(data))
		_ = r.ForEach(0, func(b Block) error {
			return nil
		})
	})
}

func FuzzBlockRoundTrip(f *testing.F) {
	seeds := [][]byte{
		{},
		[]byte("a"),
		[]byte("hello world"),
		{0x00, 0x01, 0x02, 0x7f, 0x80, 0xfe, 0xff},
		bytes.Repeat([]byte("kiroku"), 64),
	}
	for _, s := range seeds {
		f.Add(s)
	}

	f.Fuzz(func(t *testing.T, data []byte) {
		var buf bytes.Buffer
		enc := enkodo.NewWriter(&buf)
		if err := enc.Encode(Block(data)); err != nil {
			t.Fatalf("Encode(%d bytes) failed: %v", len(data), err)
		}

		var got Block
		dec := enkodo.NewReader(&buf)
		if err := dec.Decode(&got); err != nil {
			t.Fatalf("Decode(%d bytes) failed: %v", len(data), err)
		}

		if len(data) == 0 {
			if len(got) != 0 {
				t.Fatalf("expected empty block, got %d bytes", len(got))
			}
			return
		}

		if !bytes.Equal(got, data) {
			t.Fatalf("round-trip mismatch: got %x, want %x", []byte(got), data)
		}
	})
}
