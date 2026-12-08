package kiroku_test

import (
	"bytes"
	"context"
	"fmt"
	"log"
	"os"
	"path/filepath"

	"github.com/mojura/enkodo"
	"github.com/mojura/kiroku"
)

func ExampleNewProducer() {
	dir, err := os.MkdirTemp("", "kiroku-example-producer-*")
	if err != nil {
		log.Fatal(err)
	}
	defer os.RemoveAll(dir)

	src, err := kiroku.NewIOSource(dir)
	if err != nil {
		log.Fatal(err)
	}

	producerDir := filepath.Join(dir, "producer")
	if err := os.MkdirAll(producerDir, 0755); err != nil {
		log.Fatal(err)
	}

	opts := kiroku.MakeOptions(producerDir, "events")
	p, err := kiroku.NewProducer(opts, src)
	if err != nil {
		log.Fatal(err)
	}

	err = p.Transaction(func(txn *kiroku.Transaction) error {
		if err := txn.Write([]byte("hello")); err != nil {
			return err
		}
		return txn.Write([]byte("world"))
	})
	if err != nil {
		log.Fatal(err)
	}

	if err := p.Close(); err != nil {
		log.Fatal(err)
	}

	filename, err := src.GetNext(context.Background(), "events", "")
	if err != nil {
		log.Fatal(err)
	}

	parsed, err := kiroku.ParseFilename(filename)
	if err != nil {
		log.Fatal(err)
	}

	fmt.Println(parsed.Name, parsed.Filetype)
	// Output:
	// events chunk
}

func ExampleProducer_Snapshot() {
	dir, err := os.MkdirTemp("", "kiroku-example-snapshot-*")
	if err != nil {
		log.Fatal(err)
	}
	defer os.RemoveAll(dir)

	src, err := kiroku.NewIOSource(dir)
	if err != nil {
		log.Fatal(err)
	}

	producerDir := filepath.Join(dir, "producer")
	if err := os.MkdirAll(producerDir, 0755); err != nil {
		log.Fatal(err)
	}

	opts := kiroku.MakeOptions(producerDir, "events")
	p, err := kiroku.NewProducer(opts, src)
	if err != nil {
		log.Fatal(err)
	}

	err = p.Snapshot(func(ss *kiroku.Snapshot) error {
		return ss.Write([]byte("full state snapshot"))
	})
	if err != nil {
		log.Fatal(err)
	}

	if err := p.Close(); err != nil {
		log.Fatal(err)
	}

	filename, err := src.GetNext(context.Background(), "events", "")
	if err != nil {
		log.Fatal(err)
	}

	parsed, err := kiroku.ParseFilename(filename)
	if err != nil {
		log.Fatal(err)
	}

	fmt.Println(parsed.Name, parsed.Filetype)
	// Output:
	// events snapshot
}

func ExampleNewOneShotConsumer() {
	dir, err := os.MkdirTemp("", "kiroku-example-consumer-*")
	if err != nil {
		log.Fatal(err)
	}
	defer os.RemoveAll(dir)

	src, err := kiroku.NewIOSource(dir)
	if err != nil {
		log.Fatal(err)
	}

	producerDir := filepath.Join(dir, "producer")
	if err := os.MkdirAll(producerDir, 0755); err != nil {
		log.Fatal(err)
	}

	producerOpts := kiroku.MakeOptions(producerDir, "events")
	p, err := kiroku.NewProducer(producerOpts, src)
	if err != nil {
		log.Fatal(err)
	}

	err = p.Transaction(func(txn *kiroku.Transaction) error {
		if err := txn.Write([]byte("first block")); err != nil {
			return err
		}
		return txn.Write([]byte("second block"))
	})
	if err != nil {
		log.Fatal(err)
	}

	if err := p.Close(); err != nil {
		log.Fatal(err)
	}

	consumerDir := filepath.Join(dir, "consumer")
	if err := os.MkdirAll(consumerDir, 0755); err != nil {
		log.Fatal(err)
	}

	consumerOpts := kiroku.MakeOptions(consumerDir, "events")
	err = kiroku.NewOneShotConsumer(consumerOpts, src, func(t kiroku.Type, r *kiroku.Reader) error {
		return r.ForEach(0, func(b kiroku.Block) error {
			fmt.Printf("%s: %s\n", t, string(b))
			return nil
		})
	})
	if err != nil {
		log.Fatal(err)
	}

	// Output:
	// chunk: first block
	// chunk: second block
}

func ExampleNewReader() {
	var buf bytes.Buffer
	w := enkodo.NewWriter(&buf)
	if err := w.Encode(kiroku.Block("alpha")); err != nil {
		log.Fatal(err)
	}
	if err := w.Encode(kiroku.Block("beta")); err != nil {
		log.Fatal(err)
	}
	if err := w.Close(); err != nil {
		log.Fatal(err)
	}

	r := kiroku.NewReader(bytes.NewReader(buf.Bytes()))
	err := r.ForEach(0, func(b kiroku.Block) error {
		fmt.Println(string(b))
		return nil
	})
	if err != nil {
		log.Fatal(err)
	}

	// Output:
	// alpha
	// beta
}
