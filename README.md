# Kiroku &emsp; [![GoDoc][GoDoc Badge]][GoDoc URL] [![Coverage][Coverage Badge]][Coverage URL] [![CI][CI Badge]][CI URL]

[GoDoc Badge]: https://pkg.go.dev/badge/github.com/mojura/kiroku
[GoDoc URL]: https://pkg.go.dev/github.com/mojura/kiroku
[Coverage Badge]: https://codecov.io/gh/mojura/kiroku/branch/main/graph/badge.svg
[Coverage URL]: https://codecov.io/gh/mojura/kiroku
[CI Badge]: https://github.com/mojura/kiroku/actions/workflows/ci.yml/badge.svg
[CI URL]: https://github.com/mojura/kiroku/actions/workflows/ci.yml

![Kiroku billboard](billboard.webp)

Kiroku is a general-purpose historical record system built on append-only data blocks. It was created as the action persistence layer for [Mojura](https://github.com/mojura/mojura), supporting durable transaction chunks, full snapshots, and pluggable storage sources for producing and consuming history streams.

## Installation

```bash
go get github.com/mojura/kiroku
```

## Usage

### Options & Source

Configure a `Producer` or `Consumer` with `MakeOptions` and provide a `Source` implementation such as the built-in filesystem-backed `IOSource`:

```go
src, err := kiroku.NewIOSource("./data")
if err != nil {
	log.Fatal(err)
}

opts := kiroku.MakeOptions("./data/producer", "events")
```

### Producer

Create a `Producer` with `NewProducer` to write transactions, snapshots, or batched blocks, and call `Close` to flush pending exports cleanly.

```go
p, err := kiroku.NewProducer(opts, src)
if err != nil {
	log.Fatal(err)
}
defer p.Close()

// Write a transaction chunk
err = p.Transaction(func(txn *kiroku.Transaction) error {
	if err := txn.Write([]byte("hello")); err != nil {
		return err
	}
	return txn.Write([]byte("world"))
})
if err != nil {
	log.Fatal(err)
}

// Write a full snapshot
err = p.Snapshot(func(ss *kiroku.Snapshot) error {
	return ss.Write([]byte("full state snapshot"))
})
if err != nil {
	log.Fatal(err)
}

// Batch multiple writes into a single transaction window
err = p.Batch(func(txn *kiroku.Transaction) {
	_ = txn.Write([]byte("batched event"))
})
if err != nil {
	log.Fatal(err)
}
```

### Consumer

Use `NewConsumer` for continuous background syncing or `NewOneShotConsumer` to catch up through all currently available chunks and snapshots and then exit.

```go
consumerOpts := kiroku.MakeOptions("./data/consumer", "events")

onUpdate := func(t kiroku.Type, r *kiroku.Reader) error {
	return r.ForEach(0, func(b kiroku.Block) error {
		fmt.Printf("%s: %s\n", t, string(b))
		return nil
	})
}

// Continuous consumer
c, err := kiroku.NewConsumer(consumerOpts, src, onUpdate)
if err != nil {
	log.Fatal(err)
}
defer c.Close()

// Or one-shot consumer (processes available history and closes automatically)
if err := kiroku.NewOneShotConsumer(consumerOpts, src, onUpdate); err != nil {
	log.Fatal(err)
}
```

### Reader

Use `NewReader` with any `kiroku.File` (such as `*os.File` or `*bytes.Reader`), or use the `Read` helper to open and process a chunk file by path.

```go
// Read directly from a file path
err := kiroku.Read("events.0000000000000000001.kir", func(r *kiroku.Reader) error {
	return r.ForEach(0, func(b kiroku.Block) error {
		fmt.Println("Block:", string(b))
		return nil
	})
})
if err != nil {
	log.Fatal(err)
}

// Wrap an existing kiroku.File and iterate or copy its contents
f, err := os.Open("events.0000000000000000001.kir")
if err != nil {
	log.Fatal(err)
}
defer f.Close()

r := kiroku.NewReader(f)

var dst bytes.Buffer
if _, err := r.Copy(&dst); err != nil {
	log.Fatal(err)
}
```
