# Kiroku &emsp; [![GoDoc][GoDoc Badge]][GoDoc URL] [![Coverage][Coverage Badge]][Coverage URL] [![CI][CI Badge]][CI URL] [![Go Version][Go Version Badge]][Go Version URL] [![MIT licensed][License Badge]][License URL]

[GoDoc Badge]: https://pkg.go.dev/badge/github.com/mojura/kiroku
[GoDoc URL]: https://pkg.go.dev/github.com/mojura/kiroku
[Coverage Badge]: https://codecov.io/gh/mojura/kiroku/branch/main/graph/badge.svg
[Coverage URL]: https://codecov.io/gh/mojura/kiroku
[CI Badge]: https://github.com/mojura/kiroku/actions/workflows/ci.yml/badge.svg
[CI URL]: https://github.com/mojura/kiroku/actions/workflows/ci.yml
[Go Version Badge]: https://img.shields.io/badge/Go-1.27.3+-00ADD8?logo=go&logoColor=white
[Go Version URL]: go.mod
[License Badge]: https://img.shields.io/badge/license-MIT-blue.svg
[License URL]: https://github.com/mojura/kiroku/blob/main/LICENSE

![Kiroku billboard](billboard.webp)

Kiroku is a general-purpose historical record system built on append-only data blocks. It was created as the action persistence layer for [Mojura](https://github.com/mojura/mojura), supporting durable transaction chunks, full snapshots, and pluggable storage sources for producing and consuming history streams.

## Overview

- **Append-only blocks:** Transactions and snapshots store binary `Block` (`[]byte`) payloads encoded with [Enkodo](https://github.com/mojura/enkodo).
- **Atomic staging & async export:** A `Producer` writes to a temporary file first, atomically renames it on commit, and exports finished `.chunk.kir` and `.snapshot.kir` files to a `Source` in the background.
- **Snapshot bootstrap:** When a snapshot is exported, the producer updates `_latestSnapshots/<FullName>.txt` in the `Source`. New or lagging consumers fetch the latest snapshot first before tailing subsequent chunks.
- **Memory-mapped state:** Both `Producer` and `Consumer` track progress (`Meta`) in a memory-mapped `<FullName>.kir` file inside `Options.Dir`.
- **Pluggable storage:** Ships with `IOSource` (local filesystem) and `NOOP` (no-op for testing), and works with any custom `Source` implementation.

## Installation

Requires Go 1.27.3 or later.

```bash
go get github.com/mojura/kiroku
```

## Usage

### Options & Source

Configure a `Producer` or `Consumer` with `MakeOptions` and provide a `Source` implementation such as the built-in filesystem-backed `IOSource`. Ensure the working directory passed to `MakeOptions` exists before creating a `Producer` or `Consumer`.

```go
var (
	src *kiroku.IOSource
	err error
)

if err = os.MkdirAll("./data/producer", 0o755); err != nil {
	log.Fatal(err)
}

if src, err = kiroku.NewIOSource("./data"); err != nil {
	log.Fatal(err)
}

opts := kiroku.MakeOptions("./data/producer", "events")
```

### Producer

Create a `Producer` with `NewProducer` (or `NewProducerWithContext`) to write transactions, snapshots, or batched blocks, and call `Close` to flush pending exports cleanly. If `src` is `nil`, writes are encoded and discarded without staging local files.

```go
var (
	p   *kiroku.Producer
	err error
)

if p, err = kiroku.NewProducer(opts, src); err != nil {
	log.Fatal(err)
}
defer p.Close()

// Write a transaction chunk
if err = p.Transaction(func(txn *kiroku.Transaction) (err error) {
	if err = txn.Write([]byte("hello")); err != nil {
		return err
	}

	return txn.Write([]byte("world"))
}); err != nil {
	log.Fatal(err)
}

// Write a full snapshot
if err = p.Snapshot(func(ss *kiroku.Snapshot) (err error) {
	return ss.Write([]byte("full state snapshot"))
}); err != nil {
	log.Fatal(err)
}

// Batch multiple writes into a single transaction window
if err = p.Batch(func(txn *kiroku.Transaction) {
	if writeErr := txn.Write([]byte("batched event")); writeErr != nil {
		log.Println(writeErr)
	}
}); err != nil {
	log.Fatal(err)
}

// Or write a single block to the current batch window
if err = p.BatchBlock([]byte("another batched event")); err != nil {
	log.Fatal(err)
}
```

### Consumer

Use `NewConsumer` (or `NewConsumerWithContext`) for continuous background syncing, or `NewOneShotConsumer` (or `NewOneShotConsumerWithContext`) to catch up through all currently available snapshots and chunks and then exit.

```go
var (
	c   *kiroku.Consumer
	err error
)

if err = os.MkdirAll("./data/consumer", 0o755); err != nil {
	log.Fatal(err)
}

consumerOpts := kiroku.MakeOptions("./data/consumer", "events")

onUpdate := func(t kiroku.Type, r *kiroku.Reader) (err error) {
	return r.ForEach(0, func(b kiroku.Block) (err error) {
		fmt.Printf("%s: %s\n", t, string(b))
		return nil
	})
}

// Continuous consumer
if c, err = kiroku.NewConsumer(consumerOpts, src, onUpdate); err != nil {
	log.Fatal(err)
}
defer c.Close()
```

For batch jobs or catch-up CLI tools, run a one-shot consumer instead:

```go
if err = kiroku.NewOneShotConsumer(consumerOpts, src, onUpdate); err != nil {
	log.Fatal(err)
}
```

### Reader

Use `NewReader` with any `kiroku.File` (such as `*os.File` or `*bytes.Reader`), or use the `Read` helper to open and process a chunk or snapshot file by path.

```go
var (
	f   *os.File
	err error
)

// Read directly from a file path
if err = kiroku.Read("events.1700000000000000000.chunk.kir", func(r *kiroku.Reader) (err error) {
	return r.ForEach(0, func(b kiroku.Block) (err error) {
		fmt.Println("Block:", string(b))
		return nil
	})
}); err != nil {
	log.Fatal(err)
}

// Wrap an existing kiroku.File and copy its raw bytes
if f, err = os.Open("events.1700000000000000000.chunk.kir"); err != nil {
	log.Fatal(err)
}
defer f.Close()

r := kiroku.NewReader(f)

var dst bytes.Buffer
if _, err = r.Copy(&dst); err != nil {
	log.Fatal(err)
}
```

## Configuration

`Options` supports TOML and JSON tags and fills sensible defaults during `Validate`:

| Field | Default | Description |
| --- | --- | --- |
| `Dir` | — | Required working directory for metadata and staged files. |
| `Name` | — | Required stream name. |
| `Namespace` | `""` | Optional prefix; `FullName()` formats as `<Namespace>_<Name>`. |
| `BatchDuration` | `10s` | How long a `Batch` transaction window stays open. |
| `EndOfResultsDelay` | `10s` | Delay before polling `Source` again after `io.EOF` or a full queue. |
| `ErrorDelay` | `30s` | Delay before retrying after a watcher or consumer error. |
| `ConsumerConcurrencyCount` | `1` | Number of concurrent consumer scan workers. |
| `ConsumerFileLimit` | `1000` | Maximum queued consumer files on disk before pausing downloads. |
| `ConsumerGetNextListSize` | `3 * ConsumerFileLimit` | Maximum keys requested per `Source.GetNextList` call. |
| `RangeStart` | zero | Optional earliest timestamp to sync from. |
| `RangeEnd` | zero | Optional latest timestamp to sync through. |
| `AvoidExportOnClose` | `false` | Skip flushing remaining staged files when closing a `Producer`. |
| `OnLog` / `OnError` / `OnResume` | no-op / `nil` | Optional lifecycle and error callbacks. |
| `Debugging` | `false` | Prints consumer queue and polling diagnostics to stdout. |

## File Naming & Storage Layout

Kiroku files follow the canonical format `<FullName>.<unix_nano>.<type>.kir` (parsed via `ParseFilename`), where `<type>` is one of:

- `chunk` (`TypeChunk`) — incremental transaction block stream
- `snapshot` (`TypeSnapshot`) — full state snapshot
- `tmp` (`TypeTemporary`) — in-progress local write prior to commit

Inside `Options.Dir`, Kiroku also maintains `<FullName>.kir` as the memory-mapped `Meta` file.

## Testing

```bash
go test -race ./...
```

## License

Kiroku is licensed under the MIT License. See [LICENSE](LICENSE) for details.
