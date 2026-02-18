# pipeline-transform-rs

**Lazy, composable async data processing pipelines for Rust.**

Rust port of the [pipeline-transform](https://github.com/ScottKaye/pipeline-transform) library. Build processing chains that are lazy (nothing happens until you iterate), composable (chain operations), and async-friendly (stream-based).

## Example

```rust
use pipeline_transform::Pipeline;

#[tokio::main]
async fn main() {
    let result: Vec<i32> = Pipeline::from_iter(vec![1, 2, 3, 4, 5])
        .map(|x| x * 2)
        .filter(|x| x % 4 == 0)
        .collect()
        .await;

    println!("{:?}", result); // [4, 8]
}
```

## Features

- **Lazy evaluation** — Operations are chained but not executed until terminal operators
- **Async-friendly** — Built on `futures::Stream` for seamless async operations
- **Composable** — Chain `map`, `filter`, `flat_map`, and custom transforms
- **Type-safe** — Full Rust type system support
- **Zero-copy** — Streaming prevents unnecessary allocations

## Creating Pipelines

### From iterators

```rust
let p = Pipeline::from_iter(vec![1, 2, 3]);
let p = Pipeline::from_iter(&[1, 2, 3]);
let p = Pipeline::from_iter(0..10);
```

### From async iterators

```rust
let async_source = stream::iter(vec![1, 2, 3]);
let p = Pipeline::from_stream(async_source);
```

### From channels

```rust
let (tx, rx) = tokio::sync::mpsc::channel(100);
let p = Pipeline::from_stream(ReceiverStream::new(rx));

// Spawn producer
tokio::spawn(async move {
    for i in 0..10 {
        tx.send(i).await.ok();
    }
});

let items: Vec<_> = p.collect().await;
```

## Operators

### Transformation

- `map(f)` — Apply a function to each item
- `flat_map(f)` — Apply a function that returns an iterator/stream, flatten results
- `scan(init, f)` — Stateful transformation

### Filtering

- `filter(predicate)` — Keep items where predicate is true
- `filter_map(f)` — Apply function and keep Some values
- `take(n)` — Take first n items
- `skip(n)` — Skip first n items

### Grouping

- `chunks(size)` — Group into chunks of size
- `window(size)` — Sliding window of size

### Terminal Operators

- `collect::<Vec<T>>()` — Gather all items into a Vec
- `reduce(f)` — Reduce stream to a single value
- `for_each(f)` — Execute a side effect for each item
- `count()` — Count total items
- `first()` — Get the first item
- `any(predicate)` — Check if any item matches

## Async Example

```rust
use pipeline_transform::Pipeline;
use futures::stream;

#[tokio::main]
async fn main() {
    // Async HTTP requests (pseudo-code)
    let urls = vec![
        "https://api.example.com/1",
        "https://api.example.com/2",
    ];

    let responses: Vec<String> = Pipeline::from_iter(urls)
        .flat_map(|url| {
            stream::once(async move {
                fetch(url).await.unwrap_or_default()
            })
        })
        .filter(|resp| !resp.is_empty())
        .collect()
        .await;

    println!("{:?}", responses);
}

async fn fetch(url: &str) -> Result<String, Box<dyn std::error::Error>> {
    // Fetch implementation
    Ok("response".to_string())
}
```

## Performance

- **Streaming architecture** — Processes items one at a time, not all at once
- **Lazy composition** — Operations are chained without intermediate allocations
- **Async-first** — Efficient when mixing I/O operations

Typical use case: processing thousands of items without loading everything into memory.

## Comparison

| Feature | Vec iterator | Stream | Pipeline |
|---------|---|---|---|
| Lazy | ✗ | ✓ | ✓ |
| Async support | ✗ | ✓ | ✓ |
| Ergonomic API | ✓ | ✓ | ✓ |
| Zero-copy | ✗ | ✓ | ✓ |

## Building

```bash
cargo build
cargo test
cargo doc --open  # View API docs
```

## Design Notes

- Built on `futures::Stream` for compatibility with async/await
- Pinning enforced to ensure safety in async contexts
- Generic over `T: Send + 'static` for thread-safe streaming
- No allocations in the pipeline itself (only in terminal operators)

## Relative to Clojure Port

- Same lazy evaluation model
- Same composable API
- Rust-specific: async/await integration via `futures`
- Rust-specific: compile-time type checking
- Both: zero runtime type information overhead

## License

MIT

## See Also

- [Original pipeline-transform](https://github.com/ScottKaye/pipeline-transform)
- [Clojure port](https://github.com/tjamescouch/pipeline-transform-clj)
- [futures::Stream](https://docs.rs/futures/latest/futures/stream/trait.Stream.html)
