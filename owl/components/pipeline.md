# pipeline

a generic struct that wraps an async stream source and accumulates transformation stages. stages chain together as stream combinators. nothing executes until the pipeline is materialized.

## state

- stages: ordered list starting with a source stream, followed by transformation functions
- each transformation function takes a stream and returns a stream

## capabilities

### creation

- creates a pipeline from vectors, iterators, async streams, or byte buffers
- buffers are chunked into Vec<u8> segments automatically

### transformation operators

these consume the pipeline and return a new one for chaining. each appends a stage.

- map: transforms each item, sync or async
- flat_map: transforms and flattens one level
- flat: flattens nested iterables one level
- filter: keeps items matching a predicate, sync or async
- concat: appends values or iterables to the stream
- for_each: executes a side effect on each item, yields unchanged
- batch: groups consecutive items into vectors of a given size
- take: limits to the first N items, enables handling infinite sequences
- skip: skips the first N items
- inspect: logs each item to stderr with optional labels

### terminal operators

these trigger execution and return a future.

- collect: fully materializes to a Vec
- find: returns first matching item
- any: returns true if any item matches, early exit
- all: returns true if all items match, early exit on first false
- contains: checks if a value exists using equality, early exit
- join: concatenates items into a string with a separator
- reduce: accumulates items into a single value, supports async reducer

### async iteration

- convertible to an async Stream, usable with StreamExt or while-let loops

## interfaces

exposes:
- `Pipeline::from_iter(source)` / `Pipeline::from_stream(source)` - factory methods, the only way to create an instance
- chained transformation methods that consume and return the pipeline
- terminal methods that are async and return the result
- `into_stream()` for async stream conversion

depends on:
- `futures` crate (Stream trait and combinators)

## invariants

- the constructor is private; instances are created only via factory methods
- no execution occurs until a terminal operator is called or the pipeline is converted to a stream
- each stage processes items one at a time through the full chain (single-pass evaluation)
- the pipeline is consumed by terminal operators (ownership semantics enforce single use)
