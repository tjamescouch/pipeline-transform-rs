# execution

how pipelines are created, built, and materialized.

## flow

1. user calls `Pipeline::from_iter(source)` or `Pipeline::from_stream(source)` with a vec, iterator, async stream, or buffer
2. the factory creates a pipeline instance with the source as stage zero
3. user chains transformation operators (map, filter, etc.) which consume the pipeline and return a new one with the stage appended
4. nothing executes during steps 2-3 (lazy evaluation)
5. user calls a terminal operator (collect, find, etc.) or converts to a stream with `into_stream()`
6. the stream chains all stages: stage zero feeds stage one, which feeds stage two, and so on
7. items flow one at a time through the full chain
8. early-exit operators (find, any, all, contains) stop iteration on match

## failure modes

- errors in transformation functions propagate naturally as panics or via Result types
- errors are deferred: a pipeline with a panicking map does not panic until materialized
- if a terminal operator exits early (e.g. find matches item 2 of 5), items 3-5 are never processed and their errors never surface
