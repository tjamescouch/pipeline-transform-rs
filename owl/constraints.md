# constraints

## language

- rust, edition 2021
- async with futures crate for Stream trait and combinators
- minimal dependencies: only `futures` at runtime

## tooling

- cargo for building, testing, and dependency management
- rustfmt for formatting
- clippy for linting

## style

- single source file (src/lib.rs)
- single exported struct
- no external css, no ui
- functional: no mutation of user data, stages are append-only internally
- ownership-based API: transformation operators consume self and return a new pipeline

## distribution

- published as crates.io package
- standard cargo lib crate

## testing

- functional tests verify operator behavior matches iterator equivalents
- efficiency tests verify single-pass iteration and early exit
- async tests use tokio runtime
