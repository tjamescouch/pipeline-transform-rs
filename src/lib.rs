use std::pin::Pin;
use std::task::{Context, Poll};

use futures::stream::{self, Stream, StreamExt};


/// A lazy, composable data processing pipeline with async support.
///
/// Items flow one at a time through the full chain of stages.
/// Nothing executes until a terminal operator is called or the pipeline is iterated.
///
/// Instances are created exclusively via the `Pipeline::from_*` factory methods.
pub struct Pipeline<T: Send + 'static> {
    stream: Pin<Box<dyn Stream<Item = T> + Send>>,
}

// -- Creation --

impl<T: Send + 'static> Pipeline<T> {
    fn new(stream: Pin<Box<dyn Stream<Item = T> + Send>>) -> Self {
        Self { stream }
    }

    /// Create a pipeline from anything that implements `IntoIterator`.
    /// Covers arrays, `Vec`, slices (by ref), ranges, etc.
    pub fn from_iter(iter: impl IntoIterator<Item = T> + 'static) -> Self
    where
        T: 'static,
    {
        let items: Vec<T> = iter.into_iter().collect();
        Self::new(Box::pin(stream::iter(items)))
    }

    /// Create a pipeline from an existing async `Stream`.
    pub fn from_stream(s: impl Stream<Item = T> + Send + 'static) -> Self {
        Self::new(Box::pin(s))
    }
}

/// Buffer-to-stream conversion: create a pipeline of byte chunks from a `Vec<u8>`.
impl Pipeline<Vec<u8>> {
    pub fn from_buffer(buf: Vec<u8>, chunk_size: usize) -> Self {
        let chunks: Vec<Vec<u8>> = buf.chunks(chunk_size).map(|c| c.to_vec()).collect();
        Self::new(Box::pin(stream::iter(chunks)))
    }
}

// -- Transformation Operators --
// Each consumes `self` and returns a new `Pipeline`, appending a stage.

impl<T: Send + 'static> Pipeline<T> {
    /// Transform each item with a synchronous function.
    pub fn map<U, F>(self, f: F) -> Pipeline<U>
    where
        U: Send + 'static,
        F: Fn(T) -> U + Send + 'static,
    {
        Pipeline::new(Box::pin(self.stream.map(f)))
    }

    /// Transform each item with an async function.
    pub fn map_async<U, F, Fut>(self, f: F) -> Pipeline<U>
    where
        U: Send + 'static,
        F: Fn(T) -> Fut + Send + 'static,
        Fut: std::future::Future<Output = U> + Send + 'static,
    {
        Pipeline::new(Box::pin(self.stream.then(f)))
    }

    /// Transform each item into an iterator and flatten one level.
    pub fn flat_map<U, I, F>(self, f: F) -> Pipeline<U>
    where
        U: Send + 'static,
        I: IntoIterator<Item = U> + 'static,
        F: Fn(T) -> I + Send + 'static,
    {
        Pipeline::new(Box::pin(self.stream.flat_map(move |item| {
            stream::iter(f(item).into_iter().collect::<Vec<_>>())
        })))
    }

    /// Keep only items matching the predicate.
    pub fn filter<F>(self, predicate: F) -> Pipeline<T>
    where
        F: Fn(&T) -> bool + Send + Sync + 'static,
    {
        Pipeline::new(Box::pin(self.stream.filter(move |item| {
            let keep = predicate(item);
            async move { keep }
        })))
    }

    /// Keep only items matching an async predicate.
    pub fn filter_async<F, Fut>(self, predicate: F) -> Pipeline<T>
    where
        F: Fn(&T) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = bool> + Send + 'static,
    {
        Pipeline::new(Box::pin(self.stream.filter(move |item| predicate(item))))
    }

    /// Append values from an iterator to the end of the stream.
    pub fn concat(self, other: impl IntoIterator<Item = T> + 'static) -> Pipeline<T> {
        let tail: Vec<T> = other.into_iter().collect();
        Pipeline::new(Box::pin(self.stream.chain(stream::iter(tail))))
    }

    /// Execute a side effect on each item, yielding items unchanged.
    pub fn for_each<F>(self, f: F) -> Pipeline<T>
    where
        F: Fn(&T) + Send + Sync + 'static,
    {
        Pipeline::new(Box::pin(self.stream.map(move |item| {
            f(&item);
            item
        })))
    }

    /// Group consecutive items into batches of `size`.
    /// The last batch may be smaller.
    pub fn batch(self, size: usize) -> Pipeline<Vec<T>> {
        Pipeline::new(Box::pin(self.stream.chunks(size)))
    }

    /// Limit to the first `n` items. Enables handling infinite sequences.
    pub fn take(self, n: usize) -> Pipeline<T> {
        Pipeline::new(Box::pin(self.stream.take(n)))
    }

    /// Skip the first `n` items.
    pub fn skip(self, n: usize) -> Pipeline<T> {
        Pipeline::new(Box::pin(self.stream.skip(n)))
    }

    /// Log each item to stderr with an optional label. Items pass through unchanged.
    pub fn inspect(self, label: Option<&str>) -> Pipeline<T>
    where
        T: std::fmt::Debug,
    {
        let label = label.map(|s| s.to_string());
        Pipeline::new(Box::pin(self.stream.map(move |item| {
            match &label {
                Some(l) => eprintln!("[{}] {:?}", l, item),
                None => eprintln!("{:?}", item),
            }
            item
        })))
    }
}

/// Flatten for pipelines whose items are themselves iterable.
impl<T, I> Pipeline<I>
where
    T: Send + 'static,
    I: IntoIterator<Item = T> + Send + 'static,
{
    /// Flatten nested iterables one level.
    pub fn flat(self) -> Pipeline<T> {
        Pipeline::new(Box::pin(self.stream.flat_map(|inner| {
            stream::iter(inner.into_iter().collect::<Vec<_>>())
        })))
    }
}

// -- Terminal Operators --
// These trigger execution and consume the pipeline.

impl<T: Send + 'static> Pipeline<T> {
    /// Fully materialize the pipeline into a `Vec`.
    pub async fn collect(mut self) -> Vec<T> {
        let mut result = Vec::new();
        while let Some(item) = self.stream.next().await {
            result.push(item);
        }
        result
    }

    /// Return the first item matching the predicate. Early exit.
    pub async fn find<F>(mut self, predicate: F) -> Option<T>
    where
        F: Fn(&T) -> bool,
    {
        while let Some(item) = self.stream.next().await {
            if predicate(&item) {
                return Some(item);
            }
        }
        None
    }

    /// Return `true` if any item matches. Early exit on first match.
    pub async fn any<F>(mut self, predicate: F) -> bool
    where
        F: Fn(&T) -> bool,
    {
        while let Some(item) = self.stream.next().await {
            if predicate(&item) {
                return true;
            }
        }
        false
    }

    /// Return `true` if all items match. Early exit on first non-match.
    pub async fn all<F>(mut self, predicate: F) -> bool
    where
        F: Fn(&T) -> bool,
    {
        while let Some(item) = self.stream.next().await {
            if !predicate(&item) {
                return false;
            }
        }
        true
    }

    /// Check if a value exists using equality. Early exit.
    pub async fn contains(mut self, value: &T) -> bool
    where
        T: PartialEq,
    {
        while let Some(item) = self.stream.next().await {
            if item == *value {
                return true;
            }
        }
        false
    }

    /// Accumulate items into a single value.
    pub async fn reduce<A, F>(mut self, init: A, f: F) -> A
    where
        F: Fn(A, T) -> A,
    {
        let mut acc = init;
        while let Some(item) = self.stream.next().await {
            acc = f(acc, item);
        }
        acc
    }

    /// Accumulate items with an async reducer.
    pub async fn reduce_async<A, F, Fut>(mut self, init: A, f: F) -> A
    where
        F: Fn(A, T) -> Fut,
        Fut: std::future::Future<Output = A>,
    {
        let mut acc = init;
        while let Some(item) = self.stream.next().await {
            acc = f(acc, item).await;
        }
        acc
    }
}

/// String-specific terminal operators.
impl<T: Send + std::fmt::Display + 'static> Pipeline<T> {
    /// Concatenate items into a string with a separator.
    pub async fn join(mut self, separator: &str) -> String {
        let mut result = String::new();
        let mut first = true;
        while let Some(item) = self.stream.next().await {
            if !first {
                result.push_str(separator);
            }
            result.push_str(&item.to_string());
            first = false;
        }
        result
    }
}

// -- Async Iteration --

/// Wrapper to implement `Stream` on `Pipeline`, enabling `while let Some(item) = stream.next().await`.
pub struct PipelineStream<T: Send + 'static> {
    inner: Pin<Box<dyn Stream<Item = T> + Send>>,
}

impl<T: Send + 'static> Stream for PipelineStream<T> {
    type Item = T;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        // Safety: we never move inner out of self
        let this = self.get_mut();
        this.inner.as_mut().poll_next(cx)
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.inner.size_hint()
    }
}

impl<T: Send + 'static> Pipeline<T> {
    /// Convert into an async `Stream` for use with `StreamExt` or `while let`.
    pub fn into_stream(self) -> PipelineStream<T> {
        PipelineStream { inner: self.stream }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, Mutex};

    #[tokio::test]
    async fn test_from_iter_and_collect() {
        let result = Pipeline::from_iter(vec![1, 2, 3]).collect().await;
        assert_eq!(result, vec![1, 2, 3]);
    }

    #[tokio::test]
    async fn test_from_iter_range() {
        let result = Pipeline::from_iter(1..=5).collect().await;
        assert_eq!(result, vec![1, 2, 3, 4, 5]);
    }

    #[tokio::test]
    async fn test_map() {
        let result = Pipeline::from_iter(vec![1, 2, 3])
            .map(|x| x * 2)
            .collect()
            .await;
        assert_eq!(result, vec![2, 4, 6]);
    }

    #[tokio::test]
    async fn test_map_type_change() {
        let result = Pipeline::from_iter(vec![1, 2, 3])
            .map(|x| x.to_string())
            .collect()
            .await;
        assert_eq!(result, vec!["1", "2", "3"]);
    }

    #[tokio::test]
    async fn test_filter() {
        let result = Pipeline::from_iter(vec![1, 2, 3, 4, 5])
            .filter(|x| x % 2 == 0)
            .collect()
            .await;
        assert_eq!(result, vec![2, 4]);
    }

    #[tokio::test]
    async fn test_flat_map() {
        let result = Pipeline::from_iter(vec![1, 2, 3])
            .flat_map(|x| vec![x, x * 10])
            .collect()
            .await;
        assert_eq!(result, vec![1, 10, 2, 20, 3, 30]);
    }

    #[tokio::test]
    async fn test_flat() {
        let result = Pipeline::from_iter(vec![vec![1, 2], vec![3, 4], vec![5]])
            .flat()
            .collect()
            .await;
        assert_eq!(result, vec![1, 2, 3, 4, 5]);
    }

    #[tokio::test]
    async fn test_concat() {
        let result = Pipeline::from_iter(vec![1, 2])
            .concat(vec![3, 4])
            .collect()
            .await;
        assert_eq!(result, vec![1, 2, 3, 4]);
    }

    #[tokio::test]
    async fn test_for_each_side_effect() {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let seen_clone = Arc::clone(&seen);
        let result = Pipeline::from_iter(vec![1, 2, 3])
            .for_each(move |x| {
                seen_clone.lock().unwrap().push(*x);
            })
            .collect()
            .await;
        assert_eq!(result, vec![1, 2, 3]);
        assert_eq!(*seen.lock().unwrap(), vec![1, 2, 3]);
    }

    #[tokio::test]
    async fn test_batch() {
        let result = Pipeline::from_iter(vec![1, 2, 3, 4, 5])
            .batch(2)
            .collect()
            .await;
        assert_eq!(result, vec![vec![1, 2], vec![3, 4], vec![5]]);
    }

    #[tokio::test]
    async fn test_take() {
        let result = Pipeline::from_iter(vec![1, 2, 3, 4, 5])
            .take(3)
            .collect()
            .await;
        assert_eq!(result, vec![1, 2, 3]);
    }

    #[tokio::test]
    async fn test_skip() {
        let result = Pipeline::from_iter(vec![1, 2, 3, 4, 5])
            .skip(2)
            .collect()
            .await;
        assert_eq!(result, vec![3, 4, 5]);
    }

    #[tokio::test]
    async fn test_find() {
        let result = Pipeline::from_iter(vec![1, 2, 3, 4, 5])
            .find(|x| *x > 3)
            .await;
        assert_eq!(result, Some(4));
    }

    #[tokio::test]
    async fn test_find_none() {
        let result = Pipeline::from_iter(vec![1, 2, 3])
            .find(|x| *x > 10)
            .await;
        assert_eq!(result, None);
    }

    #[tokio::test]
    async fn test_any_true() {
        let result = Pipeline::from_iter(vec![1, 2, 3])
            .any(|x| *x == 2)
            .await;
        assert!(result);
    }

    #[tokio::test]
    async fn test_any_false() {
        let result = Pipeline::from_iter(vec![1, 2, 3])
            .any(|x| *x == 5)
            .await;
        assert!(!result);
    }

    #[tokio::test]
    async fn test_all_true() {
        let result = Pipeline::from_iter(vec![2, 4, 6])
            .all(|x| x % 2 == 0)
            .await;
        assert!(result);
    }

    #[tokio::test]
    async fn test_all_false() {
        let result = Pipeline::from_iter(vec![2, 3, 6])
            .all(|x| x % 2 == 0)
            .await;
        assert!(!result);
    }

    #[tokio::test]
    async fn test_contains_true() {
        let result = Pipeline::from_iter(vec![1, 2, 3])
            .contains(&2)
            .await;
        assert!(result);
    }

    #[tokio::test]
    async fn test_contains_false() {
        let result = Pipeline::from_iter(vec![1, 2, 3])
            .contains(&5)
            .await;
        assert!(!result);
    }

    #[tokio::test]
    async fn test_join() {
        let result = Pipeline::from_iter(vec![1, 2, 3])
            .join(", ")
            .await;
        assert_eq!(result, "1, 2, 3");
    }

    #[tokio::test]
    async fn test_reduce() {
        let result = Pipeline::from_iter(vec![1, 2, 3, 4])
            .reduce(0, |acc, x| acc + x)
            .await;
        assert_eq!(result, 10);
    }

    #[tokio::test]
    async fn test_chaining() {
        let result = Pipeline::from_iter(vec![1, 2, 3, 4, 5, 6, 7, 8, 9, 10])
            .filter(|x| x % 2 == 0)
            .map(|x| x * 10)
            .take(3)
            .collect()
            .await;
        assert_eq!(result, vec![20, 40, 60]);
    }

    #[tokio::test]
    async fn test_lazy_evaluation() {
        // Verify nothing runs until materialized: we track calls through a side effect.
        let call_count = Arc::new(Mutex::new(0));
        let cc = Arc::clone(&call_count);

        let pipeline = Pipeline::from_iter(vec![1, 2, 3, 4, 5]).map(move |x| {
            *cc.lock().unwrap() += 1;
            x * 2
        });

        // Pipeline created but not yet materialized
        assert_eq!(*call_count.lock().unwrap(), 0);

        let result = pipeline.collect().await;
        assert_eq!(*call_count.lock().unwrap(), 5);
        assert_eq!(result, vec![2, 4, 6, 8, 10]);
    }

    #[tokio::test]
    async fn test_early_exit_find() {
        let call_count = Arc::new(Mutex::new(0));
        let cc = Arc::clone(&call_count);

        let result = Pipeline::from_iter(vec![1, 2, 3, 4, 5])
            .map(move |x| {
                *cc.lock().unwrap() += 1;
                x
            })
            .find(|x| *x == 3)
            .await;

        assert_eq!(result, Some(3));
        // Should have processed at most 3 items, not all 5
        assert!(*call_count.lock().unwrap() <= 3);
    }

    #[tokio::test]
    async fn test_early_exit_any() {
        let call_count = Arc::new(Mutex::new(0));
        let cc = Arc::clone(&call_count);

        let result = Pipeline::from_iter(vec![1, 2, 3, 4, 5])
            .map(move |x| {
                *cc.lock().unwrap() += 1;
                x
            })
            .any(|x| *x == 2)
            .await;

        assert!(result);
        assert!(*call_count.lock().unwrap() <= 2);
    }

    #[tokio::test]
    async fn test_map_async() {
        let result = Pipeline::from_iter(vec![1, 2, 3])
            .map_async(|x| async move { x * 2 })
            .collect()
            .await;
        assert_eq!(result, vec![2, 4, 6]);
    }

    #[tokio::test]
    async fn test_buffer_source() {
        let data = b"hello world".to_vec();
        let result = Pipeline::from_buffer(data, 5).collect().await;
        assert_eq!(result, vec![b"hello".to_vec(), b" worl".to_vec(), b"d".to_vec()]);
    }

    #[tokio::test]
    async fn test_into_stream() {
        let mut stream = Pipeline::from_iter(vec![1, 2, 3]).into_stream();
        let mut items = Vec::new();
        while let Some(item) = stream.next().await {
            items.push(item);
        }
        assert_eq!(items, vec![1, 2, 3]);
    }

    #[tokio::test]
    async fn test_skip_and_take() {
        let result = Pipeline::from_iter(0..100)
            .skip(10)
            .take(5)
            .collect()
            .await;
        assert_eq!(result, vec![10, 11, 12, 13, 14]);
    }

    #[tokio::test]
    async fn test_reduce_async() {
        let result = Pipeline::from_iter(vec![1, 2, 3])
            .reduce_async(0, |acc, x| async move { acc + x })
            .await;
        assert_eq!(result, 6);
    }

    #[tokio::test]
    async fn test_array_equivalent_map() {
        // Verify: pipeline.map matches [].map
        let source = vec![1, 2, 3, 4, 5];
        let expected: Vec<i32> = source.iter().map(|x| x * 3).collect();
        let result = Pipeline::from_iter(source).map(|x| x * 3).collect().await;
        assert_eq!(result, expected);
    }

    #[tokio::test]
    async fn test_array_equivalent_filter_map() {
        let source = vec![1, 2, 3, 4, 5, 6, 7, 8, 9, 10];
        let expected: Vec<String> = source
            .iter()
            .filter(|x| *x % 3 == 0)
            .map(|x| format!("item-{}", x))
            .collect();

        let result = Pipeline::from_iter(source)
            .filter(|x| x % 3 == 0)
            .map(|x| format!("item-{}", x))
            .collect()
            .await;

        assert_eq!(result, expected);
    }

    #[tokio::test]
    async fn test_empty_pipeline() {
        let result = Pipeline::from_iter(Vec::<i32>::new()).collect().await;
        assert_eq!(result, Vec::<i32>::new());
    }

    #[tokio::test]
    async fn test_empty_find() {
        let result = Pipeline::from_iter(Vec::<i32>::new())
            .find(|_| true)
            .await;
        assert_eq!(result, None);
    }

    #[tokio::test]
    async fn test_all_empty() {
        let result = Pipeline::from_iter(Vec::<i32>::new())
            .all(|_| false)
            .await;
        assert!(result); // vacuous truth
    }

    #[tokio::test]
    async fn test_any_empty() {
        let result = Pipeline::from_iter(Vec::<i32>::new())
            .any(|_| true)
            .await;
        assert!(!result);
    }
}
