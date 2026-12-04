use std::collections::HashMap;
use std::fmt::Display;

use crate::block::{BlockStructure, OperatorStructure};
use crate::operator::streaming_window::streamingwindow::{WindowItem, WindowTag};
use crate::operator::{Data, DataKey, Operator, StreamElement};
use crate::scheduler::ExecutionMetadata;

/// Maps the items of each window with a function that owns a state, one per window.
///
/// The state starts as a clone of `init` at the first item of a window, and it is dropped when the
/// window closes: the function sees every window as a stream of its own.
/// shortcut: the state of windows dropped by the window definition (e.g. incomplete exact count
/// windows) is kept until the end of the stream, unlike in `Fold`.
#[derive(Derivative)]
#[derivative(Debug)]
pub struct RichMap<K, T, I, S, O, F, Op>
where
    S: Send + Clone,
    O: Send,
    F: Fn(&mut S, I) -> O + Send + Clone,
    Op: Operator<Out = WindowItem<K, T, I>>,
    T: WindowTag,
{
    prev: Op,
    #[derivative(Debug = "ignore")]
    f: F,
    init: S,
    #[derivative(Debug = "ignore")]
    states: HashMap<(K, T), S>,
}

impl<K, T, I, S, O, F, Op> Clone for RichMap<K, T, I, S, O, F, Op>
where
    K: Clone,
    S: Send + Clone,
    O: Send,
    F: Fn(&mut S, I) -> O + Send + Clone,
    Op: Operator<Out = WindowItem<K, T, I>>,
    T: WindowTag,
{
    fn clone(&self) -> Self {
        Self {
            prev: self.prev.clone(),
            f: self.f.clone(),
            init: self.init.clone(),
            states: Default::default(),
        }
    }
}

impl<K, T, I, S, O, F, Op> Display for RichMap<K, T, I, S, O, F, Op>
where
    S: Send + Clone,
    O: Send,
    F: Fn(&mut S, I) -> O + Send + Clone,
    Op: Operator<Out = WindowItem<K, T, I>>,
    T: WindowTag,
{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{} -> RichMap<{} -> {}>",
            self.prev,
            std::any::type_name::<I>(),
            std::any::type_name::<O>()
        )
    }
}

impl<K, T, I, S, O, F, Op> RichMap<K, T, I, S, O, F, Op>
where
    S: Send + Clone,
    O: Send,
    F: Fn(&mut S, I) -> O + Send + Clone,
    Op: Operator<Out = WindowItem<K, T, I>>,
    T: WindowTag,
{
    pub(super) fn new(prev: Op, init: S, f: F) -> Self {
        Self {
            prev,
            f,
            init,
            states: HashMap::new(),
        }
    }
}

impl<K, T, I, S, O, F, Op> Operator for RichMap<K, T, I, S, O, F, Op>
where
    K: DataKey,
    T: WindowTag + Data,
    I: Data,
    S: Data,
    O: Data,
    F: Fn(&mut S, I) -> O + Send + Clone,
    Op: Operator<Out = WindowItem<K, T, I>>,
{
    type Out = WindowItem<K, T, O>;

    fn setup(&mut self, metadata: &mut ExecutionMetadata) {
        self.prev.setup(metadata);
    }

    fn next(&mut self) -> StreamElement<Self::Out> {
        self.prev.next().map(|el| match el {
            WindowItem::Item { key, tag, item } => {
                let state = self
                    .states
                    .entry((key.clone(), tag.clone()))
                    .or_insert_with(|| self.init.clone());
                let item = (self.f)(state, item);
                WindowItem::Item { key, tag, item }
            }
            WindowItem::Close { key, tag } => {
                self.states.remove(&(key.clone(), tag.clone()));
                WindowItem::Close { key, tag }
            }
        })
    }

    fn structure(&self) -> BlockStructure {
        self.prev
            .structure()
            .add_operator(OperatorStructure::new::<Self::Out, _>(
                "StreamingWindowRichMap",
            ))
    }
}
