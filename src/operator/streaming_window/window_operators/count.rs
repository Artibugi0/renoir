use crate::{
    block::{BlockStructure, OperatorStructure},
    operator::{
        streaming_window::streamingwindow::{ChainTag, WindowItem, WindowTag},
        Data, DataKey, Operator, StreamElement, Timestamp,
    },
    ExecutionMetadata,
};
use std::{collections::HashMap, fmt::Display};

#[derive(Clone, Derivative)]
#[derivative(Debug)]
pub struct Count<K, T, I, Op>
where
    Op: Operator<Out = WindowItem<K, T, I>>,
    K: DataKey,
    T: WindowTag,
{
    prev: Op,
    window_counts: HashMap<(K, T), (u64, Option<Timestamp>)>,
    received_end: bool,
    received_end_iter: bool,
}
impl<K, T, I, Op> Display for Count<K, T, I, Op>
where
    Op: Operator<Out = WindowItem<K, T, I>>,
    K: DataKey,
    T: WindowTag,
{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{} -> StreamingWindow_Count<{}>",
            self.prev,
            std::any::type_name::<I>(),
        )
    }
}

impl<K, T, I, Op> Count<K, T, I, Op>
where
    Op: Operator<Out = WindowItem<K, T, I>>,
    K: DataKey,
    T: WindowTag,
    I: Data,
{
    pub(crate) fn new(prev: Op) -> Self {
        Count {
            prev,
            window_counts: HashMap::new(),
            received_end: false,
            received_end_iter: false,
        }
    }

    fn increment(&mut self, key: K, tag: T, ts: Option<Timestamp>) {
        let (window_count, window_count_ts) = self
            .window_counts
            .entry((key, tag))
            .or_insert_with(|| (0, None));
        if let Some(ts) = ts {
            *window_count_ts = Some(window_count_ts.unwrap_or(ts).max(ts));
        }
        *window_count += 1;
    }
}
/// Output element for a finished window: the item moves up to the parent window.
fn emit<K, T: WindowTag>(
    key: K,
    tag: T,
    count: u64,
    count_ts: Option<Timestamp>,
) -> StreamElement<WindowItem<K, T::Parent, u64>> {
    let el = WindowItem::new_item(key, tag.into_parent(), count);
    StreamElement::new_item(el, count_ts)
}

impl<K, T, I, Op> Count<K, ChainTag<T>, I, Op>
where
    Op: Operator<Out = WindowItem<K, ChainTag<T>, I>>,
    K: DataKey,
    T: WindowTag,
{
    fn close(
        &mut self,
        key: K,
        tag: ChainTag<T>,
        ts: Option<Timestamp>,
    ) -> Option<StreamElement<WindowItem<K, T, u64>>> {
        if tag.is_parent_tag() {
            // the sub-windows that were not closed are the ones the window definition dropped
            // shortcut: scans all the counters, index them by parent tag if this gets hot
            self.window_counts
                .retain(|(k, t), _| !(*k == key && t.get_parent() == tag.get_parent()));
            let close = WindowItem::new_close(key, tag.into_parent());
            return Some(StreamElement::new_item(close, ts));
        }
        let (window_count, window_count_ts) =
            self.window_counts.remove(&(key.clone(), tag.clone()))?;
        Some(emit(key, tag, window_count, ts.or(window_count_ts)))
    }
}

impl<K, T, I, Op> Operator for Count<K, ChainTag<T>, I, Op>
where
    Op: Operator<Out = WindowItem<K, ChainTag<T>, I>>,
    K: DataKey,
    T: WindowTag,
    I: Data,
{
    type Out = WindowItem<K, T, u64>;

    fn setup(&mut self, metadata: &mut ExecutionMetadata) {
        self.prev.setup(metadata);
    }

    fn next(&mut self) -> StreamElement<Self::Out> {
        while !self.received_end {
            match self.prev.next() {
                StreamElement::Item(WindowItem::Item { key, tag, item: _ }) => {
                    self.increment(key, tag, None);
                }
                StreamElement::Timestamped(WindowItem::Item { key, tag, item: _ }, ts) => {
                    self.increment(key, tag, Some(ts));
                }
                StreamElement::Item(WindowItem::Close { key, tag }) => {
                    if let Some(el) = self.close(key, tag, None) {
                        return el;
                    }
                }
                StreamElement::Timestamped(WindowItem::Close { key, tag }, ts) => {
                    if let Some(el) = self.close(key, tag, Some(ts)) {
                        return el;
                    }
                }
                StreamElement::Terminate => self.received_end = true,
                StreamElement::FlushAndRestart => {
                    self.received_end = true;
                    self.received_end_iter = true;
                }
                StreamElement::Watermark(ts) => return StreamElement::Watermark(ts),
                // this block won't send anything until the stream ends
                StreamElement::FlushBatch => {}
            }
        }
        self.window_counts.clear();

        // the end was not really the end... just the end of one iteration!
        if self.received_end_iter {
            self.received_end_iter = false;
            self.received_end = false;
            return StreamElement::FlushAndRestart;
        }

        StreamElement::Terminate
    }

    fn structure(&self) -> BlockStructure {
        self.prev
            .structure()
            .add_operator(OperatorStructure::new::<u64, _>("StreamingWindow_Count"))
    }
}
