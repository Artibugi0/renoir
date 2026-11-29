use std::fmt::Display;

#[cfg(feature = "timestamp")]
use crate::operator::Timestamp;
use crate::{
    block::{BlockStructure, OperatorStructure},
    operator::{
        streaming_window::streamingwindow::WindowItem, Data, DataKey, Operator, StreamElement,
    },
    ExecutionMetadata,
};

#[derive(Derivative)]
#[derivative(Debug)]
pub struct FlatMap<K, T, I, It, F, Op>
where
    Op: Operator<Out = WindowItem<K, T, I>>,
    It: IntoIterator,
    It::Item: Send,
    It::IntoIter: Send,
{
    prev: Op,
    f: F,
    #[derivative(Debug = "ignore")]
    frontiter: Option<(K, T, <It as IntoIterator>::IntoIter)>,
    timestamp: Option<Timestamp>,
}

impl<K, T, I, It, F, Op> Clone for FlatMap<K, T, I, It, F, Op>
where
    Op: Operator<Out = WindowItem<K, T, I>>,
    It: IntoIterator,
    It::Item: Send,
    It::IntoIter: Send,
    F: Fn(I) -> It + Clone + Send,
{
    fn clone(&self) -> Self {
        Self {
            prev: self.prev.clone(),
            f: self.f.clone(),
            frontiter: None,
            timestamp: self.timestamp,
        }
    }
}

impl<K, T, I, It, F, Op> Display for FlatMap<K, T, I, It, F, Op>
where
    Op: Operator<Out = WindowItem<K, T, I>>,
    It: IntoIterator,
    It::Item: Send,
    It::IntoIter: Send,
{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{} -> FlatMap<{} -> {}>",
            self.prev,
            std::any::type_name::<Op::Out>(),
            std::any::type_name::<It::Item>()
        )
    }
}

impl<K, T, I, It, F, Op> FlatMap<K, T, I, It, F, Op>
where
    Op: Operator<Out = WindowItem<K, T, I>>,
    It: IntoIterator,
    It::Item: Send,
    It::IntoIter: Send,
    T: Data,
{
    pub(super) fn new(prev: Op, f: F) -> Self {
        Self {
            prev,
            f,
            frontiter: None,
            timestamp: None,
        }
    }
}

impl<K, T, I, It, F, Op> Operator for FlatMap<K, T, I, It, F, Op>
where
    Op: Operator<Out = WindowItem<K, T, I>>,
    K: DataKey,
    T: Data,
    I: Data,
    It: IntoIterator,
    It::Item: Data,
    It::IntoIter: Send,
    F: Fn(I) -> It + Clone + Send,
{
    type Out = WindowItem<K, T, It::Item>;

    fn setup(&mut self, metadata: &mut ExecutionMetadata) {
        self.prev.setup(metadata);
    }

    fn next(&mut self) -> StreamElement<Self::Out> {
        loop {
            if let Some((ref key, ref tag, ref mut inner)) = self.frontiter {
                match inner.next() {
                    None => self.frontiter = None,
                    Some(inner_item) => match self.timestamp {
                        None => {
                            return StreamElement::Item(WindowItem::Item {
                                key: key.clone(),
                                tag: tag.clone(),
                                item: inner_item,
                            })
                        }
                        Some(ts) => {
                            return StreamElement::Timestamped(
                                WindowItem::Item {
                                    key: key.clone(),
                                    tag: tag.clone(),
                                    item: inner_item,
                                },
                                ts,
                            )
                        }
                    },
                }
            }
            match self.prev.next() {
                StreamElement::Item(WindowItem::Item { key, tag, item }) => {
                    self.timestamp = None;
                    self.frontiter = Some((key, tag, (self.f)(item).into_iter()))
                }
                StreamElement::Timestamped(WindowItem::Item { key, tag, item }, ts) => {
                    self.timestamp = Some(ts);
                    self.frontiter = Some((key, tag, (self.f)(item).into_iter()))
                }
                StreamElement::Item(WindowItem::Close { key, tag }) => {
                    self.timestamp = None;
                    return StreamElement::Item(WindowItem::Close { key, tag });
                }
                StreamElement::Timestamped(WindowItem::Close { key, tag }, ts) => {
                    self.timestamp = Some(ts);
                    return StreamElement::Timestamped(WindowItem::Close { key, tag }, ts);
                }
                StreamElement::Watermark(ts) => return StreamElement::Watermark(ts),
                StreamElement::FlushBatch => return StreamElement::FlushBatch,
                StreamElement::Terminate => return StreamElement::Terminate,
                StreamElement::FlushAndRestart => return StreamElement::FlushAndRestart,
            }
        }
    }

    fn structure(&self) -> BlockStructure {
        self.prev
            .structure()
            .add_operator(OperatorStructure::new::<It::Item, _>(
                "StreamingWindow_FlatMap",
            ))
    }
}
