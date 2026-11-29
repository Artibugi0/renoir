use std::fmt::Display;

#[cfg(feature = "timestamp")]
use crate::operator::{StreamElement, Timestamp};
use crate::{
    block::OperatorStructure,
    operator::{streaming_window::streamingwindow::WindowItem, Data, DataKey, Operator},
};

#[derive(Derivative)]
#[derivative(Debug)]
pub struct Flatten<K, T, I, Op>
where
    Op: Operator<Out = WindowItem<K, T, I>>,
    I: IntoIterator,
    I::Item: Send,
    I::IntoIter: Send,
{
    prev: Op,
    #[derivative(Debug = "ignore")]
    frontiter: Option<(K, T, I::IntoIter)>,
    timestamp: Option<Timestamp>,
}

impl<K, T, I, Op: Clone> Clone for Flatten<K, T, I, Op>
where
    Op: Operator<Out = WindowItem<K, T, I>>,
    I: IntoIterator,
    I::Item: Send,
    I::IntoIter: Send,
{
    fn clone(&self) -> Self {
        Self {
            prev: self.prev.clone(),
            frontiter: Default::default(),
            timestamp: Default::default(),
        }
    }
}

impl<K, T, I, Op> Display for Flatten<K, T, I, Op>
where
    Op: Operator<Out = WindowItem<K, T, I>>,
    I: IntoIterator,
    I::Item: Send,
    I::IntoIter: Send,
{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{} -> Flatten<{}>",
            self.prev,
            std::any::type_name::<Op::Out>(),
        )
    }
}

impl<K, T, I, Op> Flatten<K, T, I, Op>
where
    K: DataKey,
    I: Data,
    I: IntoIterator,
    I::Item: Send,
    I::IntoIter: Send,
    Op: Operator<Out = WindowItem<K, T, I>>,
{
    pub(super) fn new(prev: Op) -> Self {
        Self {
            prev,
            frontiter: None,
            #[cfg(feature = "timestamp")]
            timestamp: None,
        }
    }
}

impl<K, T, I, Op> Operator for Flatten<K, T, I, Op>
where
    K: DataKey,
    T: Send + Clone,
    I: Data,
    I: IntoIterator,
    I::Item: Send,
    I::IntoIter: Send,
    Op: Operator<Out = WindowItem<K, T, I>>,
{
    type Out = WindowItem<K, T, I::Item>;

    fn setup(&mut self, metadata: &mut crate::ExecutionMetadata) {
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
                    self.frontiter = Some((key, tag, item.into_iter()));
                }
                StreamElement::Timestamped(WindowItem::Item { key, tag, item }, ts) => {
                    self.timestamp = Some(ts);
                    self.frontiter = Some((key, tag, item.into_iter()));
                }
                StreamElement::Item(WindowItem::Close { key, tag }) => {
                    return StreamElement::Item(WindowItem::Close { key, tag });
                }
                StreamElement::Timestamped(WindowItem::Close { key, tag }, ts) => {
                    return StreamElement::Timestamped(WindowItem::Close { key, tag }, ts);
                }
                StreamElement::Watermark(ts) => return StreamElement::Watermark(ts),
                StreamElement::FlushBatch => return StreamElement::FlushBatch,
                StreamElement::Terminate => return StreamElement::Terminate,
                StreamElement::FlushAndRestart => return StreamElement::FlushAndRestart,
            }
        }
    }

    fn structure(&self) -> crate::block::BlockStructure {
        self.prev
            .structure()
            .add_operator(OperatorStructure::new::<Self::Out, _>(
                "StreamingWindow_Flatten",
            ))
    }
}
