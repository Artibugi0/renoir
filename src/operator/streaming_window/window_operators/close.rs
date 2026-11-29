use std::fmt::Display;

use crate::{
    block::{BlockStructure, OperatorStructure},
    operator::{
        streaming_window::streamingwindow::{ChainTag, WindowItem, WindowTag},
        Data, DataKey, Operator, StreamElement,
    },
    ExecutionMetadata,
};
#[derive(Clone, Derivative)]
#[derivative(Debug)]
pub struct Close<K, T, I, Op>
where
    Op: Operator<Out = WindowItem<K, T, I>>,
    K: DataKey,
    T: WindowTag,
{
    prev: Op,
}

impl<K, T, I, Op> Display for Close<K, T, I, Op>
where
    Op: Operator<Out = WindowItem<K, T, I>>,
    K: DataKey,
    T: WindowTag,
{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Close")
    }
}

impl<K, T, I, Op> Close<K, T, I, Op>
where
    Op: Operator<Out = WindowItem<K, T, I>>,
    K: DataKey,
    T: WindowTag,
{
    pub(crate) fn new(prev: Op) -> Self {
        Close { prev }
    }
}

impl<K, T, I, Op> Operator for Close<K, ChainTag<T>, I, Op>
where
    Op: Operator<Out = WindowItem<K, ChainTag<T>, I>>,
    K: DataKey,
    T: WindowTag,
    I: Data,
{
    type Out = WindowItem<K, T, I>;

    fn setup(&mut self, metadata: &mut ExecutionMetadata) {
        self.prev.setup(metadata);
    }

    fn next(&mut self) -> StreamElement<Self::Out> {
        loop {
            match self.prev.next() {
                StreamElement::Item(WindowItem::Item { key, tag, item }) => {
                    return StreamElement::Item(WindowItem::Item {
                        key: key.clone(),
                        tag: tag.into_parent(),
                        item: item,
                    })
                }
                StreamElement::Timestamped(WindowItem::Item { key, tag, item }, ts) => {
                    return StreamElement::Timestamped(
                        WindowItem::Item {
                            key: key.clone(),
                            tag: tag.into_parent(),
                            item: item,
                        },
                        ts,
                    )
                }
                StreamElement::Item(WindowItem::Close { key, tag }) => {
                    if tag.is_parent_tag() {
                        return StreamElement::Item(WindowItem::new_close(key, tag.into_parent()));
                    }
                }
                StreamElement::Timestamped(WindowItem::Close { key, tag }, ts) => {
                    if tag.is_parent_tag() {
                        return StreamElement::Timestamped(
                            WindowItem::new_close(key, tag.into_parent()),
                            ts,
                        );
                    }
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
            .add_operator(OperatorStructure::new::<I, _>("StreamingWindow_Close"))
    }
}
