use crate::operator::streaming_window::filter::Filter;
use crate::operator::streaming_window::flat_map::FlatMap;
use crate::operator::streaming_window::flatten::Flatten;
use crate::operator::streaming_window::map::Map;
use crate::operator::streaming_window::rich_map::RichMap;
use crate::operator::streaming_window::window_operators::close::Close;
use crate::operator::streaming_window::window_operators::count::Count;
use crate::operator::streaming_window::window_operators::fold::Fold;
use crate::operator::window::StreamingWindowDescription;
use crate::operator::{Data, DataKey};
use crate::stream::Stream;
use crate::KeyedStream;
use std::hash::Hash;
use std::marker::PhantomData;
use std::ops::AddAssign;

use crate::operator::Operator;

pub type TagId = u64;

#[derive(Clone, Debug)]
pub enum WindowItem<K, T, I> {
    Item { key: K, tag: T, item: I },
    Close { key: K, tag: T },
}

impl<K, T, I> WindowItem<K, T, I> {
    pub fn new_item(key: K, tag: T, item: I) -> Self {
        Self::Item { key, tag, item }
    }

    pub fn new_close(key: K, tag: T) -> Self {
        Self::Close { key, tag }
    }

    pub fn key(&self) -> &K {
        match self {
            WindowItem::Item { key, .. } => key,
            WindowItem::Close { key, .. } => key,
        }
    }

    pub fn tag(&self) -> &T {
        match self {
            WindowItem::Item { tag, .. } => tag,
            WindowItem::Close { tag, .. } => tag,
        }
    }

    pub fn map<O>(self, f: impl FnOnce(I) -> O) -> WindowItem<K, T, O> {
        match self {
            WindowItem::Item { key, tag, item } => WindowItem::Item {
                key,
                tag,
                item: (f)(item),
            },
            WindowItem::Close { key, tag } => WindowItem::Close { key, tag },
        }
    }

    pub fn strip(self) -> InnerWindowItem<(), I> {
        match self {
            WindowItem::Item { item, .. } => InnerWindowItem::Item { tag: (), item },
            WindowItem::Close { .. } => InnerWindowItem::Close { tag: () },
        }
    }
}

impl<K, T, I> WindowItem<K, ChainTag<T>, I> {
    pub fn from_parts(key: K, parent_tag: T, inner: InnerWindowItem<TagId, I>) -> Self {
        match inner {
            InnerWindowItem::Item { tag, item } => Self::Item {
                key,
                tag: ChainTag::new(parent_tag, tag),
                item,
            },
            InnerWindowItem::Close { tag } => Self::Close {
                key,
                tag: ChainTag::new(parent_tag, tag),
            },
        }
    }
}

#[derive(Clone)]
pub enum InnerWindowItem<T, I> {
    Item { tag: T, item: I },
    Close { tag: T },
}

impl<T, I> InnerWindowItem<T, I> {
    pub fn new_item(tag: T, item: I) -> Self {
        Self::Item { tag, item }
    }

    pub fn new_close(tag: T) -> Self {
        Self::Close { tag }
    }

    pub fn tag(&self) -> &T {
        match self {
            InnerWindowItem::Item { tag, .. } => tag,
            InnerWindowItem::Close { tag } => tag,
        }
    }

    pub fn map<O>(self, f: impl FnOnce(I) -> O) -> InnerWindowItem<T, O> {
        match self {
            InnerWindowItem::Item { tag, item } => InnerWindowItem::Item {
                tag,
                item: (f)(item),
            },
            InnerWindowItem::Close { tag } => InnerWindowItem::Close { tag },
        }
    }
}

pub trait WindowTag: Eq + Hash + Clone + Send {
    type Parent;

    fn get_parent(&self) -> &Self::Parent;
    fn into_parent(self) -> Self::Parent;
}

/// Tag of a window nested inside the window tagged `parent`.
///
/// `value` is `None` for the tag of the enclosing window itself: a `Close` with such a tag means
/// that the window `parent` is closed, and it is forwarded after all the closes of its sub-windows.
#[derive(PartialEq, Eq, Hash, Clone)]
pub struct ChainTag<P> {
    parent: P,
    value: Option<TagId>,
}

impl<P> ChainTag<P> {
    pub fn new(parent: P, value: TagId) -> Self {
        Self {
            parent,
            value: Some(value),
        }
    }

    pub fn parent_tag(parent: P) -> Self {
        Self {
            parent,
            value: None,
        }
    }

    pub fn is_parent_tag(&self) -> bool {
        self.value.is_none()
    }
}

#[derive(PartialEq, Eq, Hash, Clone)]
pub struct NoTag;

impl WindowTag for NoTag {
    type Parent = NoTag;

    fn get_parent(&self) -> &Self::Parent {
        &NoTag
    }

    fn into_parent(self) -> Self::Parent {
        NoTag
    }
}

impl<P: WindowTag> WindowTag for ChainTag<P> {
    type Parent = P;

    fn get_parent(&self) -> &Self::Parent {
        &self.parent
    }

    fn into_parent(self) -> Self::Parent {
        self.parent
    }
}

pub struct FirstClassWindowedStream<Op, T>(Stream<Op>, PhantomData<T>)
where
    Op: Operator;

impl<Op, T> FirstClassWindowedStream<Op, T>
where
    Op: Operator,
{
    pub(crate) fn new(stream: Stream<Op>) -> Self {
        FirstClassWindowedStream(stream, PhantomData)
    }
}

impl<Op, T1> FirstClassWindowedStream<Op, T1>
where
    Op: Operator,
{
    pub(crate) fn add_operator<T2, Op2, GetOp>(
        self,
        get_operator: GetOp,
    ) -> FirstClassWindowedStream<Op2, T2>
    where
        Op2: Operator,
        GetOp: FnOnce(Op) -> Op2,
    {
        FirstClassWindowedStream(self.0.add_operator(get_operator), PhantomData)
    }
}

//qui si implementano i metodi che fanno uscire lo stream dal contesto di FirstClass (Close + Riduttori)
impl<K, I, Op, T> FirstClassWindowedStream<Op, T>
where
    Op: Operator<Out = WindowItem<K, ChainTag<NoTag>, I>>,
    K: DataKey,
    I: Data,
{
    pub(crate) fn add_operator_and_close<O, Op2, GetOp>(
        self,
        get_operator: GetOp,
    ) -> KeyedStream<impl Operator<Out = (K, O)>>
    where
        Op2: Operator<Out = WindowItem<K, NoTag, O>> + 'static,
        GetOp: FnOnce(Op) -> Op2,
        O: Data,
    {
        let new_s = self.0.add_operator(get_operator).flat_map(|w| match w {
            WindowItem::Item { key, item, .. } => Some((key, item)),
            WindowItem::Close { .. } => {
                tracing::debug!("ignoring window close");
                None
            }
        });
        KeyedStream(new_s)
    }
}

impl<K, I, Op> FirstClassWindowedStream<Op, ChainTag<NoTag>>
where
    Op: Operator<Out = WindowItem<K, ChainTag<NoTag>, I>> + 'static,
    K: DataKey,
    I: Data,
{
    pub fn fold<O, F>(self, init: O, f: F) -> KeyedStream<impl Operator<Out = (K, O)>>
    where
        O: Data,
        F: Fn(&mut O, I) + Data + 'static,
    {
        self.add_operator_and_close(|prev| Fold::new(prev, init, f))
    }
    pub fn count(self) -> KeyedStream<impl Operator<Out = (K, u64)>>
where {
        self.add_operator_and_close(|prev| Count::new(prev))
    }
    pub fn sum(self) -> KeyedStream<impl Operator<Out = (K, I)>>
    where
        I: Default + AddAssign,
    {
        self.add_operator_and_close(|prev| Fold::new(prev, I::default(), |acc, x| *acc += x))
    }
    /// Mean of the items of each window.
    pub fn avg(self) -> KeyedStream<impl Operator<Out = (K, f64)>>
    where
        I: Into<f64>,
    {
        self.add_operator_and_close(|prev| {
            let fold = Fold::new(prev, (0f64, 0u64), |(sum, n), x: I| {
                *sum += x.into();
                *n += 1;
            });
            Map::new(fold, |(sum, n)| sum / n as f64)
        })
    }
    pub fn max(self) -> KeyedStream<impl Operator<Out = (K, I)>>
    where
        I: Ord,
    {
        self.add_operator_and_close(|prev| {
            let fold = Fold::new(prev, None, |acc: &mut Option<I>, x: I| {
                *acc = acc.take().max(Some(x));
            });
            Map::new(fold, |max: Option<I>| max.expect("Window is empty!"))
        })
    }
    pub fn close(self) -> KeyedStream<impl Operator<Out = (K, I)>>
where {
        self.add_operator_and_close(|prev| Close::new(prev))
    }
}

//qui si implementano i metodi che chiudono una finestra ma ci mantengono nel contesto (risaliamo di un livello di profondità) (Riduttori)
impl<K, T, I, Op> FirstClassWindowedStream<Op, ChainTag<ChainTag<T>>>
where
    Op: Operator<Out = WindowItem<K, ChainTag<ChainTag<T>>, I>>,
    I: Data,
    K: DataKey,
    T: WindowTag,
{
    pub fn fold<O, F>(
        self,
        init: O,
        f: F,
    ) -> FirstClassWindowedStream<impl Operator<Out = WindowItem<K, ChainTag<T>, O>>, ChainTag<T>>
    where
        O: Data,
        F: Fn(&mut O, I) + Send + Clone + 'static,
    {
        self.add_operator(|prev| Fold::new(prev, init, f))
    }

    pub fn count(
        self,
    ) -> FirstClassWindowedStream<impl Operator<Out = WindowItem<K, ChainTag<T>, u64>>, ChainTag<T>>
    {
        self.add_operator(|prev| Count::new(prev))
    }

    pub fn sum(
        self,
    ) -> FirstClassWindowedStream<impl Operator<Out = WindowItem<K, ChainTag<T>, I>>, ChainTag<T>>
    where
        I: Default + AddAssign,
    {
        self.add_operator(|prev| Fold::new(prev, I::default(), |acc, x| *acc += x))
    }
    /// Mean of the items of each window.
    pub fn avg(
        self,
    ) -> FirstClassWindowedStream<impl Operator<Out = WindowItem<K, ChainTag<T>, f64>>, ChainTag<T>>
    where
        I: Into<f64>,
    {
        self.add_operator(|prev| {
            let fold = Fold::new(prev, (0f64, 0u64), |(sum, n), x: I| {
                *sum += x.into();
                *n += 1;
            });
            Map::new(fold, |(sum, n)| sum / n as f64)
        })
    }
    pub fn max(
        self,
    ) -> FirstClassWindowedStream<impl Operator<Out = WindowItem<K, ChainTag<T>, I>>, ChainTag<T>>
    where
        I: Ord,
        T: 'static,
        Op: 'static,
    {
        self.add_operator(|prev| {
            let fold = Fold::new(prev, None, |acc: &mut Option<I>, x: I| {
                *acc = acc.take().max(Some(x));
            });
            FlatMap::new(fold, |max: Option<I>| max)
        })
    }

    pub fn close(
        self,
    ) -> FirstClassWindowedStream<impl Operator<Out = WindowItem<K, ChainTag<T>, I>>, ChainTag<T>>
    {
        self.add_operator(|prev| Close::new(prev))
    }
}

//qui si implementano i metodi che non modificano la profondità della finestra (Modificatori)
impl<K, T, I, Op> FirstClassWindowedStream<Op, T>
where
    Op: Operator<Out = WindowItem<K, T, I>> + 'static,
    I: Data,
    T: Data,
    K: DataKey,
{
    //filter è un'operazione non di riduzione ma di modifica degli elementi della finestra, dunque rimaniamo nel contesto
    pub fn filter<F>(
        self,
        predicate: F,
    ) -> FirstClassWindowedStream<impl Operator<Out = WindowItem<K, T, I>>, T>
    where
        F: Fn(&I) -> bool + Clone + Send + 'static,
    {
        self.add_operator(|prev| Filter::new(prev, predicate))
    }

    pub fn map<O: Data, F>(
        self,
        f: F,
    ) -> FirstClassWindowedStream<impl Operator<Out = WindowItem<K, T, O>>, T>
    where
        F: Fn(I) -> O + Send + Clone + 'static,
    {
        self.add_operator(|prev| Map::new(prev, f))
    }

    /// Like `map`, with a state that is reset (cloned from `init`) for every window.
    pub fn rich_map<S: Data, O: Data, F>(
        self,
        init: S,
        f: F,
    ) -> FirstClassWindowedStream<impl Operator<Out = WindowItem<K, T, O>>, T>
    where
        T: WindowTag,
        F: Fn(&mut S, I) -> O + Send + Clone + 'static,
    {
        self.add_operator(|prev| RichMap::new(prev, init, f))
    }

    pub fn flatten(
        self,
    ) -> FirstClassWindowedStream<impl Operator<Out = WindowItem<K, T, <I as IntoIterator>::Item>>, T>
    where
        I: IntoIterator,
        <I as IntoIterator>::IntoIter: Data,
        <I as IntoIterator>::Item: Data,
    {
        self.add_operator(|prev| Flatten::new(prev))
    }

    pub fn flat_map<It, F>(
        self,
        f: F,
    ) -> FirstClassWindowedStream<
        impl Operator<Out = WindowItem<K, T, <It as IntoIterator>::Item>>,
        T,
    >
    where
        It: IntoIterator,
        It::IntoIter: Send,
        It::Item: Data,
        F: Fn(I) -> It + Clone + Send + 'static,
    {
        self.add_operator(|prev| FlatMap::new(prev, f))
    }

    pub fn inspect<F>(
        self,
        f: F,
    ) -> FirstClassWindowedStream<impl Operator<Out = WindowItem<K, T, I>>, T>
    where
        F: FnMut(&Op::Out) + Send + Clone + 'static,
    {
        FirstClassWindowedStream(self.0.inspect(f), PhantomData)
    }
}
//Nested Windowing

pub struct FirstClassWindowedWithDescr<Op, T, W>
where
    Op: Operator,
{
    pub(crate) inner: FirstClassWindowedStream<Op, T>,
    pub(crate) descr: W,
}

impl<K, T, I, Op> FirstClassWindowedStream<Op, T>
where
    Op: Operator<Out = WindowItem<K, T, I>>,
    I: Data,
{
    pub fn window<W: StreamingWindowDescription>(
        self,
        descr: W,
    ) -> FirstClassWindowedWithDescr<Op, T, W> {
        FirstClassWindowedWithDescr { inner: self, descr }
    }
}
