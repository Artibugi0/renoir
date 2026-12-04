use nanorand::{Rng, WyRand};

use super::super::*;
use crate::operator::{Data, StreamElement, Timestamp};

/// Session window on event time: a session ends when no item arrives for `gap`.
///
/// Two consecutive items belong to different sessions if their timestamps differ by at least
/// `gap`. Only available inside another window (`FirstClassWindowedStream::window`), where the
/// sessions are cut at the boundaries of the enclosing window.
/// shortcut: items must arrive in timestamp order (a late item extends the open session but never
/// reopens a closed one), and there is no `WindowDescription` for the non-streaming API.
#[derive(Clone)]
pub struct EventTimeSessionWindow {
    gap: Timestamp,
}

impl EventTimeSessionWindow {
    pub fn new(gap: Timestamp) -> Self {
        assert!(gap > 0, "session gap must be > 0");
        Self { gap }
    }
}

impl StreamingWindowDescription for EventTimeSessionWindow {
    type Tagger = EventTimeSessionTagger;

    fn build_tagger(&self) -> Self::Tagger {
        EventTimeSessionTagger {
            gap: self.gap,
            rng: WyRand::new(),
            open: None,
        }
    }
}

pub struct EventTimeSessionTagger {
    gap: Timestamp,
    rng: WyRand,
    /// Tag and timestamp of the last item of the open session.
    open: Option<(TagId, Timestamp)>,
}

impl Clone for EventTimeSessionTagger {
    fn clone(&self) -> Self {
        Self {
            gap: self.gap,
            rng: WyRand::new(),
            open: None,
        }
    }
}

impl EventTimeSessionTagger {
    /// Close the open session, stamping the close with the end of the session.
    fn close<I>(&mut self) -> Option<StreamElement<InnerWindowItem<TagId, I>>> {
        let (tag, last) = self.open.take()?;
        Some(StreamElement::Timestamped(
            InnerWindowItem::new_close(tag),
            last + self.gap,
        ))
    }
}

impl WindowTagger for EventTimeSessionTagger {
    fn tag<I: Data>(
        &mut self,
        el: StreamElement<InnerWindowItem<(), I>>,
    ) -> Vec<StreamElement<InnerWindowItem<TagId, I>>> {
        match el {
            StreamElement::Timestamped(InnerWindowItem::Item { item, .. }, ts) => {
                let mut ret = Vec::with_capacity(2);
                if self.open.is_some_and(|(_, last)| ts - last >= self.gap) {
                    ret.extend(self.close());
                }
                let (tag, last) = self.open.get_or_insert_with(|| (self.rng.generate(), ts));
                *last = (*last).max(ts);
                ret.push(StreamElement::Timestamped(
                    InnerWindowItem::new_item(*tag, item),
                    ts,
                ));
                ret
            }
            // no item can extend the session anymore
            StreamElement::Watermark(w)
                if self.open.is_some_and(|(_, last)| last + self.gap <= w) =>
            {
                self.close().into_iter().collect()
            }
            StreamElement::Timestamped(InnerWindowItem::Close { .. }, _)
            | StreamElement::FlushAndRestart
            | StreamElement::Terminate => self.close().into_iter().collect(),
            StreamElement::Item(_) => {
                panic!("Event time windows can only handle timestamped items!")
            }
            StreamElement::Watermark(_) | StreamElement::FlushBatch => Vec::new(),
        }
    }

    fn recycle(&self) -> bool {
        self.open.is_none()
    }
}
