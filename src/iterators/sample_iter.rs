use crate::common::Sample;
use crate::series::chunks::{ChimpChunkIterator, GorillaChunkIterator};

#[derive(Default)]
pub enum SampleIter<'a> {
    Slice(std::slice::Iter<'a, Sample>),
    Gorilla(GorillaChunkIterator<'a>),
    Chimp(ChimpChunkIterator<'a>),
    /// A chunk whose iterator type cannot be named here.
    ///
    /// A [`BlockChunk`](crate::series::chunks::BlockChunk) composes an iterator out of its
    /// two column codecs, so the type depends on both - and they are type parameters this
    /// enum does not carry. Boxing keeps the read lazy, which is the whole point of the
    /// block layer's paged decode, for a virtual call per sample on a path that was
    /// already doing codec work per sample.
    Boxed(Box<dyn Iterator<Item = Sample> + 'a>),
    #[default]
    Empty,
}

impl<'a> SampleIter<'a> {
    pub fn slice(slice: &'a [Sample]) -> Self {
        let iter = slice.iter();
        SampleIter::Slice(iter)
    }
}

impl Iterator for SampleIter<'_> {
    type Item = Sample;

    fn next(&mut self) -> Option<Self::Item> {
        match self {
            SampleIter::Slice(slice) => slice.next().copied(),
            SampleIter::Gorilla(iter) => iter.next(),
            SampleIter::Chimp(iter) => iter.next(),
            SampleIter::Boxed(iter) => iter.next(),
            SampleIter::Empty => None,
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        match self {
            SampleIter::Slice(slice) => slice.size_hint(),
            SampleIter::Gorilla(iter) => iter.size_hint(),
            SampleIter::Chimp(iter) => iter.size_hint(),
            SampleIter::Boxed(iter) => iter.size_hint(),
            SampleIter::Empty => (0, Some(0)),
        }
    }

    /// Dispatch on the variant once, then let the inner iterator drive the loop. Without
    /// this, `for_each`/`collect`/`extend` re-match the variant on every sample, which
    /// costs a slice-backed scan more than the copy it avoids.
    fn fold<B, F>(self, init: B, f: F) -> B
    where
        F: FnMut(B, Self::Item) -> B,
    {
        match self {
            SampleIter::Slice(slice) => slice.copied().fold(init, f),
            SampleIter::Gorilla(iter) => iter.fold(init, f),
            SampleIter::Chimp(iter) => iter.fold(init, f),
            SampleIter::Boxed(iter) => iter.fold(init, f),
            SampleIter::Empty => init,
        }
    }
}
