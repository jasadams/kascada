//! Disposable fixed recent descriptors; original segments remain authoritative.
use std::ops::Index;

pub(super) struct History<T> {
    slots: Vec<Option<T>>,
    start: usize,
}
impl<T> History<T> {
    pub(super) fn new(slots: Vec<Option<T>>) -> Self {
        Self { slots, start: 0 }
    }
    #[cfg(test)]
    pub(super) fn as_ptr(&self) -> *const Option<T> {
        self.slots.as_ptr()
    }
    #[cfg(test)]
    pub(super) fn capacity(&self) -> usize {
        self.slots.capacity()
    }
    pub(super) fn len(&self) -> usize {
        self.slots.len()
    }
    pub(super) fn is_empty(&self) -> bool {
        self.slots.is_empty()
    }
    pub(super) fn last(&self) -> Option<&T> {
        (!self.is_empty()).then(|| &self[self.len() - 1])
    }
    pub(super) fn push(&mut self, value: T) {
        if self.len() < super::HISTORY_GROUPS {
            self.slots.push(Some(value));
        } else {
            // One fixed record, containing no file/task/producer ownership.
            self.slots[self.start] = Some(value);
            self.start = (self.start + 1) % self.len();
        }
    }
}
impl<T> Index<usize> for History<T> {
    type Output = T;
    fn index(&self, index: usize) -> &T {
        assert!(index < self.len());
        self.slots[(self.start + index) % self.len()]
            .as_ref()
            .unwrap()
    }
}
pub(super) struct IntoIter<T> {
    history: History<T>,
    next: usize,
}
impl<T> Iterator for IntoIter<T> {
    type Item = T;
    fn next(&mut self) -> Option<T> {
        if self.next == self.history.len() {
            return None;
        }
        let index = (self.history.start + self.next) % self.history.len();
        self.next += 1;
        self.history.slots[index].take()
    }
}
impl<T> IntoIterator for History<T> {
    type Item = T;
    type IntoIter = IntoIter<T>;
    fn into_iter(self) -> Self::IntoIter {
        IntoIter {
            history: self,
            next: 0,
        }
    }
}
