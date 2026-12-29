//! Chain response envelopes backed by the transport's exact JSON budget.
use hacash_api::{Output, PageBudget};
use serde::Serialize;
use serde_json::{json, Value};
use sys::Ret;

pub struct Page<T = Value, Cursor = Value>(hacash_api::Page<T, Cursor>);

impl<T: Serialize + Into<Value>, Cursor: Serialize + Into<Value>> Page<T, Cursor> {
    pub fn new(height: u64, size: impl Into<PageBudget>) -> Self {
        let response = json!({"ret":0,"latest_height":height,"list":[],"next_cursor":null});
        Self::with_response(response, size)
    }

    pub fn with_response(response: Value, size: impl Into<PageBudget>) -> Self {
        Self(hacash_api::Page::with_response(response, size))
    }

    pub fn len(&self) -> usize {
        self.0.len()
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub fn push(&mut self, item: T, next: Cursor) -> Ret<bool> {
        self.0.push(item, next)
    }

    pub fn finish_at(self, next: Cursor) -> Ret<Output> {
        self.0.finish_at(next)
    }

    pub fn finish(self) -> Ret<Output> {
        self.0.finish()
    }
}
