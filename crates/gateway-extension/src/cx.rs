//! Per-request context shared down the extension list. The host owns
//! and populates it; extensions read it.

use std::sync::Arc;

use bytes::BytesMut;

/// Per-request context: host-populated state extensions read through
/// the accessors.
pub struct Cx {
    request_buffer: Option<BytesMut>,
    matched_path_prefix: Option<Arc<str>>,
    request_host: Option<Arc<str>>,
}

impl Cx {
    pub fn new() -> Self {
        Self {
            request_buffer: None,
            matched_path_prefix: None,
            request_host: None,
        }
    }

    /// The request body accumulated so far. `Some` exactly when a
    /// instance declared `Buffer`: during body hooks it includes the
    /// current chunk, and it is complete once `end_of_stream` was
    /// delivered. `None` on requests whose instances stream — nothing is
    /// retained for them. A borrow, not an owned handle: the buffer
    /// is still growing while hooks run, so an extension that wants
    /// to keep bytes copies them.
    ///
    /// During [`crate::extension::Extension::select`] the drained
    /// body travels in the `Held` argument instead, and this reads
    /// `None`.
    pub fn request_buffer(&self) -> Option<&[u8]> {
        self.request_buffer.as_deref()
    }

    /// Append a chunk to the request accumulation, creating it on
    /// first use. Written by the body gate only.
    pub fn append_request_buffer(&mut self, chunk: &[u8]) {
        self.request_buffer
            .get_or_insert_with(BytesMut::new)
            .extend_from_slice(chunk);
    }

    /// Take the accumulated request body, leaving the accessor
    /// `None`. The gate calls this once, after end-of-stream, to
    /// forward the bytes without a copy.
    pub fn take_request_buffer(&mut self) -> Option<BytesMut> {
        self.request_buffer.take()
    }

    /// The `PathPrefix` the route matched on, when it matched by
    /// prefix.
    pub fn matched_path_prefix(&self) -> Option<&str> {
        self.matched_path_prefix.as_deref()
    }

    /// The request's host, with any port stripped.
    pub fn request_host(&self) -> Option<&str> {
        self.request_host.as_deref()
    }

    pub fn set_matched_path_prefix(&mut self, prefix: Option<&str>) {
        self.matched_path_prefix = prefix.map(Arc::from);
    }

    pub fn set_request_host(&mut self, host: Option<&str>) {
        self.request_host = host.map(Arc::from);
    }
}

impl Default for Cx {
    fn default() -> Self {
        Self::new()
    }
}
