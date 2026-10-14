//! Narrow activated Kafka discovery surface. No partition mutation or file I/O.
use crate::{bootstrap::Listener, identity::TopicId, routing::Binding};
pub(crate) mod codec;
pub(crate) mod fetch;
pub(crate) mod fetch_session;
pub(crate) mod positions;
pub(crate) mod produce;
#[cfg(test)]
mod tests;

pub const APIS: &[(i16, i16, i16)] = &[
    (3, 8, 8),
    (18, 0, 3),
    (0, 7, 7),
    (2, 4, 4),
    (23, 3, 3),
    (1, 11, 11),
];
pub(crate) struct Topic {
    pub name: String,
    pub id: TopicId,
    pub internal: bool,
    pub routes: Vec<Binding>,
    pub route_start: usize,
}
pub(crate) struct Discovery {
    pub broker: i32,
    pub fetch: fetch_session::Cache,
    pub cluster: String,
    pub topics: Vec<Topic>,
    pub _credit: crate::resources::Lease,
}
pub(crate) struct Metadata<'a> {
    pub discovery: &'a Discovery,
    pub listener: &'a Listener,
    /// One bounded result per exact stable route; refusal never advertises a leader.
    pub availability: Option<&'a [bool]>,
}
