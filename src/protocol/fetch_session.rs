//! Broker-owned bounded incremental Fetch metadata; no partition state lives here.
use super::fetch::{Fetch, Metadata, PARTITIONS};
use crate::{
    resources::{Capacity, Count, Lease, Pool},
    runtime::ShardContext,
};
use std::{
    mem::size_of,
    sync::Mutex,
    time::{Duration, Instant},
};
#[derive(Clone, Copy)]
pub(crate) struct Partition {
    name: [u8; 249],
    len: u8,
    pub index: i32,
    pub epoch: i32,
    pub offset: i64,
    pub max_bytes: i32,
    pub previous: Option<Metadata>,
}
impl Partition {
    pub fn topic(&self) -> &str {
        std::str::from_utf8(&self.name[..usize::from(self.len)]).expect("decoded UTF8")
    }
}
struct Entry {
    id: i32,
    epoch: i32,
    touched: Instant,
    busy: bool,
    generation: u64,
    parts: Vec<Partition>,
    _credit: Lease,
    _count: Lease,
}
struct State {
    entries: Vec<Entry>,
    next: i32,
    generation: u64,
}
pub(crate) struct Cache {
    state: Mutex<State>,
    _credit: Lease,
}
fn parts(ctx: &ShardContext) -> Result<(Vec<Partition>, Lease), i16> {
    let credit = ctx
        .memory()
        .pool(Pool::Response)
        .try_reserve(Capacity::new(
            (PARTITIONS * size_of::<Partition>() + size_of::<Plan<'_>>() + size_of::<Entry>())
                as u64,
            1,
        ))
        .map_err(|_| 89i16)?;
    let mut parts = Vec::new();
    parts.try_reserve_exact(PARTITIONS).map_err(|_| 89i16)?;
    Ok((parts, credit))
}
impl Cache {
    pub fn new(
        budget: &crate::resources::Budget,
        capacity: usize,
    ) -> Result<Self, crate::runtime::WorkerError> {
        let credit = budget
            .try_reserve(Capacity::new(
                (capacity * size_of::<Entry>() + size_of::<Self>()) as u64,
                1,
            ))
            .map_err(|e| crate::runtime::WorkerError(e.to_string()))?;
        let mut entries = Vec::new();
        entries
            .try_reserve_exact(capacity)
            .map_err(|e| crate::runtime::WorkerError(e.to_string()))?;
        Ok(Self {
            state: Mutex::new(State {
                entries,
                next: 1,
                generation: 0,
            }),
            _credit: credit,
        })
    }
    pub fn begin<'a>(&'a self, ctx: &ShardContext, request: &Fetch<'_>) -> Result<Plan<'a>, i16> {
        let (mut work, credit) = parts(ctx)?;
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let now = Instant::now();
        let idle = Duration::from_millis(ctx.config().raw().limits.fetch_idle_ms);
        state
            .entries
            .retain(|e| e.busy || now.duration_since(e.touched) < idle);
        if request.invalid {
            return Err(42);
        }
        let full = request.epoch <= 0;
        if full && request.id != 0 {
            state.entries.retain(|e| e.id != request.id);
        }
        let mut id = 0;
        let mut epoch = 0;
        let mut generation = 0;
        if !full {
            let entry = state
                .entries
                .iter_mut()
                .find(|e| e.id == request.id)
                .ok_or(70i16)?;
            if entry.epoch != request.epoch || entry.busy {
                return Err(71);
            }
            work.extend_from_slice(&entry.parts);
            id = entry.id;
            epoch = entry.epoch;
            generation = entry.generation;
        }
        for p in request.partitions.iter().flatten() {
            if let Some(existing) = work
                .iter_mut()
                .find(|q| q.topic() == p.topic && q.index == p.index)
            {
                existing.epoch = p.epoch;
                existing.offset = p.offset;
                existing.max_bytes = p.max_bytes;
            } else {
                if work.len() == PARTITIONS
                    || work.len() == ctx.config().raw().limits.partitions_per_session as usize
                {
                    return Err(42);
                }
                let mut name = [0; 249];
                name[..p.topic.len()].copy_from_slice(p.topic.as_bytes());
                work.push(Partition {
                    name,
                    len: p.topic.len() as u8,
                    index: p.index,
                    epoch: p.epoch,
                    offset: p.offset,
                    max_bytes: p.max_bytes,
                    previous: None,
                });
            }
        }
        if !full {
            for &(topic, index) in request.forgotten.iter().flatten() {
                work.retain(|p| p.topic() != topic || p.index != index);
            }
            if work.is_empty() {
                state.entries.retain(|e| e.id != id);
                id = 0;
            }
        }
        if full && request.epoch == 0 && !work.is_empty() {
            if state.entries.len() == state.entries.capacity()
                && let Some(at) = state
                    .entries
                    .iter()
                    .enumerate()
                    .filter(|(_, e)| !e.busy)
                    .min_by_key(|(_, e)| e.touched)
                    .map(|(i, _)| i)
            {
                state.entries.remove(at);
            }
            // Capacity/admission failure creates an honest full sessionless response.
            if state.entries.len() < state.entries.capacity()
                && let Ok(count) = ctx
                    .counts()
                    .budget(Count::FetchSessions)
                    .try_reserve(Capacity::new(0, 1))
                && let Ok((cached, cached_credit)) = parts(ctx)
            {
                id = state.next;
                loop {
                    state.next = if state.next == i32::MAX {
                        1
                    } else {
                        state.next + 1
                    };
                    if !state.entries.iter().any(|e| e.id == state.next) {
                        break;
                    }
                }
                epoch = 0;
                state.generation = state.generation.checked_add(1).ok_or(89i16)?;
                generation = state.generation;
                state.entries.push(Entry {
                    id,
                    epoch,
                    touched: now,
                    busy: true,
                    generation,
                    parts: cached,
                    _credit: cached_credit,
                    _count: count,
                });
            }
        }
        if id != 0 {
            let entry = state.entries.iter_mut().find(|e| e.id == id).unwrap();
            entry.busy = true;
            entry.touched = now;
        }
        Ok(Plan {
            cache: self,
            parts: work,
            id,
            epoch,
            generation,
            full,
            finished: false,
            _credit: credit,
        })
    }
}
pub(crate) struct Plan<'a> {
    cache: &'a Cache,
    pub parts: Vec<Partition>,
    pub id: i32,
    epoch: i32,
    generation: u64,
    pub full: bool,
    finished: bool,
    _credit: Lease,
}
impl Plan<'_> {
    pub fn current(&self) -> bool {
        self.id == 0
            || self
                .cache
                .state
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .entries
                .iter()
                .any(|e| {
                    e.id == self.id
                        && e.generation == self.generation
                        && e.epoch == self.epoch
                        && e.busy
                })
    }
    pub fn finish(&mut self) {
        if self.id != 0 {
            let mut state = self.cache.state.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(entry) = state.entries.iter_mut().find(|e| {
                e.id == self.id
                    && e.generation == self.generation
                    && e.epoch == self.epoch
                    && e.busy
            }) {
                std::mem::swap(&mut entry.parts, &mut self.parts);
                entry.epoch = if self.epoch == i32::MAX {
                    1
                } else {
                    self.epoch + 1
                };
                entry.busy = false;
                entry.touched = Instant::now();
            }
        }
        self.finished = true;
    }
}
impl Drop for Plan<'_> {
    fn drop(&mut self) {
        if !self.finished && self.id != 0 {
            self.cache
                .state
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .entries
                .retain(|e| e.id != self.id || e.generation != self.generation);
        }
    }
}
