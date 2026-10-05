//! Counted immutable metadata sharing with allocation credit until final retirement.
//! Charges inline T and Arc/control/reference representation, not hidden T-owned
//! heap allocations. Those must carry their own leases. No Weak or raw Arc escape.
use crate::resources::{Budget, Capacity, Lease, ReserveError};
use std::{
    mem::{align_of, size_of},
    sync::Arc,
};
struct Backing<T> {
    value: T,
    _control: Lease,
}
pub struct LeasedArc<T> {
    inner: Option<Arc<Backing<T>>>,
    reference: Lease,
}
impl<T> LeasedArc<T> {
    pub fn try_new(budget: &Budget, value: T) -> Result<Self, (T, ReserveError)> {
        let control_bytes = match size_of::<Backing<T>>()
            .checked_add(2 * size_of::<usize>())
            .and_then(|bytes| bytes.checked_add(align_of::<Backing<T>>()))
        {
            Some(bytes) => bytes,
            None => return Err((value, ReserveError::Impossible)),
        };
        let control = match budget.try_reserve(Capacity::new(control_bytes as u64, 1)) {
            Ok(lease) => lease,
            Err(e) => return Err((value, e)),
        };
        let reference = match budget.try_reserve(Self::reference_charge()) {
            Ok(lease) => lease,
            Err(e) => return Err((value, e)),
        };
        Ok(Self {
            inner: Some(Arc::new(Backing {
                value,
                _control: control,
            })),
            reference,
        })
    }
    pub fn try_clone(&self) -> Result<Self, ReserveError> {
        let reference = self
            .reference
            .budget()
            .try_reserve(Self::reference_charge())?;
        Ok(Self {
            inner: Some(Arc::clone(
                self.inner.as_ref().expect("live leased metadata"),
            )),
            reference,
        })
    }
    pub fn get(&self) -> &T {
        &self.inner.as_ref().expect("live leased metadata").value
    }
    pub fn reference_charge() -> Capacity {
        Capacity::new(size_of::<Self>() as u64, 1)
    }
}
impl<T> Drop for LeasedArc<T> {
    fn drop(&mut self) {
        if let Some(backing) = self.inner.take().and_then(Arc::into_inner) {
            drop(backing);
        }
    }
}
impl<T: std::fmt::Debug> std::fmt::Debug for LeasedArc<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("LeasedArc").field(self.get()).finish()
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn last_reference_retires_control_and_failed_clone_rolls_back() {
        let budget = Budget::new(Capacity::new(4096, 3));
        let value = LeasedArc::try_new(&budget, 17u64).unwrap();
        let other = value.try_clone().unwrap();
        let used = budget.used();
        assert!(value.try_clone().is_err());
        assert_eq!(budget.used(), used);
        drop(value);
        assert_eq!(*other.get(), 17);
        assert!(budget.used().bytes > 0);
        drop(other);
        assert_eq!(budget.used(), Capacity::ZERO);
    }
    #[test]
    fn failed_creation_returns_value_and_releases_control() {
        let budget = Budget::new(Capacity::new(4096, 1));
        assert_eq!(LeasedArc::try_new(&budget, 23u64).unwrap_err().0, 23);
        assert_eq!(budget.used(), Capacity::ZERO);
    }
}
