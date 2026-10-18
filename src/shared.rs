//! Byte-bounded immutable metadata sharing with allocation credit until final retirement.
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
        let charge = match Self::allocation_charge() {
            Ok(charge) => charge,
            Err(e) => return Err((value, e)),
        };
        let control = match budget.try_reserve(Capacity::new(
            charge.bytes - Self::reference_charge().bytes,
            1,
        )) {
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
    pub(crate) fn is_unique(&self) -> bool {
        Arc::strong_count(self.inner.as_ref().expect("live leased metadata")) == 1
    }
    pub fn get(&self) -> &T {
        &self.inner.as_ref().expect("live leased metadata").value
    }
    /// Exact control plus first-reference admission used by try_new; nested
    /// allocations remain their owner's separately funded responsibility.
    pub(crate) fn allocation_charge() -> Result<Capacity, ReserveError> {
        let control = size_of::<Backing<T>>()
            .checked_add(2 * size_of::<usize>())
            .and_then(|bytes| bytes.checked_add(align_of::<Backing<T>>()))
            .ok_or(ReserveError::Impossible)?;
        Ok(Capacity::new(
            control as u64 + Self::reference_charge().bytes,
            1,
        ))
    }
    pub fn reference_charge() -> Capacity {
        Capacity::new(size_of::<Self>() as u64, 0)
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
    fn control_charge() -> Capacity {
        Capacity::new(
            (size_of::<Backing<u64>>() + 2 * size_of::<usize>() + align_of::<Backing<u64>>())
                as u64,
            1,
        )
    }
    #[test]
    fn last_reference_retires_control_and_failed_clone_rolls_back() {
        let control = control_charge();
        let reference = Capacity::new(size_of::<LeasedArc<u64>>() as u64, 0);
        assert_eq!(LeasedArc::<u64>::reference_charge(), reference);
        let budget = Budget::new(Capacity::new(control.bytes + 2 * reference.bytes, 1));
        let value = LeasedArc::try_new(&budget, 17u64).unwrap();
        assert_eq!(
            budget.used(),
            Capacity::new(control.bytes + reference.bytes, 1)
        );
        assert!(value.is_unique());
        let other = value.try_clone().unwrap();
        assert!(!value.is_unique());
        assert!(!other.is_unique());
        let used = Capacity::new(control.bytes + 2 * reference.bytes, 1);
        assert_eq!(budget.used(), used);
        assert_eq!(value.try_clone().unwrap_err(), ReserveError::Exhausted);
        assert_eq!(budget.used(), used);
        assert!(LeasedArc::try_new(&budget, 99u64).is_err());
        assert_eq!(budget.used(), used);
        drop(value);
        assert!(other.is_unique());
        assert_eq!(*other.get(), 17);
        assert_eq!(
            budget.used(),
            Capacity::new(control.bytes + reference.bytes, 1)
        );
        drop(other);
        assert_eq!(budget.used(), Capacity::ZERO);
    }
    #[test]
    fn aliases_do_not_admit_a_second_backing_at_item_ceiling() {
        let budget = Budget::new(Capacity::new(4096, 1));
        let original = LeasedArc::try_new(&budget, 17u64).unwrap();
        let alias = original.try_clone().unwrap();
        let used = budget.used();
        assert!(
            used.bytes + control_charge().bytes + LeasedArc::<u64>::reference_charge().bytes
                < budget.limit().bytes
        );
        let (value, error) = LeasedArc::try_new(&budget, 23u64).unwrap_err();
        assert_eq!(value, 23);
        assert_eq!(error, ReserveError::Exhausted);
        assert_eq!(budget.used(), used);
        drop((original, alias));
        assert_eq!(budget.used(), Capacity::ZERO);
    }
    #[test]
    fn failed_creation_returns_value_and_releases_control() {
        let control = control_charge();
        for limit in [Capacity::new(4096, 0), Capacity::new(control.bytes, 1)] {
            let budget = Budget::new(limit);
            assert_eq!(LeasedArc::try_new(&budget, 23u64).unwrap_err().0, 23);
            assert_eq!(budget.used(), Capacity::ZERO);
        }
    }
}
