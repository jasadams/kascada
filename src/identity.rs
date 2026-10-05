//! Stable identity representations; allocation/durable authority are later slices.
use std::{error::Error, fmt};
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IdentityError {
    ZeroIdentity,
    NegativePartition,
    ZeroVersion,
    NegativeEpoch,
    Exhausted,
}
impl fmt::Display for IdentityError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "invalid identity: {self:?}")
    }
}
impl Error for IdentityError {}
macro_rules! uuid_identity {
    ($name:ident) => {
        #[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
        pub struct $name([u8; 16]);
        impl $name {
            pub fn new(value: u128) -> Result<Self, IdentityError> {
                Self::from_bytes(value.to_be_bytes())
            }
            pub fn from_bytes(value: [u8; 16]) -> Result<Self, IdentityError> {
                if value == [0; 16] {
                    Err(IdentityError::ZeroIdentity)
                } else {
                    Ok(Self(value))
                }
            }
            pub fn as_bytes(&self) -> &[u8; 16] {
                &self.0
            }
            pub fn get(self) -> u128 {
                u128::from_be_bytes(self.0)
            }
        }
    };
}
uuid_identity!(ClusterId);
uuid_identity!(TopicId);
uuid_identity!(BrokerUuid);
uuid_identity!(DirectoryId);
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct PartitionId {
    cluster: ClusterId,
    topic: TopicId,
    index: i32,
}
impl PartitionId {
    pub fn new(cluster: ClusterId, topic: TopicId, index: i32) -> Result<Self, IdentityError> {
        if index < 0 {
            Err(IdentityError::NegativePartition)
        } else {
            Ok(Self {
                cluster,
                topic,
                index,
            })
        }
    }
    pub fn cluster(self) -> ClusterId {
        self.cluster
    }
    pub fn topic(self) -> TopicId {
        self.topic
    }
    pub fn index(self) -> i32 {
        self.index
    }
}
macro_rules! version {
    ($name:ident) => {
        #[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
        pub struct $name(u64);
        impl $name {
            pub fn new(value: u64) -> Result<Self, IdentityError> {
                if value == 0 {
                    Err(IdentityError::ZeroVersion)
                } else {
                    Ok(Self(value))
                }
            }
            pub fn get(self) -> u64 {
                self.0
            }
            pub fn checked_next(self) -> Result<Self, IdentityError> {
                Self::new(self.0.checked_add(1).ok_or(IdentityError::Exhausted)?)
            }
        }
    };
}
// Process-local assignment generation; not a durable boot counter or Kafka epoch.
version!(AssignmentGeneration);
version!(ConfigVersion);
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct LeaderEpoch(i32);
impl LeaderEpoch {
    pub fn new(value: i32) -> Result<Self, IdentityError> {
        if value < 0 {
            Err(IdentityError::NegativeEpoch)
        } else {
            Ok(Self(value))
        }
    }
    pub fn get(self) -> i32 {
        self.0
    }
    pub fn checked_next(self) -> Result<Self, IdentityError> {
        Self::new(self.0.checked_add(1).ok_or(IdentityError::Exhausted)?)
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn types_preserve_incarnations_and_checked_ranges() {
        assert!(ClusterId::new(0).is_err());
        assert!(TopicId::from_bytes([0; 16]).is_err());
        let cluster = ClusterId::new(1).unwrap();
        let first = TopicId::new(1).unwrap();
        let next = TopicId::new(2).unwrap();
        assert_ne!(
            PartitionId::new(cluster, first, 0).unwrap(),
            PartitionId::new(cluster, next, 0).unwrap()
        );
        assert!(PartitionId::new(cluster, first, -1).is_err());
        assert!(AssignmentGeneration::new(0).is_err());
        assert!(ConfigVersion::new(0).is_err());
        assert!(LeaderEpoch::new(-1).is_err());
        assert!(
            AssignmentGeneration::new(u64::MAX)
                .unwrap()
                .checked_next()
                .is_err()
        );
        assert!(LeaderEpoch::new(i32::MAX).unwrap().checked_next().is_err());
    }
}
