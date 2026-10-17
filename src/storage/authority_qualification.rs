//! Isolated durable test issuer. This is never compiled into a broker binary.
use super::*;
use crate::{
    buffer::OwnedBuffer,
    cpu::{CpuValue, CpuWork},
    disk::{DiskClass, PhysicalDisk},
    io::{FileHandle, IoAdapter, publication::PublicationPolicy},
    runtime::{ShardContext, WorkerError},
};
use std::rc::Rc;

pub(crate) const NAME: &str = ".qualification-append.authority";
const TEMP: &str = ".qualification-append.authority.new";
fn names(owner: &PartitionOwner) -> (String, String) {
    let partition = owner.identity().partition.index();
    if partition == 0 {
        (TEMP.into(), NAME.into())
    } else {
        (
            format!(".qualification-append-{partition:08}.authority.new"),
            format!(".qualification-append-{partition:08}.authority"),
        )
    }
}
pub(crate) const LENGTH: usize = 192;
fn error(e: impl ToString) -> WorkerError {
    WorkerError(e.to_string())
}
fn buffer(ctx: &ShardContext, n: usize) -> Result<OwnedBuffer, WorkerError> {
    OwnedBuffer::try_zeroed(ctx.memory().pool(Pool::Native), n).map_err(error)
}
// A single allocator reservation interval; this grants no committed producer
// state, epoch or retry history. State begins absent in the canonical reducer.
fn encode(owner: &PartitionOwner, first: i64, last: i64) -> Result<[u8; LENGTH], WorkerError> {
    owner.verify_storage().map_err(error)?;
    if first < 0 || last < first {
        return Err(error("invalid producer reservation"));
    }
    let identity = owner.identity();
    let mut bytes = [0u8; LENGTH];
    bytes[..8].copy_from_slice(b"KASCQAA1");
    bytes[8..10].copy_from_slice(&1u16.to_le_bytes());
    bytes[10..12].copy_from_slice(&(LENGTH as u16).to_le_bytes());
    bytes[16..24].copy_from_slice(&owner.root().identity().device().to_le_bytes());
    bytes[24..32].copy_from_slice(&owner.root().identity().inode().to_le_bytes());
    bytes[32..48].copy_from_slice(identity.partition.cluster().as_bytes());
    bytes[48..64].copy_from_slice(identity.partition.topic().as_bytes());
    bytes[64..80].copy_from_slice(identity.broker.as_bytes());
    bytes[80..96].copy_from_slice(identity.directory.as_bytes());
    bytes[96..100].copy_from_slice(&identity.partition.index().to_le_bytes());
    bytes[100..104].copy_from_slice(&owner.binding().epoch.get().to_le_bytes());
    bytes[104..120].copy_from_slice(&owner.authority().operation());
    bytes[120..128].copy_from_slice(&owner.authority_revision().to_le_bytes());
    bytes[128..136].copy_from_slice(&owner.binding().config.get().to_le_bytes());
    bytes[136..144].copy_from_slice(&owner.authority().broker_incarnation().to_le_bytes());
    bytes[144..152].copy_from_slice(&first.to_le_bytes());
    bytes[152..160].copy_from_slice(&last.to_le_bytes());
    let crc = crc32c::crc32c(&bytes[..188]);
    bytes[188..].copy_from_slice(&crc.to_le_bytes());
    Ok(bytes)
}
async fn digest(ctx: &ShardContext, bytes: &[u8]) -> Result<[u8; 32], WorkerError> {
    let mut input = buffer(ctx, bytes.len())?;
    input.as_mut_slice().copy_from_slice(bytes);
    let input = input
        .try_share(ctx.memory().pool(Pool::Native))
        .map_err(|(_, e)| error(e))?;
    let receipt = ctx
        .cpu()
        .submit(
            ctx,
            CpuWork::Digest {
                input,
                range: 0..bytes.len(),
            },
        )
        .map_err(|(_, e)| error(e))?;
    match receipt.await.into_value(ctx).map_err(error)? {
        CpuValue::Digests(d) => Ok(d.sha256),
        _ => Err(error("invalid authority digest result")),
    }
}
async fn read_back(
    ctx: &ShardContext,
    io: &Rc<IoAdapter>,
    owner: &PartitionOwner,
    expected: &[u8; LENGTH],
) -> Result<(FileHandle, [u8; 32]), WorkerError> {
    let (_, name) = names(owner);
    let receipt = io.open_at(owner.root(), &name, false).map_err(error)?;
    let file = receipt
        .wait()
        .map_err(error)?
        .await
        .map_err(error)?
        .map_err(error)?;
    drop(receipt);
    let receipt = io
        .read_at(&file, buffer(ctx, LENGTH + 1)?, 0)
        .map_err(|(_, e)| error(e))?;
    let result = receipt.wait().map_err(error)?.await.map_err(error)?;
    drop(receipt);
    result.result.map_err(error)?;
    if result.bytes_completed != LENGTH || &result.buffer.as_slice()[..LENGTH] != expected {
        return Err(error("foreign or damaged durable append authority"));
    }
    let sha = digest(ctx, &result.buffer.as_slice()[..LENGTH]).await?;
    let receipt = io.root_directory(owner.root()).map_err(error)?;
    let directory = receipt
        .wait()
        .map_err(error)?
        .await
        .map_err(error)?
        .map_err(error)?;
    drop(receipt);
    let receipt = io
        .synchronize_existing_file(&directory, &name, &file)
        .map_err(error)?;
    let witness = receipt
        .wait()
        .map_err(error)?
        .await
        .map_err(error)?
        .map_err(error)?;
    drop(receipt);
    if !witness.matches(&file.identity().map_err(error)?) {
        return Err(error("authority inode mismatch"));
    }
    Ok((file, sha))
}
pub(crate) async fn issue(
    ctx: &ShardContext,
    io: &Rc<IoAdapter>,
    owner: &PartitionOwner,
    first: i64,
    last: i64,
    recover: bool,
) -> Result<(EpochGrant, KnownProducerAuthority), WorkerError> {
    // This durable fixture issuer is the supplied-authority counterpart of
    // catalog grant consumption. Never install fixture authority in production.
    owner.ensure_fixture_role().map_err(error)?;
    let (temp, name) = names(owner);
    let expected = encode(owner, first, last)?;
    // Both grant representations and execution/root pins precede publication.
    let epoch_binding = AuthorityBinding::capture(owner, size_of::<EpochGrant>()).map_err(error)?;
    let producer_binding =
        AuthorityBinding::capture(owner, size_of::<KnownProducerAuthority>()).map_err(error)?;
    let mut disk: PhysicalDisk;
    if recover {
        let (file, sha) = read_back(ctx, io, owner, &expected).await?;
        disk = ctx
            .disk()
            .try_preclaim_object(DiskClass::Catalog, LENGTH as u64)
            .map_err(error)?
            .bind_file_identity(file.identity().map_err(error)?)
            .retain();
        drop(file);
        epoch_binding.validate(owner).map_err(error)?;
        producer_binding.validate(owner).map_err(error)?;
        return Ok((
            EpochGrant {
                authority: epoch_binding,
                provenance_sha256: sha,
                catalog_revision: owner.authority_revision(),
                _fixture_disk: Some(disk),
            },
            KnownProducerAuthority {
                authority: producer_binding,
                reservation: Some((first, last)),
                catalog: None,
                _fixture_disk: None,
            },
        ));
    }
    let sha_expected = digest(ctx, &expected).await?;
    let mut output = buffer(ctx, LENGTH)?;
    output.as_mut_slice().copy_from_slice(&expected);
    let pending = ctx
        .disk()
        .try_preclaim_object(DiskClass::Temporary, LENGTH as u64)
        .map_err(error)?
        .preclaim_destination(ctx.disk(), DiskClass::Catalog)
        .map_err(|(_, e)| error(e))?;
    let receipt = io.root_directory(owner.root()).map_err(error)?;
    let directory = receipt
        .wait()
        .map_err(error)?
        .await
        .map_err(error)?
        .map_err(error)?;
    drop(receipt);
    let permit = io
        .prepare_publication(
            &directory,
            &[],
            &temp,
            &name,
            PublicationPolicy::NewGeneration,
            output,
        )
        .map_err(|(_, e)| error(e))?;
    disk = pending
        .bind_file_identity(permit.file_identity().map_err(error)?)
        .retain();
    let receipt = permit.execute();
    let result = receipt.wait().map_err(error)?.await.map_err(error)?;
    drop(receipt);
    let (file, directory, witness) = result.result.map_err(|e| error(e.error))?.into_parts();
    disk.resolve_published(witness)
        .map_err(|_| error("authority publication mismatch"))?;
    drop(file);
    drop(directory);
    let (file, sha) = read_back(ctx, io, owner, &expected).await?;
    drop(file);
    if sha != sha_expected {
        return Err(error("authority digest mismatch"));
    }
    epoch_binding.validate(owner).map_err(error)?;
    producer_binding.validate(owner).map_err(error)?;
    Ok((
        EpochGrant {
            authority: epoch_binding,
            provenance_sha256: sha,
            catalog_revision: owner.authority_revision(),
            _fixture_disk: Some(disk),
        },
        KnownProducerAuthority {
            authority: producer_binding,
            reservation: Some((first, last)),
            catalog: None,
            _fixture_disk: None,
        },
    ))
}
