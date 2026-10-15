//! Bounded composition of existing actor publication fixtures and real Serving.
//! The parent observer owns all client ACK evidence; this child emits no receipts.
use super::produce_tests::{ProduceBroker, ProduceHoldStage, ProduceSyncControl, produce_shutdown};
use super::*;
use std::{
    io::{BufRead, Read, Write},
    sync::atomic::AtomicU8,
};
static MAINTENANCE: AtomicU8 = AtomicU8::new(0);

pub(super) fn maintenance(
    ctx: &ShardContext,
    handle: &crate::storage::append::AppendHandle,
    binding: &crate::routing::Binding,
) -> Result<(), WorkerError> {
    if std::env::var_os("KASCADA_READBACK_CHILD_DEFINITION").is_none()
        || binding.partition.topic() != TopicId::new(55).unwrap()
        || binding.partition.index() != 0
        || std::env::var("KASCADA_READBACK_CHILD_FAULT").is_err()
    {
        return Ok(());
    }
    let handle = handle.try_clone().map_err(error)?;
    let ctx_task = ctx.clone();
    ctx.spawn(async move {
        let deadline = std::time::Instant::now() + Duration::from_secs(120);
        while !ctx_task.is_closing() {
            let operation = MAINTENANCE.swap(0, Ordering::AcqRel);
            if operation != 0 {
                let failed = match operation {
                    1 => handle.checkpoint([23; 16]).map_err(error)?.await.is_err(),
                    2 => handle.roll([24; 16]).map_err(error)?.await.is_err(),
                    _ => return Err(error("unknown qualification maintenance")),
                };
                println!("FAULT_RESULT {} {}", operation, failed);
                std::io::stdout().flush().map_err(error)?;
                if !failed {
                    return Err(error("injected publication fault did not refuse"));
                }
                return Ok(());
            }
            if std::time::Instant::now() >= deadline {
                return Err(error("qualification command deadline"));
            }
            compio::time::sleep(Duration::from_millis(1)).await;
        }
        Ok(())
    })
    .map_err(error)
}

#[test]
fn kafka_readback_qualification_child() {
    let Some(definition) = std::env::var_os("KASCADA_READBACK_CHILD_DEFINITION") else {
        return;
    };
    let raw = BrokerConfig {
        shards: 2,
        ..BrokerConfig::default()
    };
    let config = raw.validate().unwrap();
    let text = std::fs::read_to_string(definition).unwrap();
    let mut boot = [0; 16];
    std::fs::File::open("/dev/urandom")
        .unwrap()
        .read_exact(&mut boot)
        .unwrap();
    let d = crate::config::parse_startup(&text, &config, boot).unwrap();
    let fixture = std::mem::ManuallyDrop::new(Fixture(d.root.clone()));
    let fault = std::env::var("KASCADA_READBACK_CHILD_FAULT").ok();
    let stage = fault.as_deref().map(|name| {
        let (kind, stage) = name.split_once(':').unwrap();
        let stage: u8 = stage.parse().unwrap();
        assert!(stage < 3);
        match kind {
            "checkpoint" => ProduceHoldStage::CheckpointFault(stage),
            "roll" => ProduceHoldStage::RollFault(stage),
            "enospc" => ProduceHoldStage::Enospc,
            _ => panic!("unknown fault"),
        }
    });
    let control = stage.map(|stage| ProduceSyncControl::install_stage(&fixture, stage));
    let broker = ProduceBroker::serve(workers(), d);
    if fault.as_deref() == Some("enospc:0") {
        control.as_ref().unwrap().release();
    }
    println!("Kafka discovery ready: qualification child");
    std::io::stdout().flush().unwrap();
    for line in std::io::stdin().lock().lines() {
        match line.unwrap().as_str() {
            "checkpoint" => MAINTENANCE.store(1, Ordering::Release),
            "roll" => MAINTENANCE.store(2, Ordering::Release),
            "errno" => {
                println!("WRITE_ERRNO {:?}", control.as_ref().unwrap().failure_code());
                std::io::stdout().flush().unwrap();
            }
            "stop" => break,
            _ => panic!("unknown child command"),
        }
    }
    drop(control);
    produce_shutdown(broker);
}
