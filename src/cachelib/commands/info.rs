use crate::{
    cachelib::command::{Command, CommandError},
    cluster::topology::topologywriter::try_topology,
    configreader::SYSTEM_CONFIG,
    shardrtlib::shard::{current_shard_id, get_forwarded_metrics, get_stats},
};

pub fn handle_info(command: Command) -> Result<String, CommandError> {
    match command.args.as_slice() {
        [subtype] if subtype.eq_ignore_ascii_case("SHARD") => {
            let metrics = get_forwarded_metrics();
            let shard_id = current_shard_id().to_string();
            let memory_info = get_stats();
            Ok(json::object! {
                [shard_id.as_str()]: {
                    delay: metrics.delay,
                    forwarded_count: metrics.forwarded_count,
                    capacity: memory_info.capacity,
                    free_slots: memory_info.free_slots,
                    used_slots: memory_info.used_slots,
                    max_memory: memory_info.memory_limit,
                    used_memory: memory_info.used_memory,
                },
            }
            .dump())
        }
        [subtype] if subtype.eq_ignore_ascii_case("SYSTEM") => fetch_system_info(),
        [subtype] => Err(CommandError::UnknownCommand {
            name: format!("INFO {subtype}"),
        }),
        _ => Err(CommandError::WrongArity {
            name: "INFO".into(),
            expected: "2",
            got: command.args.len() + 1,
        }),
    }
}

pub fn fetch_system_info() -> Result<String, CommandError> {
    let config = SYSTEM_CONFIG.get().ok_or(CommandError::StorageFailure)?;
    let topology_version = try_topology()
        .and_then(|handle| handle.snapshot())
        .map(|topology| topology.version.to_string());

    Ok(serde_json::json!({
        "shard_count": config.shard_count,
        "max_memory": config.max_memory,
        "host": config.host.to_string(),
        "port": config.port,
        "key_start": config.key_slot.as_ref().map(|slot| slot.start.to_string()),
        "key_end": config.key_slot.as_ref().map(|slot| slot.end.to_string()),
        "node_id": config.node_id.as_ref().map(|node_id| node_id.to_string()),
        "topology_version": topology_version,
    })
    .to_string())
}
