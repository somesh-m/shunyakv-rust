use crate::{
    cachelib::command::{Command, CommandError},
    shardrtlib::shard::{current_shard_id, get_forwarded_metrics, get_stats},
};

pub fn handle_info(_command: Command) -> Result<String, CommandError> {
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
        },
    }
    .dump())
}
