use crate::{
    cachelib::command::{Command, CommandError},
    shardrtlib::shard::{current_shard_id, get_forwarded_metrics},
};

pub fn handle_info(_command: Command) -> Result<String, CommandError> {
    let metrics = get_forwarded_metrics();
    let shard_id = current_shard_id().to_string();
    Ok(json::object! {
        [shard_id.as_str()]: {
            delay: metrics.delay,
            count: metrics.count,
        },
    }
    .dump())
}
