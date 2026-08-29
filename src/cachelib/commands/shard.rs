use std::fmt::Write;

use crate::{
    cachelib::{
        command::{Command, CommandError},
        routing::key_range_for_shard,
    },
    shardrtlib::shard::{current_shard_id, shard_count},
};

pub fn handle_shard(command: Command) -> Result<String, CommandError> {
    command.key.ok_or(CommandError::MalformedFrame)?;

    let count = shard_count();
    if command.args.is_empty() {
        let shard_id = current_shard_id();
        let (key_start, key_end) = key_range_for_shard(shard_id, count);
        return Ok(format!(
            r#"{{"shard_id":{shard_id},"shard_count":{count},"key_start":{key_start},"key_end":{key_end}}}"#
        ));
    }

    if command.args[0].eq_ignore_ascii_case("MAP") {
        let mut json = String::with_capacity(32 + count * 96);
        json.push_str(r#"{"shards":["#);
        for shard_id in 0..count {
            if shard_id != 0 {
                json.push(',');
            }
            let (key_start, key_end) = key_range_for_shard(shard_id, count);
            write!(
                json,
                r#"{{"shard_id":{shard_id},"shard_count":{count},"key_start":{key_start},"key_end":{key_end}}}"#
            )
            .expect("writing to a String cannot fail");
        }
        json.push_str("]}");
        return Ok(json);
    }

    Err(CommandError::MalformedFrame)
}
