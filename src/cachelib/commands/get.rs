use crate::{
    cachelib::command::{Command, CommandError},
    shardrtlib::shard::with_shard_store,
};

pub fn handle_get(command: Command) -> Result<String, CommandError> {
    let key = command.key.ok_or(CommandError::MalformedFrame)?;
    let value = with_shard_store(|store| store.get(&key).map(|value| value.value.clone()));

    Ok(value.unwrap_or("-1".into()))
}
