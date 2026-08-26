use crate::{
    cachelib::command::{Command, CommandError},
    cachelib::datatype::Value,
    shardrtlib::shard::with_shard_store,
};

pub fn handle_set(command: Command) -> Result<String, CommandError> {
    let key = command.key.ok_or(CommandError::MalformedFrame)?;
    let value = command
        .args
        .into_iter()
        .next()
        .ok_or(CommandError::MalformedFrame)?;

    let stored_value = Value {
        key: key.clone(),
        value,
    };

    with_shard_store(|store| store.upsert(key, stored_value))
        .map_err(|_| CommandError::StorageFailure)?;

    Ok("Successfully set".into())
}
