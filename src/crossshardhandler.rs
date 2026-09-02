use crate::cachelib::{
    command::{Command, CommandError},
    commands::commandexec::trigger_command,
};

pub async fn cross_shard_handler(command: Command) -> Result<String, CommandError> {
    trigger_command(command)
}
