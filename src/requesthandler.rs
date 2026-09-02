use crate::{
    cachelib::{
        command::{Command, CommandError, Ownership},
        commands::commandexec::trigger_command,
    },
    shardcommunication::{send_to_all, send_to_owner},
};

pub async fn request_handler(commands: Vec<String>) -> Result<String, CommandError> {
    let result: Result<Command, CommandError> = Command::parse(commands);
    match result {
        Ok(command) => match &command.ownership {
            Ownership::Local => {
                return trigger_command(command);
            }
            Ownership::Remote { owner_shard } => {
                return Ok(send_to_owner(*owner_shard, command).await);
            }
            Ownership::Scatter => {
                // This is scatter gather request
                return Ok(send_to_all(command).await);
            }
        },
        Err(error) => {
            return Err(error);
        }
    }
}
