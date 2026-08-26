use crate::cachelib::command::{Command, CommandError};

pub fn handle_ping(_command: Command) -> Result<String, CommandError> {
    return Ok("Pong".into());
}
