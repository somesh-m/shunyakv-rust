use crate::cachelib::command::{Command, CommandError};

pub fn handle_set(command: Command) -> Result<String, CommandError> {
    return Ok("Successfully set".into());
}
