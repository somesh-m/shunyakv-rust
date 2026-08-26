use crate::cachelib::command::{Command, CommandError};

pub fn handle_commands(_command: Command) -> Result<String, CommandError> {
    return Ok("Successfully command".into());
}
