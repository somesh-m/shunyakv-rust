use crate::cachelib::command::{Command, CommandError};

pub fn handle_info(command: Command) -> Result<String, CommandError> {
    return Ok("Successfully info".into());
}
