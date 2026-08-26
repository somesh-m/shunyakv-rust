use crate::cachelib::command::{Command, CommandError};

pub fn handle_get(_command: Command) -> Result<String, CommandError> {
    return Ok("Successfully get".into());
}
