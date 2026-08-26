use redis_protocol::resp2::types::OwnedFrame;
use tokio_uring::net::TcpStream;

use crate::cachelib::command::CommandError;
use crate::nwlib::resp;

pub fn recv(buf: &[u8]) -> Option<Vec<String>> {
    resp::decode_keywords(&buf)
        .ok()
        .flatten()
        .map(|(keywords, _)| keywords)
}

pub fn send(message: String, stream: TcpStream) {
    let Ok(encoded) = resp::encode_frame(&OwnedFrame::BulkString(message.into_bytes())) else {
        return;
    };

    tokio_uring::spawn(async move {
        let _ = stream.write_all(encoded).await;
    });
}

pub fn send_error(error: CommandError, stream: TcpStream) {
    let message = match error {
        CommandError::UnknownCommand { name } => format!("ERR unknown command '{name}'"),
        CommandError::WrongArity {
            name,
            expected,
            got,
        } => {
            format!("ERR wrong number of arguments for '{name}': expected {expected}, got {got}")
        }
        CommandError::MultiKeyUnsuppored { name, key_count } => {
            format!("ERR command '{name}' does not support multiple keys (got {key_count})")
        }
        CommandError::MalformedFrame => "ERR malformed frame".into(),
        CommandError::StorageFailure => "ERR storage operation failed".into(),
    };

    let Ok(encoded) = resp::encode_frame(&OwnedFrame::Error(message)) else {
        return;
    };

    tokio_uring::spawn(async move {
        let _ = stream.write_all(encoded).await;
    });
}
