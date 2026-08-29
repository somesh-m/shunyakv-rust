use redis_protocol::{
    error::RedisProtocolError,
    resp2::{
        decode,
        encode::{encode as encode_owned, encode_borrowed},
        types::{BorrowedFrame, OwnedFrame, Resp2Frame},
    },
};

pub use redis_protocol::resp2::decode::decode_range;
pub use redis_protocol::resp2::types::{FrameKind, RangeFrame};

/// Decode the first complete RESP2 command or response in `input`.
///
/// The returned length makes it possible to retain an incomplete trailing frame
/// or decode pipelined commands without reparsing the consumed bytes.
#[inline]
pub fn decode_command(input: &[u8]) -> Result<Option<(OwnedFrame, usize)>, RedisProtocolError> {
    decode::decode(input)
}

/// Decode a RESP2 command into its string arguments.
#[inline]
pub fn decode_keywords(input: &[u8]) -> Result<Option<(Vec<String>, usize)>, RedisProtocolError> {
    let Some((frame, consumed)) = decode_command(input)? else {
        return Ok(None);
    };

    Ok(Some((frame_into_keywords(frame), consumed)))
}

pub(crate) fn frame_into_keywords(frame: OwnedFrame) -> Vec<String> {
    let frames = match frame {
        OwnedFrame::Array(frames) => frames,
        frame => vec![frame],
    };
    frames.into_iter().filter_map(frame_into_string).collect()
}

#[inline]
fn frame_into_string(frame: OwnedFrame) -> Option<String> {
    match frame {
        OwnedFrame::BulkString(bytes) | OwnedFrame::SimpleString(bytes) => Some(
            String::from_utf8(bytes)
                .unwrap_or_else(|error| String::from_utf8_lossy(error.as_bytes()).into_owned()),
        ),
        OwnedFrame::Error(error) => Some(error),
        OwnedFrame::Integer(value) => Some(value.to_string()),
        OwnedFrame::Array(_) | OwnedFrame::Null => None,
    }
}

/// Encode a Redis command as a RESP2 array of bulk strings.
pub fn encode_command<B>(arguments: &[B]) -> Result<Vec<u8>, RedisProtocolError>
where
    B: AsRef<[u8]>,
{
    let frames: Vec<_> = arguments
        .iter()
        .map(|argument| BorrowedFrame::BulkString(argument.as_ref()))
        .collect();
    let command = BorrowedFrame::Array(&frames);
    let mut output = vec![0; command.encode_len(false)];
    encode_borrowed(&mut output, &command, false)?;
    Ok(output)
}

/// Encode an arbitrary owned RESP2 frame into an exactly sized buffer.
pub fn encode_frame(frame: &OwnedFrame) -> Result<Vec<u8>, RedisProtocolError> {
    let mut output = vec![0; frame.encode_len(false)];
    encode_owned(&mut output, frame, false)?;
    Ok(output)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn command_round_trip() {
        let encoded = encode_command(&[b"SET".as_slice(), b"key", b"value"]).unwrap();
        assert_eq!(encoded, b"*3\r\n$3\r\nSET\r\n$3\r\nkey\r\n$5\r\nvalue\r\n");

        let (decoded, consumed) = decode_command(&encoded).unwrap().unwrap();
        assert_eq!(consumed, encoded.len());
        assert_eq!(encode_frame(&decoded).unwrap(), encoded);
    }

    #[test]
    fn incomplete_command_is_not_consumed() {
        assert_eq!(decode_command(b"*1\r\n$4\r\nPING\r").unwrap(), None);
    }

    #[test]
    fn command_decodes_to_keywords() {
        let (keywords, consumed) = decode_keywords(b"*2\r\n$4\r\nINFO\r\n$6\r\nserver\r\n")
            .unwrap()
            .unwrap();

        assert_eq!(keywords, ["INFO", "server"]);
        assert_eq!(consumed, 26);
    }

    #[test]
    fn pipelined_commands_decode_one_at_a_time() {
        let first =
            encode_command(&[b"CLIENT".as_slice(), b"SETINFO", b"LIB-NAME", b"redis-rs"]).unwrap();
        let second =
            encode_command(&[b"CLIENT".as_slice(), b"SETINFO", b"LIB-VER", b"1.6.0"]).unwrap();
        let pipeline = [first.as_slice(), second.as_slice()].concat();

        let (first_command, first_consumed) = decode_keywords(&pipeline).unwrap().unwrap();
        let (second_command, second_consumed) = decode_keywords(&pipeline[first_consumed..])
            .unwrap()
            .unwrap();

        assert_eq!(first_command, ["CLIENT", "SETINFO", "LIB-NAME", "redis-rs"]);
        assert_eq!(second_command, ["CLIENT", "SETINFO", "LIB-VER", "1.6.0"]);
        assert_eq!(first_consumed + second_consumed, pipeline.len());
    }
}
