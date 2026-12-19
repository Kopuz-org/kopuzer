//! gRPC-web framing: length-prefixed messages, then a trailer frame carrying the status.

/// gRPC status codes the player reacts to.
pub mod code {
    pub const OK: u32 = 0;
    pub const CANCELLED: u32 = 1;
    pub const UNKNOWN: u32 = 2;
    pub const INVALID_ARGUMENT: u32 = 3;
    pub const NOT_FOUND: u32 = 5;
    pub const ALREADY_EXISTS: u32 = 6;
    pub const PERMISSION_DENIED: u32 = 7;
    pub const RESOURCE_EXHAUSTED: u32 = 8;
    pub const FAILED_PRECONDITION: u32 = 9;
    pub const UNIMPLEMENTED: u32 = 12;
    pub const INTERNAL: u32 = 13;
    pub const UNAVAILABLE: u32 = 14;
    pub const UNAUTHENTICATED: u32 = 16;
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Status {
    pub code: u32,
    pub message: String,
}

impl Status {
    pub fn new(code: u32, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
        }
    }

    pub fn is_unauthenticated(&self) -> bool {
        self.code == code::UNAUTHENTICATED
    }

    /// The service is switched off on this hub, as opposed to failing.
    pub fn is_unavailable(&self) -> bool {
        matches!(self.code, code::UNIMPLEMENTED | code::FAILED_PRECONDITION)
    }

    /// A sentence fit for the UI.
    pub fn describe(&self) -> String {
        let message = self.message.trim();
        if !message.is_empty() {
            let mut chars = message.chars();
            return match chars.next() {
                Some(first) => first.to_uppercase().chain(chars).collect(),
                None => String::new(),
            };
        }
        match self.code {
            code::UNAUTHENTICATED => "Your session has expired. Sign in again.",
            code::PERMISSION_DENIED => "You are not allowed to do that.",
            code::NOT_FOUND => "Not found.",
            code::RESOURCE_EXHAUSTED => "Too many attempts. Wait a while and try again.",
            code::UNAVAILABLE => "The hub is unreachable.",
            code::UNIMPLEMENTED => "This hub does not run that service.",
            _ => "Something went wrong.",
        }
        .to_string()
    }
}

impl std::fmt::Display for Status {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.describe())
    }
}

/// Wraps one protobuf message in a data frame.
pub fn encode_frame(message: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(5 + message.len());
    out.push(0);
    out.extend_from_slice(&(message.len() as u32).to_be_bytes());
    out.extend_from_slice(message);
    out
}

#[derive(Debug, PartialEq, Eq)]
pub enum Frame {
    Message(Vec<u8>),
    Trailers(Option<Status>),
}

/// Incremental parser for a response body that arrives in arbitrary chunks.
#[derive(Default)]
pub struct FrameParser {
    buffer: Vec<u8>,
}

impl FrameParser {
    pub fn push(&mut self, chunk: &[u8]) -> Result<Vec<Frame>, Status> {
        self.buffer.extend_from_slice(chunk);
        let mut frames = Vec::new();
        let mut cursor = 0;
        while self.buffer.len() - cursor >= 5 {
            let flag = self.buffer[cursor];
            let header = &self.buffer[cursor + 1..cursor + 5];
            let length = u32::from_be_bytes([header[0], header[1], header[2], header[3]]) as usize;
            if self.buffer.len() - cursor - 5 < length {
                break;
            }
            let payload = self.buffer[cursor + 5..cursor + 5 + length].to_vec();
            cursor += 5 + length;
            if flag & 0x80 != 0 {
                frames.push(Frame::Trailers(parse_trailers(&payload)));
            } else if flag & 0x7e == 0 {
                if flag & 0x01 != 0 {
                    return Err(Status::new(
                        code::INTERNAL,
                        "compressed frames are not supported",
                    ));
                }
                frames.push(Frame::Message(payload));
            } else {
                return Err(Status::new(
                    code::INTERNAL,
                    format!("unknown frame flag {flag:#x}"),
                ));
            }
        }
        self.buffer.drain(..cursor);
        Ok(frames)
    }

    pub fn finish(&self) -> Result<(), Status> {
        if self.buffer.is_empty() {
            Ok(())
        } else {
            Err(Status::new(
                code::UNAVAILABLE,
                "the response ended mid-message",
            ))
        }
    }
}

/// Reads `grpc-status` and `grpc-message` out of an HTTP/1-style trailer block.
pub fn parse_trailers(block: &[u8]) -> Option<Status> {
    let text = String::from_utf8_lossy(block);
    let mut status = None;
    let mut message = String::new();
    for line in text.split("\r\n").flat_map(|line| line.split('\n')) {
        let Some((name, value)) = line.split_once(':') else {
            continue;
        };
        match name.trim().to_ascii_lowercase().as_str() {
            "grpc-status" => status = value.trim().parse::<u32>().ok(),
            "grpc-message" => message = percent_decode(value.trim()),
            _ => {}
        }
    }
    status.map(|code| Status { code, message })
}

/// `grpc-message` is percent-encoded UTF-8.
pub fn percent_decode(raw: &str) -> String {
    let bytes = raw.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%'
            && i + 2 < bytes.len()
            && let Ok(byte) = u8::from_str_radix(&raw[i + 1..i + 3], 16)
        {
            out.push(byte);
            i += 3;
            continue;
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// Maps an HTTP failure without gRPC headers onto the nearest gRPC code.
pub fn status_for_http(http: u16) -> u32 {
    match http {
        400 => code::INTERNAL,
        401 => code::UNAUTHENTICATED,
        403 => code::PERMISSION_DENIED,
        404 => code::UNIMPLEMENTED,
        429 | 502..=504 => code::UNAVAILABLE,
        _ => code::UNKNOWN,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn trailer_frame(text: &str) -> Vec<u8> {
        let mut out = vec![0x80];
        out.extend_from_slice(&(text.len() as u32).to_be_bytes());
        out.extend_from_slice(text.as_bytes());
        out
    }

    #[test]
    fn round_trips_a_message_split_across_chunks() {
        let mut body = encode_frame(b"hello");
        body.extend(trailer_frame("grpc-status: 0\r\ngrpc-message: \r\n"));
        let mut parser = FrameParser::default();
        let mut frames = Vec::new();
        for chunk in body.chunks(3) {
            frames.extend(parser.push(chunk).unwrap());
        }
        parser.finish().unwrap();
        assert_eq!(
            frames,
            vec![
                Frame::Message(b"hello".to_vec()),
                Frame::Trailers(Some(Status::new(0, ""))),
            ]
        );
    }

    #[test]
    fn reads_an_error_trailer() {
        let mut parser = FrameParser::default();
        let frames = parser
            .push(&trailer_frame(
                "grpc-status:16\r\ngrpc-message:token%20expired\r\n",
            ))
            .unwrap();
        let Frame::Trailers(Some(status)) = &frames[0] else {
            panic!("expected trailers");
        };
        assert!(status.is_unauthenticated());
        assert_eq!(status.message, "token expired");
        assert_eq!(status.describe(), "Token expired");
    }

    #[test]
    fn flags_a_truncated_body() {
        let mut parser = FrameParser::default();
        parser.push(&encode_frame(b"abcdef")[..7]).unwrap();
        assert!(parser.finish().is_err());
    }

    #[test]
    fn decodes_utf8_messages() {
        assert_eq!(percent_decode("caf%C3%A9 %ZZ"), "café %ZZ");
    }

    #[test]
    fn falls_back_to_a_generic_sentence() {
        assert_eq!(
            Status::new(code::UNIMPLEMENTED, "").describe(),
            "This hub does not run that service."
        );
    }
}
