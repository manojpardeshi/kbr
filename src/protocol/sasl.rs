use super::{decode_body, encode_response, handle_frame, invalid_data, read_frame, write_frame};
use crate::{Broker, security::Authenticated};
use bytes::{Buf, Bytes};
use kafka_protocol::error::ResponseError;
use kafka_protocol::messages::{
    ApiKey, RequestHeader, SaslAuthenticateRequest, SaslAuthenticateResponse, SaslHandshakeRequest,
    SaslHandshakeResponse,
};
use kafka_protocol::protocol::{Decodable, StrBytes};
use rsasl::prelude::{Mechname, SASLConfig, SASLServer};
use std::{
    io::{self, Read, Write},
    panic::{AssertUnwindSafe, catch_unwind},
    sync::Arc,
    thread,
    time::Duration,
};

pub(super) const APIS: &[(ApiKey, i16, i16)] = &[
    (ApiKey::SaslHandshake, 1, 1),
    (ApiKey::SaslAuthenticate, 0, 2),
];
const MECHANISM: &str = "SCRAM-SHA-256";

fn denied() -> io::Error {
    io::Error::new(
        io::ErrorKind::PermissionDenied,
        "Kafka listener authentication failed",
    )
}

fn next(reader: &mut impl Read) -> io::Result<Bytes> {
    read_frame(reader, 64 * 1024)?.ok_or_else(|| io::Error::from(io::ErrorKind::UnexpectedEof))
}

fn header(frame: &mut Bytes, api: ApiKey, min: i16, max: i16) -> io::Result<RequestHeader> {
    let mut prefix = &frame[..4];
    if prefix.get_i16() != api as i16 {
        return Err(denied());
    }
    let version = prefix.get_i16();
    if !(min..=max).contains(&version) {
        return Err(invalid_data("unsupported Kafka SASL version"));
    }
    RequestHeader::decode(frame, api.request_header_version(version)).map_err(invalid_data)
}

// Validate the SCRAM message envelope before passing bytes to rsasl. The
// library remains responsible for verification of the nonce, channel binding
// and proof over the original message bytes.
fn first_username(input: &[u8]) -> Option<&str> {
    let mut attributes = std::str::from_utf8(input).ok()?.split(',');
    if !matches!(attributes.next()?, "n" | "y") {
        return None;
    }
    let authz = attributes.next()?;
    if !authz.is_empty() && !authz.strip_prefix("a=").is_some_and(|id| !id.is_empty()) {
        return None;
    }
    let name = attributes.next()?.strip_prefix("n=")?;
    let nonce = attributes.next()?.strip_prefix("r=")?;
    if name.is_empty() || name.contains('=') || nonce.is_empty() {
        return None;
    }
    attributes.all(valid_extension).then_some(name)
}

fn valid_extension(value: &str) -> bool {
    value.split_once('=').is_some_and(|(key, value)| {
        key.len() == 1 && key.as_bytes()[0].is_ascii_alphabetic() && !value.is_empty()
    })
}

fn valid_final(input: &[u8]) -> bool {
    let Ok(message) = std::str::from_utf8(input) else {
        return false;
    };
    let mut attributes = message.split(',');
    for prefix in ["c=", "r="] {
        if !attributes
            .next()
            .and_then(|v| v.strip_prefix(prefix))
            .is_some_and(|v| !v.is_empty())
        {
            return false;
        }
    }
    attributes
        .next_back()
        .and_then(|v| v.strip_prefix("p="))
        .is_some_and(|v| !v.is_empty())
        && attributes.all(valid_extension)
}

pub(crate) fn authenticate(
    stream: &mut (impl Read + Write),
    broker: &Broker,
    config: &Arc<SASLConfig>,
    attempted_user: &mut Option<String>,
    mut authorize_connection: impl FnMut() -> io::Result<()>,
) -> io::Result<()> {
    let mut frame = next(stream)?;
    // Versions negotiation is the only ordinary Kafka handler callable before
    // authentication. The client's first request can also be SaslHandshake.
    // Allow one retry with a supported ApiVersions version.
    for _ in 0..2 {
        if (&frame[..2]).get_i16() != ApiKey::ApiVersions as i16 {
            break;
        }
        let reply = handle_frame(frame, broker, true)?.ok_or_else(denied)?;
        write_frame(stream, &reply)?;
        frame = next(stream)?;
    }
    let api = ApiKey::SaslHandshake;
    let h = header(&mut frame, api, 1, 1)?;
    let request: SaslHandshakeRequest = decode_body(&mut frame, h.request_api_version)?;
    let supported = request.mechanism.as_str() == MECHANISM;
    let mut reply = SaslHandshakeResponse::default()
        .with_mechanisms(vec![StrBytes::from_static_str(MECHANISM)]);
    if !supported {
        reply.error_code = ResponseError::UnsupportedSaslMechanism.code();
    }
    write_frame(
        stream,
        &encode_response(api, h.request_api_version, h.correlation_id, &reply)?,
    )?;
    if !supported {
        return Err(denied());
    }

    let mut session = SASLServer::<Authenticated>::new(config.clone())
        .start_suggested(Mechname::parse(MECHANISM.as_bytes()).expect("static SASL mechanism"))
        .map_err(|_| denied())?;
    let api = ApiKey::SaslAuthenticate;
    let mut first = true;
    loop {
        let mut frame = next(stream)?;
        let h = header(&mut frame, api, 0, 2)?;
        let req: SaslAuthenticateRequest = decode_body(&mut frame, h.request_api_version)?;
        let mut output = Vec::new();
        let valid = if first {
            first = false;
            first_username(&req.auth_bytes).is_some_and(|name| {
                *attempted_user = Some(name.chars().take(128).collect());
                true
            })
        } else {
            valid_final(&req.auth_bytes)
        };
        let step = if valid {
            // If the dependency unwinds, discard this session and all output.
            catch_unwind(AssertUnwindSafe(|| {
                session.step(Some(&req.auth_bytes), &mut output)
            }))
            .ok()
            .and_then(Result::ok)
        } else {
            None
        };
        let finished = step.as_ref().is_some_and(|state| !state.is_running());
        // A completed SCRAM exchange can carry an error token. Only the
        // library's successful proof-validation callback authorizes Kafka data.
        let rejected = step.is_none() || (finished && session.validation() != Some(true));
        if finished && !rejected {
            authorize_connection()?;
        }
        let reply = if rejected {
            thread::sleep(Duration::from_millis(100));
            SaslAuthenticateResponse::default()
                .with_error_code(ResponseError::SaslAuthenticationFailed.code())
                .with_error_message(Some(StrBytes::from_static_str("Invalid SCRAM credentials")))
        } else {
            SaslAuthenticateResponse::default().with_auth_bytes(output.into())
        };
        write_frame(
            stream,
            &encode_response(api, h.request_api_version, h.correlation_id, &reply)?,
        )?;
        if rejected {
            return Err(denied());
        }
        if finished {
            return Ok(());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{first_username, valid_final};

    #[test]
    fn incomplete_scram_envelopes_are_rejected_before_the_library() {
        assert_eq!(first_username(b"n,,"), None);
        assert_eq!(first_username(b"n,a,n=x,r=y"), None);
        assert!(!valid_final(b""));
    }

    #[test]
    fn accepts_scram_envelopes_with_a_name_nonce_and_final_proof() {
        assert_eq!(first_username(b"n,,n=client,r=nonce"), Some("client"));
        assert_eq!(
            first_username(b"n,a=client,n=client,r=nonce"),
            Some("client")
        );
        assert!(valid_final(b"c=biws,r=nonce,p=YWJj"));
    }
}
