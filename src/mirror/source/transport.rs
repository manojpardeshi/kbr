//! Apply the same authenticated transport to bootstrap and advertised broker connections.
use super::{check_error, connect, encode_request, exchange, time_left};
use bytes::Bytes;
use kafka_protocol::messages::{
    ApiKey, ApiVersionsRequest, ApiVersionsResponse, SaslAuthenticateRequest,
    SaslAuthenticateResponse, SaslHandshakeRequest, SaslHandshakeResponse,
};
use kafka_protocol::protocol::StrBytes;
use rsasl::prelude::{Mechname, SASLClient, SASLConfig};
use rustls::pki_types::{CertificateDer, ServerName, pem::PemObject};
use rustls::{ClientConfig, ClientConnection, RootCertStore, StreamOwned};
use std::io::{self, Read, Write};
use std::net::TcpStream;
use std::sync::Arc;
use std::time::Instant;

fn config_error(detail: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, detail)
}

fn auth_error() -> io::Error {
    io::Error::new(
        io::ErrorKind::PermissionDenied,
        "upstream SASL authentication failed",
    )
}

#[derive(Default)]
pub(super) struct Security {
    tls: Option<Arc<ClientConfig>>,
    sasl: Option<Credentials>,
}

enum Credentials {
    Plain(Bytes),
    Scram(&'static str, Arc<SASLConfig>),
}

impl Security {
    pub(super) fn from_env() -> io::Result<Self> {
        Self::load(|name| {
            std::env::var_os(name)
                .map(|s| {
                    s.into_string()
                        .map_err(|_| config_error("invalid UTF-8 in mirror security configuration"))
                })
                .transpose()
        })
    }

    fn load(read: impl Fn(&str) -> io::Result<Option<String>>) -> io::Result<Self> {
        let username = read("KBR_MIRROR_SASL_USERNAME")?;
        let password = read("KBR_MIRROR_SASL_PASSWORD")?;
        let mechanism = read("KBR_MIRROR_SASL_MECHANISM")?;
        let protocol = read("KBR_MIRROR_SECURITY_PROTOCOL")?;
        // Preserve the original demo's credential-only SASL_PLAINTEXT mode.
        // Explicit mechanisms and trust configuration must never enable a downgrade.
        let implicit = if username.is_some() || password.is_some() {
            "SASL_PLAINTEXT"
        } else {
            "PLAINTEXT"
        };
        let (tls, sasl) = match protocol.as_deref().unwrap_or(implicit) {
            "PLAINTEXT" => (false, false),
            "SSL" => (true, false),
            "SASL_PLAINTEXT" => (false, true),
            "SASL_SSL" => (true, true),
            _ => return Err(config_error("invalid KBR_MIRROR_SECURITY_PROTOCOL")),
        };
        let ca = read("KBR_MIRROR_TLS_CA_FILE")?;
        if !tls && (ca.is_some() || (protocol.is_none() && mechanism.is_some())) {
            return Err(config_error(
                "set KBR_MIRROR_SECURITY_PROTOCOL explicitly when configuring TLS or a SASL mechanism",
            ));
        }
        let sasl = match (sasl, username, password) {
            (false, None, None) if mechanism.is_none() => None,
            (true, Some(user), Some(password)) if !user.is_empty() && !password.is_empty() => {
                let creds = match mechanism.as_deref().unwrap_or("PLAIN") {
                    "PLAIN" if !user.contains('\0') && !password.contains('\0') => {
                        Credentials::Plain(Bytes::from(format!("\0{user}\0{password}")))
                    }
                    name @ ("SCRAM-SHA-256" | "SCRAM-SHA-512") if tls => {
                        let mechanism = if name == "SCRAM-SHA-256" {
                            "SCRAM-SHA-256"
                        } else {
                            "SCRAM-SHA-512"
                        };
                        Credentials::Scram(
                            mechanism,
                            SASLConfig::with_credentials(None, user, password).map_err(|_| {
                                config_error("invalid upstream SCRAM configuration")
                            })?,
                        )
                    }
                    _ => {
                        return Err(config_error(
                            "unsupported upstream SASL configuration; use SCRAM-SHA-256 or SCRAM-SHA-512 with SASL_SSL, or PLAIN",
                        ));
                    }
                };
                Some(creds)
            }
            _ => {
                return Err(config_error(
                    "upstream SASL requires both a username and a password and a SASL security protocol",
                ));
            }
        };
        let tls = if tls {
            Some(Arc::new(tls_config(ca)?))
        } else {
            None
        };
        Ok(Self { tls, sasl })
    }

    pub(super) fn connect(&self, address: &str, deadline: Instant) -> io::Result<Connection> {
        let socket = Socket {
            tcp: connect(address, deadline)?,
            deadline,
        };
        let mut conn = if let Some(config) = &self.tls {
            let (host, _) = crate::endpoint::endpoint(address)?;
            let name = ServerName::try_from(host)
                .map_err(|_| config_error("invalid TLS broker hostname"))?;
            let mut tls = ClientConnection::new(config.clone(), name).map_err(io::Error::other)?;
            let mut socket = socket;
            while tls.is_handshaking() {
                tls.complete_io(&mut socket)?;
            }
            Connection::Tls(Box::new(StreamOwned::new(tls, socket)))
        } else {
            Connection::Plain(socket)
        };
        if let Some(credentials) = &self.sasl {
            credentials.authenticate(&mut conn, deadline)?;
        }
        Ok(conn)
    }
}

fn tls_config(ca: Option<String>) -> io::Result<ClientConfig> {
    let mut roots = RootCertStore::empty();
    if let Some(path) = ca {
        let bad_ca = || config_error(&format!("invalid upstream CA bundle: {path}"));
        for cert in CertificateDer::pem_file_iter(&path).map_err(|_| bad_ca())? {
            roots
                .add(cert.map_err(|_| bad_ca())?)
                .map_err(|_| bad_ca())?;
        }
    } else {
        roots.add_parsable_certificates(rustls_native_certs::load_native_certs().certs);
    }
    if roots.is_empty() {
        return Err(config_error("no trusted roots for upstream TLS"));
    }
    Ok(
        ClientConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
            .with_safe_default_protocol_versions()
            .map_err(io::Error::other)?
            .with_root_certificates(roots)
            .with_no_client_auth(),
    )
}

impl Credentials {
    fn authenticate(&self, conn: &mut Connection, deadline: Instant) -> io::Result<()> {
        let name = match self {
            Self::Plain(_) => "PLAIN",
            Self::Scram(name, _) => name,
        };
        // Identify the client before SASL (KIP-511), including when the
        // bootstrap service and advertised partition endpoints differ.
        let versions = ApiKey::ApiVersions;
        let version_request = ApiVersionsRequest::default()
            .with_client_software_name(StrBytes::from_static_str("kbr-mirror"))
            .with_client_software_version(StrBytes::from_static_str(env!("CARGO_PKG_VERSION")));
        let frame = encode_request(versions, 3, -4, &version_request)?;
        let response: ApiVersionsResponse = exchange(conn, &frame, versions, 3, -4, deadline)?;
        check_error("ApiVersions", response.error_code)?;

        let api = ApiKey::SaslHandshake;
        let request =
            SaslHandshakeRequest::default().with_mechanism(StrBytes::from_static_str(name));
        let frame = encode_request(api, 1, -1, &request)?;
        let response: SaslHandshakeResponse = exchange(conn, &frame, api, 1, -1, deadline)?;
        check_error("SaslHandshake", response.error_code)?;
        match self {
            Self::Plain(bytes) => {
                token(conn, bytes.clone(), -2, deadline)?;
            }
            Self::Scram(_, config) => {
                let selected = Mechname::parse(name.as_bytes()).map_err(|_| auth_error())?;
                let mut session = SASLClient::new(config.clone())
                    .start_suggested(&[selected])
                    .map_err(|_| auth_error())?;
                let mut output = Vec::new();
                session.step(None, &mut output).map_err(|_| auth_error())?;
                let challenge = token(conn, output.into(), -2, deadline)?;
                validate_challenge(&challenge)?;
                let mut output = Vec::new();
                session
                    .step(Some(&challenge), &mut output)
                    .map_err(|_| auth_error())?;
                let proof = token(conn, output.into(), -3, deadline)?;
                if !proof.starts_with(b"v=") || proof.len() <= 2 {
                    return Err(auth_error());
                }
                // Verify the server signature before issuing Metadata/Fetch.
                let state = session
                    .step(Some(&proof), &mut io::sink())
                    .map_err(|_| auth_error())?;
                if state.is_running() {
                    return Err(auth_error());
                }
            }
        }
        Ok(())
    }
}

// Validate Kafka's required server-first fields before passing them to the
// mechanism. Bound the PBKDF2 cost independently of the network timeout.
fn validate_challenge(challenge: &[u8]) -> io::Result<()> {
    let mut fields = std::str::from_utf8(challenge)
        .map_err(|_| auth_error())?
        .split(',');
    for attr in ["r=", "s=", "i="] {
        let value = fields
            .next()
            .and_then(|field| field.strip_prefix(attr))
            .filter(|v| !v.is_empty())
            .ok_or_else(auth_error)?;
        if attr == "i="
            && !value
                .parse::<u32>()
                .is_ok_and(|i| (4096..=1_000_000).contains(&i))
        {
            return Err(auth_error());
        }
    }
    Ok(())
}

fn token(conn: &mut Connection, payload: Bytes, id: i32, deadline: Instant) -> io::Result<Bytes> {
    let api = ApiKey::SaslAuthenticate;
    let frame = encode_request(
        api,
        1,
        id,
        &SaslAuthenticateRequest::default().with_auth_bytes(payload),
    )?;
    let response: SaslAuthenticateResponse = exchange(conn, &frame, api, 1, id, deadline)?;
    check_error("SaslAuthenticate", response.error_code)?;
    Ok(response.auth_bytes)
}

pub(super) struct Socket {
    tcp: TcpStream,
    deadline: Instant,
}

impl Read for Socket {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        self.tcp.set_read_timeout(Some(time_left(self.deadline)?))?;
        self.tcp.read(buf)
    }
}

impl Write for Socket {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.tcp
            .set_write_timeout(Some(time_left(self.deadline)?))?;
        self.tcp.write(buf)
    }
    fn flush(&mut self) -> io::Result<()> {
        self.tcp.flush()
    }
}

pub(super) enum Connection {
    Plain(Socket),
    Tls(Box<StreamOwned<ClientConnection, Socket>>),
}

impl Connection {
    pub(super) fn set_deadline(&mut self, deadline: Instant) {
        match self {
            Self::Plain(s) => s.deadline = deadline,
            Self::Tls(s) => s.sock.deadline = deadline,
        }
    }
}

impl Read for Connection {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        match self {
            Self::Plain(s) => s.read(buf),
            Self::Tls(s) => s.read(buf),
        }
    }
}

impl Write for Connection {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        match self {
            Self::Plain(s) => s.write(buf),
            Self::Tls(s) => s.write(buf),
        }
    }
    fn flush(&mut self) -> io::Result<()> {
        match self {
            Self::Plain(s) => s.flush(),
            Self::Tls(s) => s.flush(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn security_settings_do_not_downgrade() {
        for settings in [
            vec![("KBR_MIRROR_TLS_CA_FILE", "/tmp/ca")],
            vec![("KBR_MIRROR_SASL_MECHANISM", "SCRAM-SHA-512")],
            vec![
                ("KBR_MIRROR_SECURITY_PROTOCOL", "PLAINTEXT"),
                ("KBR_MIRROR_SASL_USERNAME", "test"),
            ],
            vec![("KBR_MIRROR_SECURITY_PROTOCOL", "SASL_SSL")],
        ] {
            assert!(
                Security::load(|name| Ok(settings
                    .iter()
                    .find(|(k, _)| *k == name)
                    .map(|(_, v)| (*v).to_owned())))
                .is_err()
            );
        }
    }
}
