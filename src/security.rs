//! Listener configuration shared by all Kafka endpoints in this process.
pub(crate) mod login;
use crate::{Broker, invalid, protocol};
use base64::{Engine, engine::general_purpose::STANDARD};
use ring::{
    hmac,
    rand::{SecureRandom, SystemRandom},
};
use rsasl::callback::{Context, Request, SessionCallback, SessionData};
use rsasl::mechanisms::scram::properties::ScramStoredPassword;
use rsasl::prelude::{SASLConfig, SessionError, Validation};
use rsasl::property::{AuthId, AuthzId};
use rsasl::validate::{Validate, ValidationError};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject};
use rustls::{ServerConfig, ServerConnection};
use serde::Deserialize;
use std::{collections::HashMap, env, fs::File, io, net::TcpStream, sync::Arc, time::Duration};

pub(crate) struct Security {
    tls: Arc<ServerConfig>,
    sasl: Arc<SASLConfig>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Entry {
    username: String,
    iterations: u32,
    salt: String,
    stored_key: String,
    server_key: String,
}

struct Verifier {
    iterations: u32,
    salt: Vec<u8>,
    stored_key: [u8; 32],
    server_key: [u8; 32],
}

struct Users {
    users: HashMap<String, Verifier>,
    salt_key: hmac::Key,
    fake_stored_key: [u8; 32],
    fake_server_key: [u8; 32],
}

fn valid_username(name: &str) -> bool {
    !name.is_empty() && !name.contains([',', '='])
}

impl Users {
    fn fake_salt(&self, name: &str) -> hmac::Tag {
        hmac::sign(&self.salt_key, name.as_bytes())
    }

    fn load(file: File) -> io::Result<Self> {
        let entries: Vec<Entry> =
            serde_json::from_reader(file).map_err(|_| invalid("invalid SCRAM credential file"))?;
        let mut users = HashMap::new();
        for entry in entries {
            let decode = |s| {
                STANDARD
                    .decode(s)
                    .map_err(|_| invalid("invalid base64 verifier"))
            };
            let key = |s| {
                decode(s)?
                    .try_into()
                    .map_err(|_| invalid("invalid SCRAM key length"))
            };
            let salt = decode(&entry.salt)?;
            if !(4096..=1_000_000).contains(&entry.iterations)
                || salt.len() < 16
                || !valid_username(&entry.username)
            {
                return Err(invalid("invalid SCRAM username, salt or iteration count"));
            }
            let verifier = Verifier {
                iterations: entry.iterations,
                salt,
                stored_key: key(&entry.stored_key)?,
                server_key: key(&entry.server_key)?,
            };
            if users.insert(entry.username, verifier).is_some() {
                return Err(invalid("duplicate SCRAM username"));
            }
        }
        if users.is_empty() {
            return Err(invalid("empty SCRAM credential file"));
        }
        let random = SystemRandom::new();
        let rng_error = |_| io::Error::other("could not initialize SCRAM credentials");
        let salt_key = hmac::Key::generate(hmac::HMAC_SHA256, &random).map_err(rng_error)?;
        let mut fake_stored_key = [0; 32];
        let mut fake_server_key = [0; 32];
        random.fill(&mut fake_stored_key).map_err(rng_error)?;
        random.fill(&mut fake_server_key).map_err(rng_error)?;
        Ok(Self {
            users,
            salt_key,
            fake_stored_key,
            fake_server_key,
        })
    }
}

pub(crate) struct Authenticated;
impl Validation for Authenticated {
    type Value = bool;
}

impl SessionCallback for Users {
    fn callback(
        &self,
        _: &SessionData,
        context: &Context,
        request: &mut Request,
    ) -> Result<(), SessionError> {
        if let Some(name) = context.get_ref::<AuthId>() {
            // Supplying a verifier in both cases gives unknown accounts the
            // same exchange shape. Their per-name salt is stable until restart.
            let salt = self.fake_salt(name);
            let verifier = match self.users.get(name) {
                Some(user) => ScramStoredPassword::new(
                    user.iterations,
                    &user.salt,
                    &user.stored_key,
                    &user.server_key,
                ),
                None => ScramStoredPassword::new(
                    16384,
                    salt.as_ref(),
                    &self.fake_stored_key,
                    &self.fake_server_key,
                ),
            };
            request.satisfy::<ScramStoredPassword>(&verifier)?;
        }
        Ok(())
    }

    fn validate(
        &self,
        _: &SessionData,
        context: &Context,
        result: &mut Validate<'_>,
    ) -> Result<(), ValidationError> {
        let id = context.get_ref::<AuthId>();
        let allowed = id.is_some_and(|name| self.users.contains_key(name))
            && context
                .get_ref::<AuthzId>()
                .is_none_or(|name| Some(name) == id);
        result.finalize::<Authenticated>(allowed);
        Ok(())
    }
}

impl Security {
    pub(crate) fn from_env(required: bool) -> io::Result<Option<Self>> {
        let files = [
            "KBR_TLS_CERT_FILE",
            "KBR_TLS_KEY_FILE",
            "KBR_SCRAM_CREDENTIALS_FILE",
        ]
        .map(env::var_os);
        if !required && files.iter().all(Option::is_none) {
            return Ok(None);
        }
        let [Some(cert), Some(key), Some(users)] = files else {
            return Err(invalid(
                "set KBR_TLS_CERT_FILE, KBR_TLS_KEY_FILE and KBR_SCRAM_CREDENTIALS_FILE together",
            ));
        };
        let [cert_path, key_path, users_path] = [cert, key, users].map(std::path::PathBuf::from);
        let chain = CertificateDer::pem_file_iter(&cert_path)
            .and_then(|certs| certs.collect::<Result<Vec<_>, _>>())
            .map_err(|_| {
                invalid(&format!(
                    "cannot read PEM certificate chain from {}",
                    cert_path.display()
                ))
            })?;
        let key = PrivateKeyDer::from_pem_file(&key_path).map_err(|_| {
            invalid(&format!(
                "cannot read an unencrypted PEM private key from {}",
                key_path.display()
            ))
        })?;
        let tls =
            ServerConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
                .with_safe_default_protocol_versions()
                .map_err(|_| invalid("could not configure TLS versions"))?
                .with_no_client_auth()
                .with_single_cert(chain, key)
                .map_err(|_| {
                    invalid(&format!(
                        "invalid TLS certificate chain {} or key {}",
                        cert_path.display(),
                        key_path.display()
                    ))
                })?;
        let users = File::open(&users_path).and_then(Users::load).map_err(|e| {
            io::Error::new(
                e.kind(),
                format!("SCRAM credentials {}: {e}", users_path.display()),
            )
        })?;
        let sasl = SASLConfig::builder()
            .with_defaults()
            .with_callback(users)
            .map_err(|_| invalid("could not configure SCRAM"))?;
        Ok(Some(Self {
            tls: Arc::new(tls),
            sasl,
        }))
    }

    pub(crate) fn serve(
        &self,
        socket: TcpStream,
        peer: std::net::SocketAddr,
        broker: &Broker,
        deadline: std::time::Instant,
        pending: login::Permit,
        established: &login::Slots,
    ) -> io::Result<()> {
        let conn = ServerConnection::new(self.tls.clone()).map_err(io::Error::other)?;
        let mut stream = login::LoginStream::new(conn, socket, deadline);
        let mut attempted_user = None;
        let mut established_permit = None;
        let result = protocol::sasl::authenticate(
            &mut stream,
            broker,
            &self.sasl,
            &mut attempted_user,
            || {
                if std::time::Instant::now() >= deadline {
                    return Err(io::Error::new(
                        io::ErrorKind::TimedOut,
                        "login deadline expired",
                    ));
                }
                established_permit =
                    Some(established.try_take().ok_or_else(|| {
                        io::Error::other("authenticated listener capacity reached")
                    })?);
                Ok(())
            },
        )
        .and_then(|()| stream.finish());
        let stream = match result {
            Ok(stream) => stream,
            Err(error) => {
                let name = attempted_user.as_deref().unwrap_or("<unavailable>");
                eprintln!(
                    "login failed peer={peer} username={name:?} reason={:?}",
                    error.kind()
                );
                std::thread::sleep(Duration::from_millis(100));
                return Ok(());
            }
        };
        let _connection = established_permit
            .ok_or_else(|| io::Error::other("missing authenticated connection permit"))?;
        drop(pending);
        protocol::serve(stream, broker, true)
    }
}

#[cfg(test)]
mod verifier_tests {
    use super::*;

    fn entry(name: &str) -> File {
        use std::io::{Seek, Write};
        let fixture_key = STANDARD.encode([1u8; 32]);
        let mut file = tempfile::tempfile().unwrap();
        write!(&mut file, r#"[{{"username":"{name}","salt":"{fixture_key}","iterations":16384,"stored_key":"{fixture_key}","server_key":"{fixture_key}"}}]"#).unwrap();
        file.rewind().unwrap();
        file
    }

    #[test]
    fn unknown_names_have_stable_salts_scoped_to_one_process_configuration() {
        let users = Users::load(entry("known")).unwrap();
        let second = Users::load(entry("known")).unwrap();
        let salt = users.fake_salt("unknown");
        assert_eq!(salt.as_ref(), users.fake_salt("unknown").as_ref());
        assert_ne!(salt.as_ref(), users.fake_salt("different").as_ref());
        assert_ne!(salt.as_ref(), second.fake_salt("unknown").as_ref());
    }

    #[test]
    fn credential_file_rejects_scram_name_delimiters() {
        for name in ["has,comma", "has=equals"] {
            assert!(Users::load(entry(name)).is_err());
        }
    }
}
