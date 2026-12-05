//! PostgreSQL connection settings shared by every catalog session.
use postgres::{Client, Config as PgConfig};
use postgres_rustls::MakeTlsConnector;
use rustls::pki_types::{CertificateDer, pem::PemObject};
use rustls::{ClientConfig, RootCertStore};
use std::io;
use std::path::PathBuf;
use std::time::Duration;
use url::Url;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Mode {
    Plain,
    Tls,
    VerifyFull,
}

#[derive(Clone)]
pub struct Config {
    pg: PgConfig,
    mode: Mode,
    root_cert: Option<PathBuf>,
}

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message)
}

fn tls_parameter(
    key: &str,
    value: &str,
    mode: &mut Option<Mode>,
    root: &mut Option<PathBuf>,
) -> io::Result<bool> {
    match key {
        "sslmode" => {
            if mode.is_some() {
                return Err(invalid("duplicate PostgreSQL sslmode"));
            }
            *mode = Some(match value {
                "disable" | "prefer" => Mode::Plain,
                "require" => Mode::Tls,
                "verify-full" => Mode::VerifyFull,
                _ => return Err(invalid("unsupported PostgreSQL sslmode")),
            });
            Ok(true)
        }
        "sslrootcert" => {
            if root.is_some() {
                return Err(invalid("duplicate PostgreSQL sslrootcert"));
            }
            if value.is_empty() {
                return Err(invalid("empty PostgreSQL sslrootcert"));
            }
            *root = Some(PathBuf::from(value));
            Ok(true)
        }
        _ => Ok(false),
    }
}

/// Strip options unsupported by tokio-postgres while retaining all ordinary
/// connection options. Parsing errors never reproduce the DSN or password.
fn connection_options(url: &str) -> io::Result<(String, Mode, Option<PathBuf>)> {
    let mut mode = None;
    let mut root = None;
    if url.starts_with("postgres://") || url.starts_with("postgresql://") {
        let mut parsed = Url::parse(url).map_err(|_| invalid("invalid PostgreSQL URL"))?;
        let pairs: Vec<(String, String)> = parsed.query_pairs().into_owned().collect();
        parsed.set_query(None);
        {
            let mut query = parsed.query_pairs_mut();
            for (key, value) in pairs {
                if !tls_parameter(&key, &value, &mut mode, &mut root)? {
                    query.append_pair(&key, &value);
                }
            }
        }
        // url::Url may leave a bare `?`; tokio-postgres accepts either form.
        Ok((parsed.to_string(), mode.unwrap_or(Mode::Plain), root))
    } else {
        // libpq keyword/value form, including quoted values and backslash escapes.
        let bytes = url.as_bytes();
        let mut pos = 0;
        let mut retained = Vec::new();
        while pos < bytes.len() {
            while pos < bytes.len() && bytes[pos].is_ascii_whitespace() {
                pos += 1;
            }
            if pos == bytes.len() {
                break;
            }
            let start = pos;
            while pos < bytes.len() && !bytes[pos].is_ascii_whitespace() && bytes[pos] != b'=' {
                pos += 1;
            }
            if pos == start || pos == bytes.len() || bytes[pos] != b'=' {
                return Err(invalid("invalid PostgreSQL connection option"));
            }
            let key = &url[start..pos];
            pos += 1;
            let mut value = Vec::new();
            let quoted = pos < bytes.len() && bytes[pos] == b'\'';
            if quoted {
                pos += 1;
            }
            let mut closed = !quoted;
            while pos < bytes.len() {
                let c = bytes[pos];
                if c == b'\\' {
                    pos += 1;
                    if pos == bytes.len() {
                        return Err(invalid("invalid PostgreSQL connection escape"));
                    }
                    value.push(bytes[pos]);
                } else if quoted && c == b'\'' {
                    pos += 1;
                    closed = true;
                    break;
                } else if !quoted && c.is_ascii_whitespace() {
                    break;
                } else {
                    value.push(c);
                }
                pos += 1;
            }
            if !closed || (pos < bytes.len() && !bytes[pos].is_ascii_whitespace()) {
                return Err(invalid("invalid PostgreSQL connection quote"));
            }
            let value = String::from_utf8(value)
                .map_err(|_| invalid("invalid PostgreSQL connection value"))?;
            if !tls_parameter(key, &value, &mut mode, &mut root)? {
                retained.push(&url[start..pos]);
            }
        }
        Ok((retained.join(" "), mode.unwrap_or(Mode::Plain), root))
    }
}

pub fn parse(url: &str) -> io::Result<Config> {
    let (dsn, mode, root_cert) = connection_options(url)?;
    let mut pg: PgConfig = dsn.parse().map_err(crate::catalog_db::database_error)?;
    pg.connect_timeout(Duration::from_secs(5));
    if mode != Mode::Plain {
        pg.ssl_mode(postgres::config::SslMode::Require);
    }
    if mode == Mode::VerifyFull && root_cert.is_none() {
        return Err(invalid("sslmode=verify-full requires sslrootcert"));
    }
    if mode == Mode::Plain && root_cert.is_some() {
        return Err(invalid(
            "sslrootcert requires sslmode=require or verify-full",
        ));
    }
    Ok(Config {
        pg,
        mode,
        root_cert,
    })
}

fn roots(path: Option<&PathBuf>) -> io::Result<RootCertStore> {
    let mut store = RootCertStore::empty();
    if let Some(path) = path {
        let certs = CertificateDer::pem_file_iter(path)
            .map_err(|_| invalid("cannot read PostgreSQL sslrootcert"))?;
        for cert in certs {
            let cert = cert.map_err(|_| invalid("invalid PostgreSQL sslrootcert"))?;
            store
                .add(cert)
                .map_err(|_| invalid("invalid PostgreSQL sslrootcert"))?;
        }
    } else {
        let certs = rustls_native_certs::load_native_certs();
        for cert in certs.certs {
            store
                .add(cert)
                .map_err(|_| invalid("invalid system TLS certificate"))?;
        }
    }
    if store.is_empty() {
        return Err(invalid("no PostgreSQL TLS trust roots available"));
    }
    Ok(store)
}

pub fn connect(config: &Config) -> io::Result<Client> {
    if config.mode == Mode::Plain {
        return config
            .pg
            .connect(postgres::NoTls)
            .map_err(crate::catalog_db::database_error);
    }
    // rustls checks the trust chain and DNS name for both require and
    // verify-full. This is intentionally stricter than libpq's require mode.
    let tls = ClientConfig::builder()
        .with_root_certificates(roots(config.root_cert.as_ref())?)
        .with_no_client_auth();
    config
        .pg
        .connect(MakeTlsConnector::new(
            postgres_rustls::tokio_rustls::TlsConnector::from(std::sync::Arc::new(tls)),
        ))
        .map_err(crate::catalog_db::database_error)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn parses_tls_uri_without_leaking_credentials() {
        let c = parse("postgresql://user:s%40cret@db.example.com/test?sslmode=verify-full&sslrootcert=%2Ftmp%2Froot.pem&application_name=kbr").unwrap();
        assert_eq!(c.mode, Mode::VerifyFull);
        assert_eq!(c.root_cert.unwrap(), PathBuf::from("/tmp/root.pem"));
        assert_eq!(c.pg.get_application_name(), Some("kbr"));
        let err = parse("postgresql://user:secret@db/test?sslmode=bogus")
            .err()
            .unwrap();
        assert!(!err.to_string().contains("secret"));
    }
    #[test]
    fn parses_keyword_dsn_with_quoted_password() {
        let c = parse("host=db.example.com user=kbr password='two words' dbname=test sslmode=require sslrootcert='/tmp/ca cert.pem'").unwrap();
        assert_eq!(c.mode, Mode::Tls);
        assert_eq!(c.root_cert.unwrap(), PathBuf::from("/tmp/ca cert.pem"));
    }
    #[test]
    fn verify_full_needs_ca_file() {
        assert_eq!(
            parse("host=db sslmode=verify-full").err().unwrap().kind(),
            io::ErrorKind::InvalidInput
        );
        assert!(parse("host=db sslmode=disable sslrootcert=/tmp/ca.pem").is_err());
        assert!(parse("postgresql://db/test?sslmode=require&sslmode=disable").is_err());
    }

    #[test]
    #[ignore = "requires a disposable TLS PostgreSQL server and KBR_TLS_TEST_URL"]
    fn verifies_server_tls_and_rejects_wrong_hostname() {
        let url = std::env::var("KBR_TLS_TEST_URL").unwrap();
        let mut client = connect(&parse(&url).unwrap()).unwrap();
        let tls: bool = client
            .query_one(
                "SELECT ssl FROM pg_stat_ssl WHERE pid=pg_backend_pid()",
                &[],
            )
            .unwrap()
            .get(0);
        assert!(tls);
        let wrong = url.replace("host=localhost", "host=wrong.example.test");
        assert!(connect(&parse(&wrong).unwrap()).is_err());
    }
}
