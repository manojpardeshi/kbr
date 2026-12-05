mod broker;
mod diskless;
mod endpoint;
mod groups;
mod metrics_http;
mod mirror;
mod protocol;
mod security;
mod storage;
mod wake;

use broker::{Broker, Topic};
use security::login::{LOGIN_TIMEOUT, MAX_ESTABLISHED, MAX_PENDING, Slots};
use std::env;
use std::io;
use std::net::TcpListener;
use std::path::PathBuf;
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

fn invalid(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message)
}

struct Settings {
    listen: String,
    advertised: Option<String>,
    metrics_listen: Option<String>,
    listeners: Vec<String>,
    diskless: bool,
    require_security: bool,
    branch: String,
    data_dir: PathBuf,
    segment_bytes: u64,
}

impl Settings {
    fn parse() -> io::Result<Option<Self>> {
        let mut listen = "127.0.0.1:9092".to_owned();
        let mut advertised = None;
        let mut metrics_listen = None;
        let mut listeners = Vec::new();
        let mut diskless = false;
        let mut require_security = false;
        let mut branch = None;
        let mut data_dir = None;
        let mut segment_bytes = None;
        let mut args = env::args().skip(1);
        while let Some(option) = args.next() {
            if option == "--license" {
                print!("{}", kafka_rust_core::LICENSE_TEXT);
                return Ok(None);
            }
            if option == "--help" || option == "-h" {
                println!(
                    "kafka-broker [--require-security] [--listen HOST:PORT] [--metrics-listen HOST:PORT] [--diskless [--branch NAME] [--branch-listener NAME,BIND,ADVERTISE]...] [--advertise HOST:PORT] [--data-dir PATH] [--segment-bytes N]\n       {}\n       kafka-broker --license\nSet KBR_TLS_CERT_FILE, KBR_TLS_KEY_FILE and KBR_SCRAM_CREDENTIALS_FILE together to require SASL_SSL on every Kafka listener.",
                    mirror::USAGE
                );
                return Ok(None);
            }
            if option == "--require-security" {
                require_security = true;
                continue;
            }
            if option == "--diskless" {
                diskless = true;
                continue;
            }
            let value = args.next().ok_or_else(|| invalid("missing option value"))?;
            match option.as_str() {
                "--listen" => listen = value,
                "--metrics-listen" => metrics_listen = Some(value),
                "--advertise" => advertised = Some(value),
                "--branch" => branch = Some(value),
                "--branch-listener" => listeners.push(value),
                "--data-dir" => data_dir = Some(value.into()),
                "--segment-bytes" => {
                    segment_bytes =
                        Some(value.parse().map_err(|_| invalid("invalid segment size"))?);
                    if segment_bytes == Some(0) {
                        return Err(invalid("segment size must be positive"));
                    }
                }
                _ => return Err(invalid(&format!("unknown option {option}"))),
            }
        }
        if diskless && (data_dir.is_some() || segment_bytes.is_some()) {
            return Err(invalid(
                "--diskless uses PostgreSQL and Blob storage; omit local storage options",
            ));
        }
        if (branch.is_some() || !listeners.is_empty()) && !diskless {
            return Err(invalid("--branch requires --diskless"));
        }
        Ok(Some(Self {
            diskless,
            require_security,
            branch: branch.unwrap_or_else(|| kafka_rust_core::branch::ROOT.to_owned()),
            advertised,
            metrics_listen,
            listeners,
            listen,
            data_dir: data_dir.unwrap_or_else(|| PathBuf::from("data")),
            segment_bytes: segment_bytes.unwrap_or(128 * 1024 * 1024),
        }))
    }
}

fn main() -> io::Result<()> {
    let mut args = env::args().skip(1);
    if args.next().as_deref() == Some("mirror") {
        return mirror::run(args);
    }
    let Some(settings) = Settings::parse()? else {
        return Ok(());
    };
    let security = security::Security::from_env(settings.require_security)?.map(Arc::new);
    let advertised = settings
        .advertised
        .unwrap_or_else(|| settings.listen.clone());
    let mut endpoints = vec![(settings.branch, settings.listen, advertised)];
    for spec in settings.listeners {
        let mut fields = spec.split(',');
        let (Some(branch), Some(bind), Some(advertise), None) =
            (fields.next(), fields.next(), fields.next(), fields.next())
        else {
            return Err(invalid("expected --branch-listener NAME,BIND,ADVERTISE"));
        };
        endpoints.push((branch.to_owned(), bind.to_owned(), advertise.to_owned()));
    }
    let mut listeners = Vec::new();
    for (branch, bind, advertised) in endpoints {
        let listener = TcpListener::bind(&bind)?;
        let (host, port) = endpoint::endpoint(&advertised)?;
        let broker = if settings.diskless {
            Broker::open_diskless(host, port, &branch)?
        } else {
            Broker::open(&settings.data_dir, settings.segment_bytes, host, port)?
        };
        listeners.push((listener, advertised, Arc::new(broker)));
    }
    // Bind and validate the entire configuration before serving any branch.
    let primary = listeners.remove(0);
    if let Some(address) = settings.metrics_listen {
        metrics_http::start(&address, primary.2.clone())?;
    }
    for (listener, advertise, broker) in listeners {
        let security = security.clone();
        thread::Builder::new().spawn(move || {
            if let Err(e) = serve_listener(listener, advertise, broker, security) {
                eprintln!("listener stopped: {e}");
                std::process::exit(1);
            }
        })?;
    }
    serve_listener(primary.0, primary.1, primary.2, security)
}

fn serve_listener(
    listener: TcpListener,
    advertised: String,
    broker: Arc<Broker>,
    security: Option<Arc<security::Security>>,
) -> io::Result<()> {
    eprintln!(
        "broker 1 listening on {}, advertising {advertised} ({})",
        listener.local_addr()?,
        if security.is_some() {
            "SASL_SSL/SCRAM-SHA-256"
        } else {
            "PLAINTEXT"
        }
    );
    let pending = Slots::new(MAX_PENDING);
    let established = Slots::new(MAX_ESTABLISHED);
    loop {
        let (stream, peer) = match listener.accept() {
            Ok(connection) => connection,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        };
        let deadline = Instant::now() + LOGIN_TIMEOUT;
        let slots = if security.is_some() {
            &pending
        } else {
            &established
        };
        let Some(permit) = slots.try_take() else {
            continue;
        };
        stream.set_read_timeout(Some(Duration::from_secs(300)))?;
        stream.set_write_timeout(Some(Duration::from_secs(60)))?;
        stream.set_nodelay(true)?;
        let security = security.clone();
        let broker = Arc::clone(&broker);
        let established = established.clone();
        if let Err(error) = thread::Builder::new().spawn(move || {
            let result = match security {
                Some(settings) => {
                    settings.serve(stream, peer, &broker, deadline, permit, &established)
                }
                None => {
                    let _connection = permit;
                    protocol::serve(stream, &broker, false)
                }
            };
            if let Err(e) = result {
                eprintln!("connection closed: {e}");
            }
        }) {
            eprintln!("could not start connection: {error}");
        }
    }
}
