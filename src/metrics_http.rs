use crate::Broker;
use kafka_rust_core::metrics;
use std::{io, sync::Arc, thread};
use tiny_http::{Header, Method, Response, Server, StatusCode};

pub(crate) fn start(address: &str, broker: Arc<Broker>) -> io::Result<()> {
    let server = Server::http(address).map_err(io::Error::other)?;
    metrics::enable();
    eprintln!("metrics listening on {}", server.server_addr());
    thread::Builder::new()
        .name("prometheus".into())
        .spawn(move || {
            let content_type =
                Header::from_bytes("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
                    .unwrap();
            for request in server.incoming_requests() {
                if request.url().split('?').next() != Some("/metrics") {
                    let _ = request.respond(Response::empty(StatusCode(404)));
                } else if request.method() != &Method::Get {
                    let _ = request.respond(
                        Response::empty(StatusCode(405))
                            .with_header(Header::from_bytes("Allow", "GET").unwrap()),
                    );
                } else {
                    match broker.catalog_activity().and_then(metrics::render) {
                        Ok(body) => {
                            let _ = request.respond(
                                Response::from_data(body).with_header(content_type.clone()),
                            );
                        }
                        Err(_) => {
                            let _ = request.respond(
                                Response::from_string("metrics unavailable\n")
                                    .with_status_code(503),
                            );
                        }
                    }
                }
            }
        })?;
    Ok(())
}
