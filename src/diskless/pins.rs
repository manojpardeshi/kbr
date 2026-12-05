use kafka_rust_core::catalog_db::{Config, config, connect, database_error};
use kafka_rust_core::lifecycle::{PIN_OBJECTS, UNPIN_OBJECTS};
use postgres::Client;
use r2d2::{ManageConnection, Pool, PooledConnection};
use std::io;
use std::sync::Arc;
use std::time::Duration;

/// These sessions are independent of the catalog pool. A reader can hold a pin
/// while checking out a catalog connection, and concurrent GC can wait for all
/// older pins without an uninterrupted stream of newer reads extending them.
pub(super) struct Pins(Pool<Manager>);

struct Manager(Config);

impl ManageConnection for Manager {
    type Connection = Option<Client>;
    type Error = io::Error;

    fn connect(&self) -> io::Result<Self::Connection> {
        connect(&self.0).map(Some)
    }

    fn has_broken(&self, client: &mut Self::Connection) -> bool {
        client.as_ref().is_none_or(Client::is_closed)
    }

    fn is_valid(&self, client: &mut Self::Connection) -> io::Result<()> {
        client
            .as_mut()
            .ok_or_else(|| io::Error::other("lost object pin session"))?
            .simple_query("SELECT 1")
            .map_err(database_error)?;
        Ok(())
    }
}

pub(super) struct Pin(PooledConnection<Manager>);

impl Pins {
    pub(super) fn new(url: &str) -> io::Result<Arc<Self>> {
        let pool = Pool::builder()
            .max_size(4)
            .min_idle(Some(0))
            .test_on_check_out(false)
            .connection_timeout(Duration::from_secs(15))
            .build_unchecked(Manager(config(url)?));
        Ok(Arc::new(Self(pool)))
    }

    pub(super) fn pin(&self) -> io::Result<Pin> {
        let mut session = self
            .0
            .get()
            .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "object pin pool timed out"))?;
        if let Err(error) = session.as_mut().unwrap().query_one(PIN_OBJECTS, &[]) {
            // The server might have locked before the reply was lost.
            *session = None;
            return Err(database_error(error));
        }
        Ok(Pin(session))
    }
}

impl Pin {
    #[cfg(test)]
    pub(super) fn backend_pid(&mut self) -> i32 {
        self.0
            .as_mut()
            .unwrap()
            .query_one("SELECT pg_backend_pid()", &[])
            .unwrap()
            .get(0)
    }

    pub(super) fn register(&mut self, key: &str) -> io::Result<()> {
        self.0
            .as_mut()
            .unwrap()
            .execute(
                "INSERT INTO kafka_diskless.object_inventory(object_key) VALUES($1)",
                &[&key],
            )
            .map_err(database_error)?;
        Ok(())
    }
}

impl Drop for Pin {
    fn drop(&mut self) {
        if self
            .0
            .as_mut()
            .unwrap()
            .query_one(UNPIN_OBJECTS, &[])
            .is_err()
        {
            *self.0 = None;
        }
    }
}
