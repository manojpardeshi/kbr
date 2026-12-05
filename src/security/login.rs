//! Admission and socket deadlines for Kafka listeners.
use rustls::{ServerConnection, StreamOwned};
use std::io::{self, Read, Write};
use std::net::TcpStream;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

pub(crate) const LOGIN_TIMEOUT: Duration = Duration::from_secs(10);
pub(crate) const MAX_PENDING: usize = 16;
pub(crate) const MAX_ESTABLISHED: usize = 128;

#[derive(Clone)]
pub(crate) struct Slots {
    used: Arc<AtomicUsize>,
    limit: usize,
}

impl Slots {
    pub(crate) fn new(limit: usize) -> Self {
        Self {
            used: Arc::new(AtomicUsize::new(0)),
            limit,
        }
    }

    pub(crate) fn try_take(&self) -> Option<Permit> {
        self.used
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |used| {
                (used < self.limit).then_some(used + 1)
            })
            .ok()?;
        Some(Permit(self.used.clone()))
    }
}

pub(crate) struct Permit(Arc<AtomicUsize>);

impl Drop for Permit {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

// rustls can issue several underlying socket reads for one Kafka frame.
// Recompute the remaining time on each socket operation, including TLS setup.
struct LoginSocket {
    socket: TcpStream,
    deadline: Instant,
}

impl LoginSocket {
    fn new(socket: TcpStream, deadline: Instant) -> Self {
        Self { socket, deadline }
    }

    fn remaining(&self) -> io::Result<Duration> {
        let remaining = self.deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "login deadline expired",
            ));
        }
        Ok(remaining)
    }
}

impl Read for LoginSocket {
    fn read(&mut self, bytes: &mut [u8]) -> io::Result<usize> {
        self.socket.set_read_timeout(Some(self.remaining()?))?;
        self.socket.read(bytes)
    }
}

impl Write for LoginSocket {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.socket.set_write_timeout(Some(self.remaining()?))?;
        self.socket.write(bytes)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.remaining()?;
        self.socket.flush()
    }
}

// Also enforce the deadline when rustls can satisfy an application read or
// write from its own buffers without touching the underlying socket.
pub(super) struct LoginStream(StreamOwned<ServerConnection, LoginSocket>);

impl LoginStream {
    pub(super) fn new(conn: ServerConnection, socket: TcpStream, deadline: Instant) -> Self {
        Self(StreamOwned::new(conn, LoginSocket::new(socket, deadline)))
    }

    pub(super) fn finish(self) -> io::Result<StreamOwned<ServerConnection, TcpStream>> {
        self.0.sock.remaining()?;
        let (conn, transport) = self.0.into_parts();
        transport
            .socket
            .set_read_timeout(Some(Duration::from_secs(300)))?;
        transport
            .socket
            .set_write_timeout(Some(Duration::from_secs(60)))?;
        Ok(StreamOwned::new(conn, transport.socket))
    }
}

impl Read for LoginStream {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        self.0.sock.remaining()?;
        self.0.read(buf)
    }
}

impl Write for LoginStream {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0.sock.remaining()?;
        self.0.write(buf)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.0.sock.remaining()?;
        self.0.flush()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::TcpListener;

    #[test]
    fn held_logins_expire_without_consuming_established_slots() -> io::Result<()> {
        let listener = TcpListener::bind("127.0.0.1:0")?;
        let pending = Slots::new(2);
        let established = Slots::new(1);
        let mut clients = Vec::new();
        let mut logins = Vec::new();
        // Two idle local clients hold both slots in this test listener.
        for _ in 0..2 {
            clients.push(TcpStream::connect(listener.local_addr()?)?);
            let (socket, _) = listener.accept()?;
            let deadline = Instant::now() + Duration::from_millis(80);
            logins.push((
                LoginSocket::new(socket, deadline),
                pending.try_take().unwrap(),
            ));
        }
        assert!(pending.try_take().is_none());
        let connected = established.try_take().unwrap();
        for (mut socket, _slot) in logins {
            let err = socket.read(&mut [0]).unwrap_err();
            assert!(matches!(
                err.kind(),
                io::ErrorKind::TimedOut | io::ErrorKind::WouldBlock
            ));
        }
        let _replacement = pending.try_take().unwrap();
        assert!(established.try_take().is_none());
        drop(connected);
        assert!(established.try_take().is_some());
        Ok(())
    }

    #[test]
    fn buffered_socket_data_cannot_extend_an_expired_login() -> io::Result<()> {
        let listener = TcpListener::bind("127.0.0.1:0")?;
        let mut client = TcpStream::connect(listener.local_addr()?)?;
        let (socket, _) = listener.accept()?;
        client.write_all(&[1])?;
        let mut login = LoginSocket::new(socket, Instant::now());
        assert_eq!(
            login.read(&mut [0]).unwrap_err().kind(),
            io::ErrorKind::TimedOut
        );
        assert_eq!(
            login.remaining().unwrap_err().kind(),
            io::ErrorKind::TimedOut
        );
        Ok(())
    }
}
