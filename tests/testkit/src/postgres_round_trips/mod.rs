//! Counts what a client sends to PostgreSQL and puts the server at a distance.
//!
//! Against a remote database the latency of a request is the number of round
//! trips it makes times the network distance, so a wall-clock assertion made
//! on a loopback database proves nothing and flakes. This proxy stands between
//! clients and PostgreSQL and counts, per connection pool, the exchanges that
//! make the server answer and the statements and transactions they carry, so a
//! test can state "this stage costs one statement and one round trip" and fail
//! when someone adds one.
//!
//! - A **round trip** is one `Query` (Simple Query) or one `Sync` (the end of
//!   an extended-protocol exchange, which is also how the driver pings).
//!   Statement logs miss the second kind: a ping is a bare `Sync`.
//! - A **statement** is one executed statement that is not transaction control
//!   (`BEGIN`, `COMMIT`, `ROLLBACK`, savepoints). A simple `Query` counts as
//!   one statement whatever it contains.
//! - A **transaction** is one `BEGIN`/`START TRANSACTION`.
//!
//! Every connection is attributed to the `application_name` of its startup
//! packet. Governed Runtime pools name their process and pool class
//! (`musteragent-runtime/{service}/{instance}` and
//! `…/{service}-maintenance/{instance}`), so one proxy in front of several
//! processes reports each pool of each process separately, and a test's own
//! fixture queries never pollute a budget.
//!
//! The proxy runs on its own operating-system threads, independent of any
//! async runtime, and forwards bytes as they arrive. With a one-way delay it is
//! a delay line: every chunk crosses `one_way` after it arrived, keeping its
//! order and spacing. The delay is not rounded to a timer tick: 1.5 ms stays
//! 1.5 ms instead of becoming 2 ms.

mod frames;
mod recording;

use std::collections::{BTreeMap, HashMap};
use std::io::{self, Read as _, Write as _};
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream};
use std::ops::{Add, Sub};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc;
use std::sync::{Arc, Mutex, PoisonError};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

pub use frames::BoundValue;
use frames::{FrontendSink, FrontendStream, Prepared, SqlClass};
pub use recording::{RecordedStatement, StatementRecording};

/// One-way distance from a production pod to a same-region managed PostgreSQL:
/// a round trip of about 3 ms.
pub const PRODUCTION_ONE_WAY: Duration = Duration::from_micros(1_500);

const CHUNK_BYTES: usize = 64 * 1024;

/// What crossed the proxy, for one connection pool or for all of them.
///
/// Subtract two snapshots to get what one stage cost.
#[derive(Debug, Copy, Clone, Default, Eq, PartialEq)]
pub struct PostgresTraffic {
    /// Exchanges the server answered: one per simple `Query`, one per `Sync`.
    pub round_trips: u64,
    /// The round trips that carried no statement: liveness checks.
    pub liveness_checks: u64,
    /// Executed statements that are not transaction control.
    pub statements: u64,
    /// Transactions begun.
    pub transactions: u64,
    /// Statements parsed (prepared) on a connection.
    pub preparations: u64,
    /// Connections opened.
    pub connections: u64,
}

impl Sub for PostgresTraffic {
    type Output = Self;

    fn sub(self, earlier: Self) -> Self {
        Self {
            round_trips: self.round_trips.saturating_sub(earlier.round_trips),
            liveness_checks: self.liveness_checks.saturating_sub(earlier.liveness_checks),
            statements: self.statements.saturating_sub(earlier.statements),
            transactions: self.transactions.saturating_sub(earlier.transactions),
            preparations: self.preparations.saturating_sub(earlier.preparations),
            connections: self.connections.saturating_sub(earlier.connections),
        }
    }
}

impl Add for PostgresTraffic {
    type Output = Self;

    fn add(self, other: Self) -> Self {
        Self {
            round_trips: self.round_trips + other.round_trips,
            liveness_checks: self.liveness_checks + other.liveness_checks,
            statements: self.statements + other.statements,
            transactions: self.transactions + other.transactions,
            preparations: self.preparations + other.preparations,
            connections: self.connections + other.connections,
        }
    }
}

#[derive(Default)]
struct Counters {
    round_trips: AtomicU64,
    liveness_checks: AtomicU64,
    statements: AtomicU64,
    transactions: AtomicU64,
    preparations: AtomicU64,
    connections: AtomicU64,
    open: AtomicU64,
}

impl Counters {
    fn snapshot(&self) -> PostgresTraffic {
        PostgresTraffic {
            round_trips: self.round_trips.load(Ordering::SeqCst),
            liveness_checks: self.liveness_checks.load(Ordering::SeqCst),
            statements: self.statements.load(Ordering::SeqCst),
            transactions: self.transactions.load(Ordering::SeqCst),
            preparations: self.preparations.load(Ordering::SeqCst),
            connections: self.connections.load(Ordering::SeqCst),
        }
    }
}

struct Shared {
    upstream: String,
    one_way: Duration,
    stopping: AtomicBool,
    totals: Counters,
    applications: Mutex<BTreeMap<String, Arc<Counters>>>,
    /// Both sockets of every live connection, to close them on drop.
    live: Mutex<HashMap<u64, [TcpStream; 2]>>,
    next_connection: AtomicU64,
    recording: recording::Recorder,
}

impl Shared {
    fn application(&self, name: &str) -> Arc<Counters> {
        Arc::clone(
            self.applications
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .entry(name.to_owned())
                .or_default(),
        )
    }
}

/// A loopback proxy in front of one PostgreSQL server.
///
/// The server must answer the driver's TLS probe with a refusal, as the
/// disposable test databases do; an encrypted session cannot be followed.
pub struct PostgresRoundTripMeter {
    connection_url: String,
    address: SocketAddr,
    shared: Arc<Shared>,
    accept: Option<JoinHandle<()>>,
}

impl PostgresRoundTripMeter {
    /// Starts a proxy in front of the server `upstream_url` names.
    pub async fn start(upstream_url: &str) -> io::Result<Self> {
        Self::start_at_distance(upstream_url, Duration::ZERO).await
    }

    /// Like [`Self::start`], and every byte additionally takes `one_way` to
    /// cross in each direction, so a loopback database answers like a remote
    /// one. [`PRODUCTION_ONE_WAY`] is the production distance.
    pub async fn start_at_distance(upstream_url: &str, one_way: Duration) -> io::Result<Self> {
        Self::bind(upstream_url, one_way)
    }

    fn bind(upstream_url: &str, one_way: Duration) -> io::Result<Self> {
        let (prefix, authority, suffix) = split_authority(upstream_url)?;
        let listener = TcpListener::bind(("127.0.0.1", 0))?;
        let address = listener.local_addr()?;
        let shared = Arc::new(Shared {
            // Kept as a name: a published container port may answer on only
            // one of the addresses `localhost` resolves to.
            upstream: authority.to_owned(),
            one_way,
            stopping: AtomicBool::new(false),
            totals: Counters::default(),
            applications: Mutex::default(),
            live: Mutex::default(),
            next_connection: AtomicU64::new(1),
            recording: recording::Recorder::default(),
        });
        let accept = {
            let shared = Arc::clone(&shared);
            std::thread::Builder::new()
                .name("postgres-proxy-accept".into())
                .spawn(move || accept_loop(&listener, &shared))?
        };
        Ok(Self {
            connection_url: format!("{prefix}{address}{suffix}"),
            address,
            shared,
            accept: Some(accept),
        })
    }

    /// The upstream URL with this proxy's address in place of the server's.
    #[must_use]
    pub fn connection_url(&self) -> &str {
        &self.connection_url
    }

    /// The delay each direction adds.
    #[must_use]
    pub fn one_way(&self) -> Duration {
        self.shared.one_way
    }

    /// Round trips made through this proxy by every connection so far.
    #[must_use]
    pub fn round_trips(&self) -> u64 {
        self.shared.totals.round_trips.load(Ordering::SeqCst)
    }

    /// The round trips among [`Self::round_trips`] that carried no statement:
    /// the pool's liveness checks as it lends a connection and takes it back.
    #[must_use]
    pub fn liveness_checks(&self) -> u64 {
        self.shared.totals.liveness_checks.load(Ordering::SeqCst)
    }

    /// Everything every connection sent so far.
    #[must_use]
    pub fn traffic(&self) -> PostgresTraffic {
        self.shared.totals.snapshot()
    }

    /// What the connections that started with `application_name` sent so far
    /// (zero if none did). A connection without the parameter counts as `""`.
    #[must_use]
    pub fn traffic_of(&self, application_name: &str) -> PostgresTraffic {
        self.shared
            .applications
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(application_name)
            .map(|counters| counters.snapshot())
            .unwrap_or_default()
    }

    /// [`Self::traffic_of`] for every application name seen so far.
    #[must_use]
    pub fn traffic_by_application(&self) -> BTreeMap<String, PostgresTraffic> {
        self.shared
            .applications
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .map(|(name, counters)| (name.clone(), counters.snapshot()))
            .collect()
    }

    /// Connections of `application_name` that are open right now.
    #[must_use]
    pub fn open_connections(&self, application_name: &str) -> u64 {
        self.shared
            .applications
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(application_name)
            .map_or(0, |counters| counters.open.load(Ordering::SeqCst))
    }

    /// Starts recording every prepared statement executed through the proxy,
    /// with one sample of the values bound to it, until the returned value is
    /// finished or dropped. One recording at a time.
    ///
    /// # Panics
    ///
    /// When another recording of this proxy is still running.
    #[must_use = "the recording stops when this value is dropped"]
    pub fn record_statements(&self) -> StatementRecording<'_> {
        StatementRecording::start(&self.shared.recording)
    }
}

impl Drop for PostgresRoundTripMeter {
    fn drop(&mut self) {
        self.shared.stopping.store(true, Ordering::SeqCst);
        // Wake the accept loop, then close every relayed connection so its
        // threads finish.
        let _ = TcpStream::connect(self.address);
        if let Some(accept) = self.accept.take() {
            let _ = accept.join();
        }
        for sockets in self
            .shared
            .live
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .values()
        {
            for socket in sockets {
                let _ = socket.shutdown(Shutdown::Both);
            }
        }
    }
}

fn accept_loop(listener: &TcpListener, shared: &Arc<Shared>) {
    for client in listener.incoming() {
        if shared.stopping.load(Ordering::SeqCst) {
            break;
        }
        let Ok(client) = client else {
            continue;
        };
        let shared = Arc::clone(shared);
        let _ = std::thread::Builder::new()
            .name("postgres-proxy-connection".into())
            .spawn(move || relay(client, &shared));
    }
}

fn relay(client: TcpStream, shared: &Arc<Shared>) {
    let Ok(server) = TcpStream::connect(&shared.upstream) else {
        return;
    };
    // The driver sends each exchange as one write; never delay it.
    let _ = client.set_nodelay(true);
    let _ = server.set_nodelay(true);
    let id = shared.next_connection.fetch_add(1, Ordering::SeqCst);
    let (Ok(client_handle), Ok(server_handle)) = (client.try_clone(), server.try_clone()) else {
        return;
    };
    shared
        .live
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .insert(id, [client_handle, server_handle]);
    let (Ok(client_write), Ok(server_write)) = (client.try_clone(), server.try_clone()) else {
        return;
    };
    let one_way = shared.one_way;
    let upstream = {
        let shared = Arc::clone(shared);
        std::thread::Builder::new()
            .name("postgres-proxy-frontend".into())
            .spawn(move || {
                let mut observer = ConnectionObserver::new(&shared);
                forward(client, server_write, one_way, |bytes| {
                    observer.observe(bytes)
                });
            })
    };
    forward(server, client_write, one_way, |_| ());
    if let Ok(upstream) = upstream {
        let _ = upstream.join();
    }
    shared
        .live
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .remove(&id);
}

/// Copies one direction, observing each chunk as it arrives and delivering it
/// `one_way` later. Chunks keep their order and their spacing: a delay line,
/// not a pause per chunk.
fn forward(
    mut source: TcpStream,
    mut sink: TcpStream,
    one_way: Duration,
    mut observe: impl FnMut(&[u8]),
) {
    let mut buffer = vec![0_u8; CHUNK_BYTES];
    if one_way.is_zero() {
        loop {
            let read = match source.read(&mut buffer) {
                Ok(0) | Err(_) => break,
                Ok(read) => read,
            };
            // Count before forwarding: once the server can answer, a test may
            // already be reading the counters.
            observe(&buffer[..read]);
            if sink.write_all(&buffer[..read]).is_err() {
                break;
            }
        }
        let _ = sink.shutdown(Shutdown::Write);
        return;
    }
    let (queue, due) = mpsc::channel::<(Instant, Vec<u8>)>();
    let deliver = std::thread::Builder::new()
        .name("postgres-proxy-delay".into())
        .spawn(move || {
            while let Ok((at, bytes)) = due.recv() {
                wait_until(at);
                if sink.write_all(&bytes).is_err() {
                    break;
                }
            }
            let _ = sink.shutdown(Shutdown::Write);
        });
    loop {
        let read = match source.read(&mut buffer) {
            Ok(0) | Err(_) => break,
            Ok(read) => read,
        };
        observe(&buffer[..read]);
        if queue
            .send((Instant::now() + one_way, buffer[..read].to_vec()))
            .is_err()
        {
            break;
        }
    }
    drop(queue);
    if let Ok(deliver) = deliver {
        let _ = deliver.join();
    }
}

/// Sleeps until shortly before `at`, then yields until it: an OS sleep alone
/// overshoots by up to a scheduler quantum, which would add a large fraction
/// of a production round trip to every crossing.
fn wait_until(at: Instant) {
    const SPIN: Duration = Duration::from_micros(400);
    let now = Instant::now();
    if at > now + SPIN {
        std::thread::sleep(at - now - SPIN);
    }
    while Instant::now() < at {
        std::thread::yield_now();
    }
}

/// Turns one connection's frontend stream into counter updates.
struct ConnectionObserver {
    shared: Arc<Shared>,
    application: Option<(String, Arc<Counters>)>,
    stream: FrontendStream,
}

impl ConnectionObserver {
    fn new(shared: &Arc<Shared>) -> Self {
        Self {
            shared: Arc::clone(shared),
            application: None,
            stream: FrontendStream::new(),
        }
    }

    fn observe(&mut self, bytes: &[u8]) {
        let mut stream = std::mem::replace(&mut self.stream, FrontendStream::new());
        stream.observe(bytes, self);
        self.stream = stream;
    }

    fn count(&self, counter: impl Fn(&Counters) -> &AtomicU64) {
        counter(&self.shared.totals).fetch_add(1, Ordering::SeqCst);
        if let Some((_, counters)) = &self.application {
            counter(counters).fetch_add(1, Ordering::SeqCst);
        }
    }

    fn count_class(&self, class: SqlClass) {
        match class {
            SqlClass::Begin => self.count(|counters| &counters.transactions),
            SqlClass::TransactionControl => {}
            SqlClass::Statement => self.count(|counters| &counters.statements),
        }
    }
}

impl Drop for ConnectionObserver {
    fn drop(&mut self) {
        if let Some((_, counters)) = &self.application {
            counters.open.fetch_sub(1, Ordering::SeqCst);
        }
    }
}

impl FrontendSink for ConnectionObserver {
    fn startup(&mut self, application_name: Option<&str>) {
        let name = application_name.unwrap_or_default().to_owned();
        let counters = self.shared.application(&name);
        counters.open.fetch_add(1, Ordering::SeqCst);
        self.application = Some((name, counters));
        self.count(|counters| &counters.connections);
    }

    fn round_trip(&mut self, liveness: bool) {
        self.count(|counters| &counters.round_trips);
        if liveness {
            self.count(|counters| &counters.liveness_checks);
        }
    }

    fn prepared(&mut self) {
        self.count(|counters| &counters.preparations);
    }

    fn simple_query(&mut self, class: SqlClass) {
        self.count_class(class);
    }

    fn executed(&mut self, statement: &Prepared, values: Option<&[BoundValue]>) {
        self.count_class(statement.class);
        if statement.class == SqlClass::Statement
            && let Some(values) = values
        {
            let application = self
                .application
                .as_ref()
                .map_or("", |(name, _)| name.as_str());
            self.shared.recording.record(
                application,
                &statement.sql,
                &statement.parameter_types,
                values,
            );
        }
    }

    fn wants_values(&self) -> bool {
        self.shared.recording.active()
    }
}

/// `scheme://user:password@` / `host:port` / `/database?options`.
fn split_authority(url: &str) -> io::Result<(&str, &str, &str)> {
    let scheme_end = url
        .find("://")
        .ok_or_else(|| invalid("PostgreSQL URL has no scheme"))?
        + 3;
    let rest = &url[scheme_end..];
    let host_end = scheme_end + rest.find(['/', '?']).unwrap_or(rest.len());
    // Credentials end at the last `@` before the path; a later one is data.
    let host_start = scheme_end
        + url[scheme_end..host_end]
            .rfind('@')
            .map_or(0, |index| index + 1);
    let authority = &url[host_start..host_end];
    if !authority.contains(':') {
        return Err(invalid("PostgreSQL URL must name an explicit port"));
    }
    Ok((&url[..host_start], authority, &url[host_end..]))
}

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message)
}

#[cfg(test)]
mod tests {
    use std::io::{Read as _, Write as _};
    use std::net::{TcpListener, TcpStream};
    use std::time::{Duration, Instant};

    use super::frames::tests::{message, session, startup};
    use super::{PostgresRoundTripMeter, PostgresTraffic, split_authority};

    /// A server that accepts one connection, answers the TLS probe with a
    /// refusal and then echoes one byte per message it is told to expect.
    fn server() -> (TcpListener, String) {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind fake server");
        let url = format!(
            "postgres://postgres:postgres@{}/postgres",
            listener.local_addr().expect("address")
        );
        (listener, url)
    }

    #[test]
    fn counts_each_pool_separately_and_forwards_every_byte() {
        let (listener, url) = server();
        let meter = PostgresRoundTripMeter::bind(&url, Duration::ZERO).expect("start proxy");
        let mut client = TcpStream::connect(
            meter
                .connection_url()
                .split_once('@')
                .and_then(|(_, rest)| rest.split_once('/'))
                .map(|(authority, _)| authority.to_owned())
                .expect("proxy authority"),
        )
        .expect("connect through proxy");
        let (mut upstream, _) = listener.accept().expect("proxied connection");
        let bytes = session();
        client.write_all(&bytes).expect("send session");
        let mut received = vec![0_u8; bytes.len()];
        upstream.read_exact(&mut received).expect("forwarded bytes");
        assert_eq!(received, bytes);

        let worker = meter.traffic_of("musteragent-runtime/worker/w-1");
        assert_eq!(
            worker,
            PostgresTraffic {
                round_trips: 8,
                liveness_checks: 1,
                // The two executions of the prepared SELECT; BEGIN, the
                // savepoint and COMMIT are transaction control.
                statements: 2,
                transactions: 1,
                preparations: 2,
                connections: 1,
            }
        );
        assert_eq!(meter.traffic(), worker);
        assert_eq!(meter.traffic_of("other"), PostgresTraffic::default());
        assert_eq!(meter.round_trips(), 8);
        assert_eq!(meter.liveness_checks(), 1);
        assert_eq!(meter.open_connections("musteragent-runtime/worker/w-1"), 1);
        drop(client);
        drop(upstream);
        let deadline = Instant::now() + Duration::from_secs(5);
        while meter.open_connections("musteragent-runtime/worker/w-1") != 0 {
            assert!(Instant::now() < deadline, "closed connection still open");
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    #[test]
    fn a_distant_server_answers_one_way_later_in_each_direction() {
        let (listener, url) = server();
        let one_way = Duration::from_micros(1_500);
        let meter = PostgresRoundTripMeter::bind(&url, one_way).expect("start proxy");
        let authority = meter
            .connection_url()
            .split_once('@')
            .and_then(|(_, rest)| rest.split_once('/'))
            .map(|(authority, _)| authority.to_owned())
            .expect("proxy authority");
        let mut client = TcpStream::connect(authority).expect("connect through proxy");
        client.set_nodelay(true).expect("nodelay");
        let (mut upstream, _) = listener.accept().expect("proxied connection");
        upstream.set_nodelay(true).expect("nodelay");
        let startup_message = startup(196_608, b"user\0postgres\0\0");
        client.write_all(&startup_message).expect("startup");
        let mut startup_bytes = vec![0_u8; startup_message.len()];
        upstream
            .read_exact(&mut startup_bytes)
            .expect("startup forwarded");
        let ping = message(b'S', &[]);
        let mut fastest = Duration::MAX;
        for _ in 0..20 {
            let started = Instant::now();
            client.write_all(&ping).expect("ping");
            let mut forwarded = [0_u8; 5];
            upstream.read_exact(&mut forwarded).expect("ping forwarded");
            upstream.write_all(b"Z").expect("answer");
            let mut answer = [0_u8; 1];
            client.read_exact(&mut answer).expect("answer forwarded");
            fastest = fastest.min(started.elapsed());
        }
        // A lower bound only: an upper bound would measure the machine.
        assert!(
            fastest >= one_way * 2,
            "a round trip crossed the delay line twice: {fastest:?}"
        );
        assert_eq!(meter.traffic().round_trips, 20);
        assert_eq!(meter.traffic().liveness_checks, 20);
    }

    #[test]
    fn only_the_server_address_is_replaced() {
        assert_eq!(
            split_authority("postgres://user:p%40ss@db.internal:5432/app?sslmode=disable")
                .expect("split"),
            (
                "postgres://user:p%40ss@",
                "db.internal:5432",
                "/app?sslmode=disable"
            ),
        );
        assert_eq!(
            split_authority("postgres://127.0.0.1:55432/postgres").expect("split"),
            ("postgres://", "127.0.0.1:55432", "/postgres"),
        );
        assert_eq!(
            split_authority("postgres://db:5432/app?options=a@b").expect("split"),
            ("postgres://", "db:5432", "/app?options=a@b"),
        );
        assert!(split_authority("postgres://localhost/postgres").is_err());
    }
}
