//! Follows the frontend half of the PostgreSQL wire protocol.
//!
//! Only what a budget or a plan-shape check needs is kept: the startup
//! parameters (to attribute a connection to its pool), the text and parameter
//! types of every prepared statement, the portal each `Execute` runs and, when
//! asked, the values bound to it. Every other message body is skipped as it
//! streams past.

use std::collections::HashMap;
use std::sync::Arc;

const QUERY: u8 = b'Q';
const SYNC: u8 = b'S';
const PARSE: u8 = b'P';
const BIND: u8 = b'B';
const DESCRIBE: u8 = b'D';
const EXECUTE: u8 = b'E';
const CLOSE: u8 = b'C';
/// A startup packet carries a length and a code and no type byte.
const STARTUP_HEADER_BYTES: usize = 8;
const MESSAGE_HEADER_BYTES: usize = 5;
const PROTOCOL_MAJOR_VERSION: usize = 3;

/// What a statement does to the transaction state of its session.
#[derive(Debug, Copy, Clone, Eq, PartialEq)]
pub(super) enum SqlClass {
    /// `BEGIN` or `START TRANSACTION`, with whatever the same message sets.
    Begin,
    /// Ends a transaction or manages a savepoint.
    TransactionControl,
    /// Anything else: one statement of work.
    Statement,
}

/// Classifies `sql` by its first keyword, after whitespace and comments.
pub(super) fn classify(sql: &str) -> SqlClass {
    match first_keyword(sql).to_ascii_uppercase().as_str() {
        "BEGIN" | "START" => SqlClass::Begin,
        "COMMIT" | "END" | "ROLLBACK" | "ABORT" | "SAVEPOINT" | "RELEASE" => {
            SqlClass::TransactionControl
        }
        _ => SqlClass::Statement,
    }
}

/// The first keyword of `sql`, skipping whitespace, `--` and `/* */` comments.
pub(crate) fn first_keyword(sql: &str) -> &str {
    let mut rest = sql;
    loop {
        rest = rest.trim_start();
        if let Some(comment) = rest.strip_prefix("--") {
            rest = comment.split_once('\n').map_or("", |(_, after)| after);
        } else if let Some(comment) = rest.strip_prefix("/*") {
            rest = comment.split_once("*/").map_or("", |(_, after)| after);
        } else {
            break;
        }
    }
    let end = rest
        .find(|character: char| !character.is_ascii_alphabetic())
        .unwrap_or(rest.len());
    &rest[..end]
}

/// A statement as `Parse` declared it.
#[derive(Debug)]
pub(super) struct Prepared {
    pub(super) sql: Arc<str>,
    pub(super) parameter_types: Arc<[u32]>,
    pub(super) class: SqlClass,
}

/// One value a client bound to a statement: its wire format code (0 text,
/// 1 binary) and its bytes, `None` for NULL.
#[derive(Debug, Clone, Eq, PartialEq)]
pub struct BoundValue {
    pub format: i16,
    pub bytes: Option<Vec<u8>>,
}

#[derive(Debug)]
struct Portal {
    statement: Arc<Prepared>,
    values: Option<Vec<BoundValue>>,
}

/// Receives what the frontend stream does, in order.
pub(super) trait FrontendSink {
    /// The startup packet of a protocol-3 session.
    fn startup(&mut self, application_name: Option<&str>);
    /// An exchange the server answers; `liveness` when it carried no statement.
    fn round_trip(&mut self, liveness: bool);
    /// A statement was parsed.
    fn prepared(&mut self);
    /// A simple `Query` message.
    fn simple_query(&mut self, class: SqlClass);
    /// An `Execute` of a prepared statement, with the values bound to its
    /// portal when [`FrontendSink::wants_values`] said so at `Bind`.
    fn executed(&mut self, statement: &Prepared, values: Option<&[BoundValue]>);
    /// Whether `Bind` keeps the bound values for the next `Execute`.
    fn wants_values(&self) -> bool;
}

/// Follows frontend message boundaries across any chunking of the stream.
pub(super) struct FrontendStream {
    /// Until the startup packet is seen, packets have no type byte.
    startup: bool,
    /// An extended-protocol exchange has begun and its `Sync` is still due.
    exchange_open: bool,
    header: Vec<u8>,
    kind: u8,
    body: Vec<u8>,
    retain: bool,
    body_remaining: usize,
    prepared: HashMap<String, Arc<Prepared>>,
    portals: HashMap<String, Portal>,
}

impl FrontendStream {
    pub(super) fn new() -> Self {
        Self {
            startup: true,
            exchange_open: false,
            header: Vec::with_capacity(STARTUP_HEADER_BYTES),
            kind: 0,
            body: Vec::new(),
            retain: false,
            body_remaining: 0,
            prepared: HashMap::new(),
            portals: HashMap::new(),
        }
    }

    pub(super) fn observe(&mut self, mut bytes: &[u8], sink: &mut impl FrontendSink) {
        while !bytes.is_empty() {
            if self.body_remaining > 0 {
                let taken = self.body_remaining.min(bytes.len());
                if self.retain {
                    self.body.extend_from_slice(&bytes[..taken]);
                }
                self.body_remaining -= taken;
                bytes = &bytes[taken..];
                if self.body_remaining == 0 {
                    self.finish_message(sink);
                }
                continue;
            }
            let header_bytes = if self.startup {
                STARTUP_HEADER_BYTES
            } else {
                MESSAGE_HEADER_BYTES
            };
            let taken = (header_bytes - self.header.len()).min(bytes.len());
            self.header.extend_from_slice(&bytes[..taken]);
            bytes = &bytes[taken..];
            if self.header.len() < header_bytes {
                return;
            }
            self.begin_message();
            self.header.clear();
            if self.body_remaining == 0 {
                self.finish_message(sink);
            }
        }
    }

    fn begin_message(&mut self) {
        self.body.clear();
        if self.startup {
            self.kind = 0;
            self.body_remaining = be_u32(&self.header[..4]).saturating_sub(STARTUP_HEADER_BYTES);
            // A TLS, GSS or cancel probe keeps the session in its startup phase.
            self.retain = be_u32(&self.header[4..]) >> 16 == PROTOCOL_MAJOR_VERSION;
        } else {
            self.kind = self.header[0];
            // The length counts itself but not the type byte.
            self.body_remaining = be_u32(&self.header[1..]).saturating_sub(4);
            self.retain = matches!(self.kind, QUERY | PARSE | BIND | EXECUTE | CLOSE);
        }
        if self.retain {
            self.body.reserve(self.body_remaining);
        }
    }

    fn finish_message(&mut self, sink: &mut impl FrontendSink) {
        if self.startup {
            if self.retain {
                self.startup = false;
                sink.startup(startup_parameter(&self.body, "application_name"));
            }
            return;
        }
        let body = std::mem::take(&mut self.body);
        match self.kind {
            QUERY => {
                sink.simple_query(classify(cstr(&body, 0).map_or("", |(sql, _)| sql)));
                sink.round_trip(false);
            }
            SYNC => {
                let liveness = !std::mem::take(&mut self.exchange_open);
                sink.round_trip(liveness);
            }
            PARSE => {
                self.exchange_open = true;
                if let Some((name, prepared)) = parse_message(&body) {
                    self.prepared.insert(name, Arc::new(prepared));
                    sink.prepared();
                }
            }
            BIND => {
                self.exchange_open = true;
                if let Some((portal, statement, values)) = bind_message(&body, sink.wants_values())
                    && let Some(statement) = self.prepared.get(&statement)
                {
                    let statement = Arc::clone(statement);
                    self.portals.insert(portal, Portal { statement, values });
                }
            }
            EXECUTE => {
                self.exchange_open = true;
                if let Some((portal, _)) = cstr(&body, 0)
                    && let Some(bound) = self.portals.get(portal)
                {
                    sink.executed(&bound.statement, bound.values.as_deref());
                }
            }
            CLOSE => {
                self.exchange_open = true;
                if let (Some(&target), Some((name, _))) = (body.first(), cstr(&body, 1)) {
                    match target {
                        b'S' => {
                            self.prepared.remove(name);
                        }
                        b'P' => {
                            self.portals.remove(name);
                        }
                        _ => {}
                    }
                }
            }
            DESCRIBE => self.exchange_open = true,
            _ => {}
        }
        self.body = body;
        self.body.clear();
    }
}

fn parse_message(body: &[u8]) -> Option<(String, Prepared)> {
    let (name, offset) = cstr(body, 0)?;
    let (sql, offset) = cstr(body, offset)?;
    let count = usize::from(be_u16(body.get(offset..offset + 2)?));
    let mut types = Vec::with_capacity(count);
    let mut offset = offset + 2;
    for _ in 0..count {
        types.push(u32::from_be_bytes(
            body.get(offset..offset + 4)?.try_into().ok()?,
        ));
        offset += 4;
    }
    Some((
        name.to_owned(),
        Prepared {
            sql: Arc::from(sql),
            parameter_types: Arc::from(types),
            class: classify(sql),
        },
    ))
}

type BindMessage = (String, String, Option<Vec<BoundValue>>);

fn bind_message(body: &[u8], keep_values: bool) -> Option<BindMessage> {
    let (portal, offset) = cstr(body, 0)?;
    let (statement, offset) = cstr(body, offset)?;
    if !keep_values {
        return Some((portal.to_owned(), statement.to_owned(), None));
    }
    let format_count = usize::from(be_u16(body.get(offset..offset + 2)?));
    let mut offset = offset + 2;
    let mut formats = Vec::with_capacity(format_count);
    for _ in 0..format_count {
        formats.push(i16::from_be_bytes(
            body.get(offset..offset + 2)?.try_into().ok()?,
        ));
        offset += 2;
    }
    let value_count = usize::from(be_u16(body.get(offset..offset + 2)?));
    offset += 2;
    let mut values = Vec::with_capacity(value_count);
    for index in 0..value_count {
        let length = i32::from_be_bytes(body.get(offset..offset + 4)?.try_into().ok()?);
        offset += 4;
        let bytes = match usize::try_from(length) {
            Err(_) => None,
            Ok(length) => {
                let bytes = body.get(offset..offset + length)?.to_vec();
                offset += length;
                Some(bytes)
            }
        };
        // No codes: all text. One code: every value. Otherwise one each.
        let format = match formats.as_slice() {
            [] => 0,
            [format] => *format,
            formats => *formats.get(index)?,
        };
        values.push(BoundValue { format, bytes });
    }
    Some((portal.to_owned(), statement.to_owned(), Some(values)))
}

/// The value of one startup parameter: `key\0value\0` pairs, then `\0`.
fn startup_parameter<'a>(body: &'a [u8], wanted: &str) -> Option<&'a str> {
    let mut offset = 0;
    while let Some((key, after_key)) = cstr(body, offset) {
        if key.is_empty() {
            return None;
        }
        let (value, after_value) = cstr(body, after_key)?;
        if key == wanted {
            return Some(value);
        }
        offset = after_value;
    }
    None
}

/// The NUL-terminated string at `offset` and the offset after its NUL.
fn cstr(body: &[u8], offset: usize) -> Option<(&str, usize)> {
    let rest = body.get(offset..)?;
    let end = rest.iter().position(|byte| *byte == 0)?;
    let text = std::str::from_utf8(&rest[..end]).ok()?;
    Some((text, offset + end + 1))
}

fn be_u32(bytes: &[u8]) -> usize {
    let mut value = [0_u8; 4];
    value.copy_from_slice(&bytes[..4]);
    u32::from_be_bytes(value) as usize
}

fn be_u16(bytes: &[u8]) -> u16 {
    u16::from_be_bytes([bytes[0], bytes[1]])
}

#[cfg(test)]
pub(super) mod tests {
    use super::{BoundValue, FrontendSink, FrontendStream, Prepared, SqlClass, classify};

    #[derive(Default)]
    struct Seen {
        application: Option<String>,
        round_trips: u64,
        liveness: u64,
        prepared: u64,
        queries: Vec<SqlClass>,
        executed: Vec<(String, Vec<u32>, Option<Vec<BoundValue>>)>,
        keep_values: bool,
    }

    impl FrontendSink for Seen {
        fn startup(&mut self, application_name: Option<&str>) {
            self.application = application_name.map(str::to_owned);
        }
        fn round_trip(&mut self, liveness: bool) {
            self.round_trips += 1;
            self.liveness += u64::from(liveness);
        }
        fn prepared(&mut self) {
            self.prepared += 1;
        }
        fn simple_query(&mut self, class: SqlClass) {
            self.queries.push(class);
        }
        fn executed(&mut self, statement: &Prepared, values: Option<&[BoundValue]>) {
            self.executed.push((
                statement.sql.to_string(),
                statement.parameter_types.to_vec(),
                values.map(<[BoundValue]>::to_vec),
            ));
        }
        fn wants_values(&self) -> bool {
            self.keep_values
        }
    }

    pub(in crate::postgres_round_trips) fn message(kind: u8, body: &[u8]) -> Vec<u8> {
        let mut bytes = vec![kind];
        bytes.extend_from_slice(&u32::try_from(body.len() + 4).expect("length").to_be_bytes());
        bytes.extend_from_slice(body);
        bytes
    }

    pub(in crate::postgres_round_trips) fn startup(code: u32, body: &[u8]) -> Vec<u8> {
        let mut bytes = u32::try_from(body.len() + 8)
            .expect("length")
            .to_be_bytes()
            .to_vec();
        bytes.extend_from_slice(&code.to_be_bytes());
        bytes.extend_from_slice(body);
        bytes
    }

    fn parse(name: &str, sql: &str, types: &[u32]) -> Vec<u8> {
        let mut body = format!("{name}\0{sql}\0").into_bytes();
        body.extend_from_slice(&u16::try_from(types.len()).expect("count").to_be_bytes());
        for oid in types {
            body.extend_from_slice(&oid.to_be_bytes());
        }
        message(b'P', &body)
    }

    fn bind(statement: &str, values: &[Option<&[u8]>]) -> Vec<u8> {
        let mut body = format!("\0{statement}\0").into_bytes();
        body.extend_from_slice(&1_u16.to_be_bytes());
        body.extend_from_slice(&1_i16.to_be_bytes());
        body.extend_from_slice(&u16::try_from(values.len()).expect("count").to_be_bytes());
        for value in values {
            match value {
                None => body.extend_from_slice(&(-1_i32).to_be_bytes()),
                Some(bytes) => {
                    body.extend_from_slice(
                        &i32::try_from(bytes.len()).expect("length").to_be_bytes(),
                    );
                    body.extend_from_slice(bytes);
                }
            }
        }
        body.extend_from_slice(&0_u16.to_be_bytes());
        message(b'B', &body)
    }

    /// A session as the driver writes it: a TLS probe, a named statement
    /// prepared once and executed twice, a governed transaction with a
    /// savepoint, a ping and a close.
    pub(in crate::postgres_round_trips) fn session() -> Vec<u8> {
        let mut bytes = startup(80_877_103, &[]); // TLS probe
        bytes.extend(startup(
            196_608,
            b"user\0postgres\0application_name\0musteragent-runtime/worker/w-1\0\0",
        ));
        bytes.extend(message(b'p', b"password\0"));
        bytes.extend(parse("sqlx_s_1", "SELECT $1::uuid", &[2950]));
        bytes.extend(message(b'D', b"Ssqlx_s_1\0"));
        bytes.extend(message(b'S', &[]));
        for value in [&[7_u8; 16][..], &[9_u8; 16][..]] {
            bytes.extend(bind("sqlx_s_1", &[Some(value)]));
            bytes.extend(message(b'E', b"\0\0\0\0\0"));
            bytes.extend(message(b'S', &[]));
        }
        bytes.extend(message(
            b'Q',
            b"BEGIN ISOLATION LEVEL READ COMMITTED READ WRITE; SET LOCAL lock_timeout = 5\0",
        ));
        bytes.extend(parse("", "SAVEPOINT musteragent_governed_scope", &[]));
        bytes.extend(bind("", &[]));
        bytes.extend(message(b'E', b"\0\0\0\0\0"));
        bytes.extend(message(b'S', &[]));
        bytes.extend(message(b'Q', b"COMMIT\0"));
        bytes.extend(message(b'S', &[])); // a ping
        bytes.extend(message(b'C', b"Ssqlx_s_1\0"));
        bytes.extend(message(b'S', &[]));
        bytes.extend(message(b'X', &[]));
        bytes
    }

    #[test]
    fn follows_statements_portals_and_attribution_across_any_chunking() {
        for chunk in [1, 2, 3, 5, 7, 11, 4096] {
            let mut seen = Seen {
                keep_values: true,
                ..Seen::default()
            };
            let mut stream = FrontendStream::new();
            for part in session().chunks(chunk) {
                stream.observe(part, &mut seen);
            }
            assert_eq!(
                seen.application.as_deref(),
                Some("musteragent-runtime/worker/w-1"),
                "chunk size {chunk}"
            );
            // Prepare, two executions, BEGIN, savepoint, COMMIT, ping, close.
            assert_eq!((seen.round_trips, seen.liveness), (8, 1), "chunk {chunk}");
            assert_eq!(seen.prepared, 2);
            assert_eq!(
                seen.queries,
                [SqlClass::Begin, SqlClass::TransactionControl]
            );
            assert_eq!(seen.executed.len(), 3);
            assert_eq!(seen.executed[0].0, "SELECT $1::uuid");
            assert_eq!(seen.executed[0].1, [2950]);
            assert_eq!(
                seen.executed[1].2,
                Some(vec![BoundValue {
                    format: 1,
                    bytes: Some(vec![9; 16])
                }])
            );
            assert_eq!(seen.executed[2].0, "SAVEPOINT musteragent_governed_scope");
        }
    }

    #[test]
    fn values_are_kept_only_on_request() {
        let mut seen = Seen::default();
        FrontendStream::new().observe(&session(), &mut seen);
        assert_eq!(seen.executed.len(), 3);
        assert!(seen.executed.iter().all(|(_, _, values)| values.is_none()));
    }

    #[test]
    fn classifies_transaction_control_by_its_first_keyword() {
        for (sql, class) in [
            (
                "BEGIN ISOLATION LEVEL READ COMMITTED; SET LOCAL x = 1",
                SqlClass::Begin,
            ),
            ("  start transaction", SqlClass::Begin),
            ("COMMIT", SqlClass::TransactionControl),
            ("ROLLBACK TO SAVEPOINT a", SqlClass::TransactionControl),
            ("RELEASE SAVEPOINT a", SqlClass::TransactionControl),
            ("-- note\n/* hint */ SELECT 1", SqlClass::Statement),
            ("WITH x AS (SELECT 1) SELECT * FROM x", SqlClass::Statement),
            (
                "SET plan_cache_mode = force_generic_plan",
                SqlClass::Statement,
            ),
        ] {
            assert_eq!(classify(sql), class, "{sql}");
        }
    }
}
