//! LISTEN sessions are process-lifetime subscribers, not units of work.
//!
//! `PgListener::connect_with(&pool)` borrows one connection from `pool` and
//! never returns it while the listener lives (reconnects borrow again). On a
//! request pool that silently converts request capacity into permanent
//! subscribers, turning bursts into `PoolTimedOut`. Every Runtime listener is
//! therefore opened here, on its own single-connection pool derived from the
//! request pool's connect identity (URL, credentials, TLS, `application_name`).
//! The request pool's `max_connections` is then exactly the request capacity.
//!
//! `listener_sessions_never_borrow_request_capacity` rejects any other
//! production call of `PgListener::connect_with` / `PgListener::connect`.
use sqlx::PgPool;
use sqlx::postgres::{PgListener, PgPoolOptions};

/// Opens a LISTEN session that never occupies a connection of `requests`.
///
/// The dedicated pool lives exactly as long as the returned listener. Its one
/// connection is borrowed for the listener's lifetime and borrowed again on
/// reconnect, so lifetime/idle reaping (inherited from `requests`) only closes
/// the connection after the listener is dropped.
pub async fn connect_listener(requests: &PgPool) -> Result<PgListener, sqlx::Error> {
    let options = requests.options();
    let dedicated = PgPoolOptions::new()
        .min_connections(0)
        .max_connections(1)
        .acquire_timeout(options.get_acquire_timeout())
        .idle_timeout(options.get_idle_timeout())
        .max_lifetime(options.get_max_lifetime())
        .connect_lazy_with((*requests.connect_options()).clone());
    // The one permitted construction site; see the module documentation.
    PgListener::connect_with(&dedicated).await
}

#[cfg(test)]
mod tests {
    use std::path::{Path, PathBuf};

    /// Fails with the exact fix: route the call through `connect_listener`.
    #[test]
    fn listener_sessions_never_borrow_request_capacity() {
        let runtime = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../..");
        let this = Path::new(env!("CARGO_MANIFEST_DIR")).join("src/listener.rs");
        let mut violations = Vec::new();
        for root in ["crates", "applications"] {
            for file in rust_sources(&runtime.join(root)) {
                if is_test_source(&file) || same_file(&file, &this) {
                    continue;
                }
                let source = std::fs::read_to_string(&file).expect("read Runtime source");
                let production = source.split("#[cfg(test)]").next().unwrap_or_default();
                if production.contains("PgListener::connect") {
                    violations.push(file.display().to_string());
                }
            }
        }
        assert!(
            violations.is_empty(),
            "PgListener::connect*/connect_with borrows a request-pool connection for the \
             listener's whole life. Use musteragent_postgres::connect_listener(&pool) \
             instead in: {violations:#?}"
        );
    }

    fn rust_sources(root: &Path) -> Vec<PathBuf> {
        let mut found = Vec::new();
        let Ok(entries) = std::fs::read_dir(root) else {
            return found;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                if path.file_name().is_some_and(|name| name == "target") {
                    continue;
                }
                found.extend(rust_sources(&path));
            } else if path.extension().is_some_and(|ext| ext == "rs") {
                found.push(path);
            }
        }
        found
    }

    fn is_test_source(path: &Path) -> bool {
        let text = path.to_string_lossy();
        text.contains("/tests/")
            || text.contains("/benches/")
            || text.contains("/examples/")
            || path
                .file_name()
                .and_then(|name| name.to_str())
                .is_some_and(|name| name == "tests.rs" || name.ends_with("_tests.rs"))
    }

    fn same_file(left: &Path, right: &Path) -> bool {
        matches!(
            (left.canonicalize(), right.canonicalize()),
            (Ok(left), Ok(right)) if left == right
        )
    }
}
