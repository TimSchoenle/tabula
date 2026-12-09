//! Loads the key-encryption key ring from a directory, and reloads it when the files change.
//!
//! The layout is the one a Kubernetes Secret mounted as a volume produces: one file per key,
//! named by its id and holding the key in base64, and a file named [`CURRENT_FILE`] holding the
//! id of the key that wraps new data keys. Kubernetes updates such a mount in place by pointing
//! the `..data` link at a new timestamped directory; [`KeyRingDir`] reads through that link once
//! per load, so one load never mixes files from two versions of the Secret.

use std::fs;
use std::future::Future;
use std::io::{self, Read as _};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError, RwLock};
use std::time::Duration;

use secrecy::{ExposeSecret as _, SecretSlice, SecretString};
use sha2::{Digest as _, Sha256};
use tabula_core::{KeyError, KeyProvider, WrappedKey};

use crate::keys::{AesKeyRing, InvalidKeyRing};
use crate::metrics;

/// Name of the file that holds the current key id. No key can have this id.
pub const CURRENT_FILE: &str = "current";
/// Largest file the loader reads. A base64 AES-256 key is 44 bytes; anything near this is not a
/// key, and reading it whole is not worth the memory.
const MAX_FILE_BYTES: u64 = 4 * 1024;
/// The read buffer: one byte more than [`MAX_FILE_BYTES`], to tell a file at the limit from one
/// over it.
const MAX_FILE_CAPACITY: usize = 4 * 1024 + 1;
/// The link Kubernetes swaps to publish a new version of a mounted Secret or `ConfigMap`.
const KUBERNETES_DATA_LINK: &str = "..data";
/// Longest key id. Key ids are stored next to every wrapped key, so they stay short.
const MAX_ID_LEN: usize = 64;

/// Error returned when the key ring directory cannot be loaded. Quotes paths and key ids, never
/// key material.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum LoadKeyRingError {
    /// A file or the directory could not be read.
    #[error("cannot read {path:?}")]
    Io {
        /// The path that failed.
        path: PathBuf,
        /// The cause.
        #[source]
        source: io::Error,
    },
    /// A file is larger than a key file can be.
    #[error("{0:?} is larger than a key file can be")]
    TooLarge(PathBuf),
    /// A file name is not a key id: at most 64 of ASCII letters, digits, `.`, `_` and `-`.
    #[error("file name {0:?} is not a key id")]
    InvalidId(String),
    /// [`CURRENT_FILE`] does not hold a key id. Its contents are not quoted: they may be a key.
    #[error("the current key file does not hold a key id")]
    InvalidCurrent,
    /// [`CURRENT_FILE`] names no key in the directory, or one whose file is blank.
    #[error("the current key file names no key in the directory")]
    UnknownCurrent,
    /// The keys read do not make a usable ring.
    #[error(transparent)]
    Invalid(#[from] InvalidKeyRing),
}

/// A directory holding a key ring, as a mounted Kubernetes Secret lays it out.
///
/// It holds one file per key, named by its id (at most 64 of ASCII letters, digits, `.`, `_`
/// and `-`) and holding the key in base64, and a file named [`CURRENT_FILE`] holding the id of
/// the key that wraps new data keys.
///
/// Kubernetes updates such a mount by pointing its `..data` link at a new directory; a load reads through that link, so it
/// never mixes files from two versions of the Secret.
#[derive(Clone, Debug)]
pub struct KeyRingDir {
    path: PathBuf,
}

impl KeyRingDir {
    /// Points at `path`. Nothing is read until [`load`](Self::load).
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self { path: path.into() }
    }

    /// The directory this reads.
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Reads the ring. Hidden entries (names starting with `.`) and subdirectories are skipped;
    /// every other file is a key named by its file name.
    ///
    /// # Errors
    /// [`LoadKeyRingError`] when a file cannot be read, a name is not a key id, or the keys read
    /// do not make a usable ring (see [`AesKeyRing::from_base64`]).
    pub fn load(&self) -> Result<AesKeyRing, LoadKeyRingError> {
        self.read()?.ring()
    }

    fn read(&self) -> Result<Snapshot, LoadKeyRingError> {
        let root = self.root()?;
        let entries = fs::read_dir(&root).map_err(|source| io_error(&root, source))?;
        let mut current = None;
        let mut keys = Vec::new();
        for entry in entries {
            let entry = entry.map_err(|source| io_error(&root, source))?;
            let name = entry.file_name();
            let lossy = name.to_string_lossy();
            if lossy.starts_with('.') {
                continue;
            }
            let path = entry.path();
            // Follows links: in a plain directory a key may be a link to a file elsewhere.
            let meta = fs::metadata(&path).map_err(|source| io_error(&path, source))?;
            if !meta.is_file() {
                continue;
            }
            let Some(name) = name.to_str().filter(|name| is_key_id(name)) else {
                return Err(LoadKeyRingError::InvalidId(lossy.into_owned()));
            };
            let contents = read_small(&path)?;
            if name == CURRENT_FILE {
                current = Some(contents);
            } else {
                keys.push((name.to_owned(), contents));
            }
        }
        keys.sort_by(|a, b| a.0.cmp(&b.0));
        Ok(Snapshot { current, keys })
    }

    /// The directory to read: the target of the Kubernetes data link when there is one, so that
    /// a swap during a load cannot mix two versions.
    fn root(&self) -> Result<PathBuf, LoadKeyRingError> {
        let link = self.path.join(KUBERNETES_DATA_LINK);
        match fs::canonicalize(&link) {
            Ok(target) => Ok(target),
            Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(self.path.clone()),
            Err(source) => Err(io_error(&link, source)),
        }
    }
}

fn io_error(path: &Path, source: io::Error) -> LoadKeyRingError {
    LoadKeyRingError::Io {
        path: path.to_owned(),
        source,
    }
}

fn is_key_id(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= MAX_ID_LEN
        && name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
}

fn read_small(path: &Path) -> Result<SecretString, LoadKeyRingError> {
    let file = fs::File::open(path).map_err(|source| io_error(path, source))?;
    // Sized up front so the buffer never reallocates and leaves a copy of a key behind.
    let mut contents = String::with_capacity(MAX_FILE_CAPACITY);
    let read = file.take(MAX_FILE_BYTES + 1).read_to_string(&mut contents);
    let contents = SecretString::from(contents);
    read.map_err(|source| io_error(path, source))?;
    if contents.expose_secret().len() as u64 > MAX_FILE_BYTES {
        return Err(LoadKeyRingError::TooLarge(path.to_owned()));
    }
    Ok(contents)
}

/// What one load read, before it is turned into ciphers.
struct Snapshot {
    /// The contents of [`CURRENT_FILE`]. Held as a secret: a key pasted there by mistake must
    /// not outlive the load in memory or reach an error.
    current: Option<SecretString>,
    /// Sorted by id, so equal directories hash equal.
    keys: Vec<(String, SecretString)>,
}

impl Snapshot {
    fn ring(&self) -> Result<AesKeyRing, LoadKeyRingError> {
        let current = self
            .current
            .as_ref()
            .map_or("", |current| current.expose_secret().trim());
        if current.is_empty() {
            return Err(InvalidKeyRing::NoCurrentId.into());
        }
        // Checked here rather than left to `AesKeyRing`, whose error quotes the id: what is in
        // `current` is only known to be an id once it names one of the keys.
        if !is_key_id(current) {
            return Err(LoadKeyRingError::InvalidCurrent);
        }
        let named = self
            .keys
            .iter()
            .any(|(id, key)| id == current && !key.expose_secret().trim().is_empty());
        if !named {
            return Err(LoadKeyRingError::UnknownCurrent);
        }
        Ok(AesKeyRing::from_base64(
            current,
            self.keys.iter().map(|(id, key)| (id.as_str(), key)),
        )?)
    }

    /// A digest of everything read, to tell a changed directory from an unchanged one without
    /// keeping the keys themselves around.
    fn fingerprint(&self) -> [u8; 32] {
        let mut hash = Sha256::new();
        let mut field = |bytes: &[u8]| {
            hash.update((bytes.len() as u64).to_be_bytes());
            hash.update(bytes);
        };
        field(
            self.current
                .as_ref()
                .map_or("", |c| c.expose_secret().trim())
                .as_bytes(),
        );
        for (id, key) in &self.keys {
            field(id.as_bytes());
            field(key.expose_secret().trim().as_bytes());
        }
        hash.finalize().into()
    }
}

/// What a [`ReloadingKeyRing::reload`] found.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Reload {
    /// The files are as they were at the last successful load.
    Unchanged,
    /// The files changed and the new ring is in use.
    Changed,
}

/// A [`KeyProvider`] over a [`KeyRingDir`] that picks up changes to the files.
///
/// ```no_run
/// use std::sync::Arc;
/// use std::time::Duration;
/// use tabula_archive::{KeyRingDir, ReloadingKeyRing};
///
/// # async fn run(shutdown: tokio::sync::oneshot::Receiver<()>) -> Result<(), Box<dyn std::error::Error>> {
/// let keys = Arc::new(ReloadingKeyRing::open(KeyRingDir::new("/etc/tabula/keys"))?);
/// tokio::spawn(Arc::clone(&keys).watch(Duration::from_secs(30), async {
///     let _ = shutdown.await;
/// }));
/// // Hand `keys` to the worker (`Worker::with_part_keys`) and to `assemble`.
/// # Ok(())
/// # }
/// ```
///
/// A reload that fails keeps the ring in use, so a half-written or invalid update never takes
/// the keys away. Wrapping always uses the current key of the last good load; unwrapping tries
/// every key of it.
///
/// # Rotating a key
/// Every process that unwraps must hold a key before any process wraps with it. Add the new key
/// first, wait until every process has reloaded (the kubelet's sync period plus the watch
/// interval), and only then point [`CURRENT_FILE`] at it. Remove an old key only once nothing it
/// wrapped is still stored: data keys it wrapped no longer open.
pub struct ReloadingKeyRing {
    dir: KeyRingDir,
    ring: RwLock<Arc<AesKeyRing>>,
    /// Fingerprint of the files behind `ring`. Also serialises reloads.
    loaded: Mutex<[u8; 32]>,
}

impl ReloadingKeyRing {
    /// Loads the ring from `dir`.
    ///
    /// # Errors
    /// [`LoadKeyRingError`] when the first load fails: a process must not start without keys.
    pub fn open(dir: KeyRingDir) -> Result<Self, LoadKeyRingError> {
        let snapshot = dir.read()?;
        let ring = snapshot.ring()?;
        Ok(Self {
            dir,
            ring: RwLock::new(Arc::new(ring)),
            loaded: Mutex::new(snapshot.fingerprint()),
        })
    }

    /// Reads the directory again and swaps in the new ring when the files changed.
    ///
    /// Blocks on file reads; from async code, call it on a blocking thread or use
    /// [`watch`](Self::watch).
    ///
    /// # Errors
    /// [`LoadKeyRingError`] when the files cannot be read or do not make a usable ring. The ring
    /// in use stays as it was.
    pub fn reload(&self) -> Result<Reload, LoadKeyRingError> {
        let mut loaded = self.loaded.lock().unwrap_or_else(PoisonError::into_inner);
        let snapshot = self.dir.read()?;
        let fingerprint = snapshot.fingerprint();
        if fingerprint == *loaded {
            return Ok(Reload::Unchanged);
        }
        let ring = Arc::new(snapshot.ring()?);
        *self.ring.write().unwrap_or_else(PoisonError::into_inner) = ring;
        *loaded = fingerprint;
        Ok(Reload::Changed)
    }

    /// Calls [`reload`](Self::reload) every `every` until `shutdown` completes. Logs each change
    /// and each failure, and counts both in [`metrics::KEY_RING_RELOADS`].
    ///
    /// # Panics
    /// If `every` is zero, as [`tokio::time::interval`] does.
    pub async fn watch(self: Arc<Self>, every: Duration, shutdown: impl Future<Output = ()>) {
        let mut ticks = tokio::time::interval(every);
        ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        // The first tick is immediate, and `open` has just loaded.
        ticks.tick().await;
        tokio::pin!(shutdown);
        loop {
            tokio::select! {
                () = &mut shutdown => return,
                _ = ticks.tick() => {}
            }
            let ring = Arc::clone(&self);
            let outcome = tokio::task::spawn_blocking(move || ring.reload()).await;
            self.record(outcome);
        }
    }

    fn record(&self, outcome: Result<Result<Reload, LoadKeyRingError>, tokio::task::JoinError>) {
        let path = self.dir.path();
        match outcome {
            Ok(Ok(Reload::Unchanged)) => {}
            Ok(Ok(Reload::Changed)) => {
                crate::metrics::counter!(metrics::KEY_RING_RELOADS, "outcome" => "changed")
                    .increment(1);
                tracing::info!(path = ?path, ring = ?self.current(), "key ring reloaded");
            }
            Ok(Err(err)) => {
                crate::metrics::counter!(metrics::KEY_RING_RELOADS, "outcome" => "failed")
                    .increment(1);
                tracing::warn!(path = ?path, error = %err, "key ring reload failed; keeping the previous ring");
            }
            Err(err) => {
                crate::metrics::counter!(metrics::KEY_RING_RELOADS, "outcome" => "failed")
                    .increment(1);
                tracing::warn!(path = ?path, error = %err, "key ring reload did not finish; keeping the previous ring");
            }
        }
    }

    /// The ring in use.
    fn current(&self) -> Arc<AesKeyRing> {
        Arc::clone(&self.ring.read().unwrap_or_else(PoisonError::into_inner))
    }
}

impl std::fmt::Debug for ReloadingKeyRing {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReloadingKeyRing")
            .field("dir", &self.dir.path)
            .field("ring", &self.current())
            .finish_non_exhaustive()
    }
}

impl KeyProvider for ReloadingKeyRing {
    fn wrap(&self, data_key: &SecretSlice<u8>, context: &[u8]) -> Result<WrappedKey, KeyError> {
        self.current().wrap(data_key, context)
    }

    fn unwrap(&self, wrapped: &WrappedKey, context: &[u8]) -> Result<SecretSlice<u8>, KeyError> {
        self.current().unwrap(wrapped, context)
    }
}

#[cfg(test)]
mod tests {
    use base64::Engine as _;

    use super::*;
    use crate::keys::generate_data_key;

    fn key(seed: u8) -> String {
        let bytes: Vec<u8> = (0..32u8).map(|i| seed.wrapping_mul(31) ^ i).collect();
        base64::engine::general_purpose::STANDARD.encode(bytes)
    }

    fn write(dir: &Path, name: &str, contents: &str) {
        fs::write(dir.join(name), contents).expect("write");
    }

    /// A plain directory holding keys `a` (current) and `b`.
    fn plain() -> tempdir::Dir {
        let dir = tempdir::Dir::new();
        write(dir.path(), "a", &format!("{}\n", key(1)));
        write(dir.path(), "b", &key(2));
        write(dir.path(), CURRENT_FILE, "a\n");
        dir
    }

    #[test]
    fn a_directory_loads_as_a_ring() {
        let dir = plain();
        let ring = KeyRingDir::new(dir.path()).load().expect("load");
        let wrapped = ring.wrap(&generate_data_key(), b"ctx").expect("wrap");
        assert_eq!(wrapped.key_id, "a");
    }

    #[test]
    fn hidden_entries_and_subdirectories_are_skipped() {
        let dir = plain();
        write(dir.path(), ".hidden", "not a key");
        fs::create_dir(dir.path().join("nested")).expect("mkdir");
        KeyRingDir::new(dir.path()).load().expect("load");
    }

    #[test]
    fn a_file_name_that_is_not_a_key_id_is_refused() {
        let dir = plain();
        write(dir.path(), "a key", &key(3));
        assert!(matches!(
            KeyRingDir::new(dir.path()).load(),
            Err(LoadKeyRingError::InvalidId(name)) if name == "a key"
        ));
    }

    #[test]
    fn an_oversized_file_is_refused() {
        let dir = plain();
        write(dir.path(), "c", &"A".repeat(5000));
        assert!(matches!(
            KeyRingDir::new(dir.path()).load(),
            Err(LoadKeyRingError::TooLarge(_))
        ));
    }

    #[test]
    fn a_missing_current_file_is_refused() {
        let dir = plain();
        fs::remove_file(dir.path().join(CURRENT_FILE)).expect("rm");
        assert!(matches!(
            KeyRingDir::new(dir.path()).load(),
            Err(LoadKeyRingError::Invalid(InvalidKeyRing::NoCurrentId))
        ));
    }

    /// Pins a key pasted into `current` by mistake reaching a log through the reload warning:
    /// whether or not it is shaped like an id, the error must not quote it.
    #[test]
    fn a_key_in_the_current_file_is_never_quoted() {
        let dir = plain();
        for pasted in [
            format!("{}\n", key(9)),
            "QUJDREVGR0hJSktMTU5PUFFSU1RVVldYWVo".to_owned(),
        ] {
            write(dir.path(), CURRENT_FILE, &pasted);
            let err = KeyRingDir::new(dir.path()).load().expect_err("refused");
            assert!(matches!(
                err,
                LoadKeyRingError::InvalidCurrent | LoadKeyRingError::UnknownCurrent
            ));
            let shown = format!("{err} {err:?}");
            assert!(!shown.contains(pasted.trim()), "{shown}");
        }
    }

    #[test]
    fn a_current_file_naming_a_blank_key_is_refused() {
        let dir = plain();
        write(dir.path(), "next", "\n");
        write(dir.path(), CURRENT_FILE, "next");
        assert!(matches!(
            KeyRingDir::new(dir.path()).load(),
            Err(LoadKeyRingError::UnknownCurrent)
        ));
    }

    #[test]
    fn a_missing_directory_is_an_io_error() {
        let dir = tempdir::Dir::new();
        let missing = dir.path().join("missing");
        assert!(matches!(
            KeyRingDir::new(&missing).load(),
            Err(LoadKeyRingError::Io { path, .. }) if path == missing
        ));
    }

    /// Pins the rotation the docs describe: add a key, switch to it, and data keys wrapped
    /// before the switch still open.
    #[test]
    fn a_reload_picks_up_a_rotation() {
        let dir = plain();
        let ring = ReloadingKeyRing::open(KeyRingDir::new(dir.path())).expect("open");
        let data_key = generate_data_key();
        let before = ring.wrap(&data_key, b"ctx").expect("wrap");
        assert_eq!(ring.reload().expect("reload"), Reload::Unchanged);

        write(dir.path(), "c", &key(3));
        write(dir.path(), CURRENT_FILE, "c");
        assert_eq!(ring.reload().expect("reload"), Reload::Changed);
        assert_eq!(ring.wrap(&data_key, b"ctx").expect("wrap").key_id, "c");
        let opened = ring.unwrap(&before, b"ctx").expect("unwrap");
        assert_eq!(opened.expose_secret(), data_key.expose_secret());
        assert_eq!(ring.reload().expect("reload"), Reload::Unchanged);
    }

    /// Pins a broken update taking the keys away: the ring in use survives a failed reload, and
    /// the next good one is still picked up.
    #[test]
    fn a_failed_reload_keeps_the_ring_in_use() {
        let dir = plain();
        let ring = ReloadingKeyRing::open(KeyRingDir::new(dir.path())).expect("open");
        write(dir.path(), CURRENT_FILE, "missing");
        assert!(matches!(
            ring.reload(),
            Err(LoadKeyRingError::UnknownCurrent)
        ));
        assert_eq!(
            ring.wrap(&generate_data_key(), b"ctx")
                .expect("wrap")
                .key_id,
            "a"
        );
        write(dir.path(), CURRENT_FILE, "b");
        assert_eq!(ring.reload().expect("reload"), Reload::Changed);
        assert_eq!(
            ring.wrap(&generate_data_key(), b"ctx")
                .expect("wrap")
                .key_id,
            "b"
        );
    }

    /// Pins reading a Kubernetes Secret mount through its data link, and following a swap of
    /// that link to a new version.
    #[cfg(unix)]
    #[test]
    fn a_kubernetes_mount_is_read_through_its_data_link() {
        use std::os::unix::fs::symlink;

        let dir = tempdir::Dir::new();
        let root = dir.path();
        let first = root.join("..2026_12_06_01");
        fs::create_dir(&first).expect("mkdir");
        write(&first, "a", &key(1));
        write(&first, CURRENT_FILE, "a");
        symlink("..2026_12_06_01", root.join("..data")).expect("link");
        for name in ["a", CURRENT_FILE] {
            symlink(format!("..data/{name}"), root.join(name)).expect("link");
        }
        let ring = ReloadingKeyRing::open(KeyRingDir::new(root)).expect("open");

        let second = root.join("..2026_12_06_02");
        fs::create_dir(&second).expect("mkdir");
        write(&second, "a", &key(1));
        write(&second, "b", &key(2));
        write(&second, CURRENT_FILE, "b");
        // As the kubelet does: a new link renamed over the old one, then links for new keys.
        symlink("..2026_12_06_02", root.join("..data_tmp")).expect("link");
        fs::rename(root.join("..data_tmp"), root.join("..data")).expect("swap");
        symlink("..data/b", root.join("b")).expect("link");

        assert_eq!(ring.reload().expect("reload"), Reload::Changed);
        assert_eq!(
            ring.wrap(&generate_data_key(), b"ctx")
                .expect("wrap")
                .key_id,
            "b"
        );
    }

    #[tokio::test]
    async fn the_watch_reloads_until_shut_down() {
        let dir = plain();
        let ring = Arc::new(ReloadingKeyRing::open(KeyRingDir::new(dir.path())).expect("open"));
        let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
        let watch = tokio::spawn(Arc::clone(&ring).watch(Duration::from_millis(10), async {
            let _ = stopped.await;
        }));
        write(dir.path(), CURRENT_FILE, "b");
        let current = || {
            ring.wrap(&generate_data_key(), b"ctx")
                .expect("wrap")
                .key_id
        };
        for _ in 0..500 {
            if current() == "b" {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(current(), "b");
        stop.send(()).expect("send");
        watch.await.expect("watch");
    }

    /// A temporary directory removed on drop, without a dev-dependency for it.
    mod tempdir {
        use std::path::{Path, PathBuf};
        use std::sync::atomic::{AtomicU32, Ordering};

        pub(super) struct Dir(PathBuf);

        impl Dir {
            pub(super) fn new() -> Self {
                static NEXT: AtomicU32 = AtomicU32::new(0);
                let path = std::env::temp_dir().join(format!(
                    "tabula-keys-{}-{}",
                    std::process::id(),
                    NEXT.fetch_add(1, Ordering::Relaxed)
                ));
                std::fs::create_dir_all(&path).expect("mkdir");
                Self(path)
            }

            pub(super) fn path(&self) -> &Path {
                &self.0
            }
        }

        impl Drop for Dir {
            fn drop(&mut self) {
                let _ = std::fs::remove_dir_all(&self.0);
            }
        }
    }
}
