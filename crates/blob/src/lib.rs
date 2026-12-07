//! Blob stores for the engine: the filesystem store here, and with the `object` feature
//! `ObjectBlobStore` over any `object_store` client (presigning URLs with `signer`): S3-compatible buckets with `s3`, Google
//! Cloud Storage with `gcs`, Azure Blob Storage with `azure`.
//! See `README.md` for how a host integrates the engine.
//!
//! The filesystem store writes atomically and never reaches through a symlink or outside its root.
//! The root must be owned by the engine alone. Paths are checked for symlinks before each
//! operation, so a process that can write under the root could swap a directory for a link
//! between the check and the open.

use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

use async_trait::async_trait;
use bytes::Bytes;
use futures::{StreamExt, stream};
use tabula_core::{BlobError, BlobKey, BlobMeta, BlobStore, ByteStream, KeyStream};
use time::OffsetDateTime;
use tokio::io::{AsyncReadExt, AsyncSeekExt as _, AsyncWriteExt};
use uuid::Uuid;

#[cfg(feature = "azure")]
mod azure;
#[cfg(feature = "gcs")]
mod gcs;
#[cfg(feature = "object")]
mod object;
#[cfg(feature = "s3")]
mod s3;
#[cfg(feature = "serde")]
mod settings;

#[cfg(feature = "azure")]
pub use azure::AzureSettings;
#[cfg(feature = "gcs")]
pub use gcs::GcsSettings;
#[cfg(feature = "object")]
pub use object::ObjectBlobStore;
/// The `object_store` crate this store is built on, so a host can construct its own client for
/// [`ObjectBlobStore::new`] without matching versions by hand.
#[cfg(feature = "object")]
pub use object_store;
#[cfg(feature = "s3")]
pub use s3::S3Settings;
#[cfg(feature = "serde")]
pub use settings::{Access, Backend, BlobStoreSettings, OpenBlobStoreError};

const READ_CHUNK: usize = 64 * 1024;
/// Holds in-flight writes. Keys cannot start with `.`, so no key can name it, and
/// `delete_prefix` never has to tell a temporary file from a blob.
const TEMP_DIR: &str = ".tmp";
/// Temporary files older than this are left by a crash and swept when a store opens; the
/// sweeper sweeps them on every pass with its own threshold.
const STALE_TEMP: Duration = Duration::from_secs(3600);

/// Keys buffered between the directory walk and the reader of a listing.
const LIST_DEPTH: usize = 64;

/// Blob store that keeps each key as a file under a fixed root directory.
#[derive(Clone, Debug)]
pub struct FsBlobStore {
    root: PathBuf,
}

impl FsBlobStore {
    /// Opens a store rooted at `root`, creating the directory if it is missing, and deletes
    /// temporary files a crash left behind more than an hour ago.
    ///
    /// # Errors
    /// Returns the I/O error when the directory cannot be created or resolved.
    pub fn new(root: impl AsRef<Path>) -> io::Result<Self> {
        private_dirs(root.as_ref())?;
        let store = Self {
            root: fs::canonicalize(root)?,
        };
        // Checked before anything is created there, so a planted link is never written through.
        store.temp_dir_present()?;
        private_dirs(&store.temp_dir())?;
        store.sweep_temp(STALE_TEMP)?;
        Ok(store)
    }

    /// Opens the store under an existing `root` without writing to it, for a read-only mount.
    ///
    /// # Errors
    /// Returns the I/O error when the directory does not exist or cannot be resolved.
    pub fn open_read_only(root: impl AsRef<Path>) -> io::Result<Self> {
        Ok(Self {
            root: fs::canonicalize(root)?,
        })
    }

    /// Deletes temporary files older than `max_age` and returns how many were removed. They hold
    /// subject data from writes that never finished, so erasure depends on this running. Age is
    /// the last write, so a live writer stays fresh while it streams; a writer stalled for longer
    /// than `max_age` loses its file and fails at the rename. A zero `max_age` removes every
    /// write in flight, so pass it only when none can be running.
    ///
    /// # Errors
    /// Returns the first I/O error when the temporary directory cannot be read or a stale file
    /// cannot be removed; the rest are still swept.
    pub fn sweep_temp(&self, max_age: Duration) -> io::Result<u64> {
        // The directory itself is checked too: `read_dir` would follow a planted link out of
        // the root, whichever constructor opened the store.
        if !self.temp_dir_present()? {
            return Ok(0);
        }
        let now = SystemTime::now();
        let mut removed = 0;
        let mut first_error = None;
        for entry in fs::read_dir(self.temp_dir())? {
            let entry = match entry {
                Ok(entry) => entry,
                Err(err) => {
                    first_error.get_or_insert(err);
                    continue;
                }
            };
            let stale = entry
                .metadata()
                .and_then(|m| m.modified())
                .map_or(true, |at| {
                    now.duration_since(at).unwrap_or_default() >= max_age
                });
            // Symlinks stay excluded: `DirEntry::file_type` does not follow them.
            let is_file = match entry.file_type() {
                Ok(kind) => kind.is_file(),
                Err(err) => {
                    first_error.get_or_insert(err);
                    continue;
                }
            };
            if stale && is_file {
                match fs::remove_file(entry.path()) {
                    Ok(()) => removed += 1,
                    Err(err) if err.kind() == io::ErrorKind::NotFound => {}
                    Err(err) => {
                        first_error.get_or_insert(err);
                    }
                }
            }
        }
        match first_error {
            Some(err) => Err(err),
            None => Ok(removed),
        }
    }

    fn temp_dir(&self) -> PathBuf {
        self.root.join(TEMP_DIR)
    }

    /// Whether the temporary directory exists, refusing one that is a symlink.
    fn temp_dir_present(&self) -> io::Result<bool> {
        match fs::symlink_metadata(self.temp_dir()) {
            Ok(meta) if meta.file_type().is_symlink() => Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "temporary directory is a symlink",
            )),
            Ok(_) => Ok(true),
            Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(false),
            Err(err) => Err(err),
        }
    }

    async fn path_for(&self, key: &BlobKey) -> Result<PathBuf, BlobError> {
        let mut path = self.root.clone();
        for segment in key.as_str().split('/') {
            path.push(segment);
        }
        let root = self.root.clone();
        let checked = path.clone();
        tokio::task::spawn_blocking(move || confine(&root, &checked))
            .await
            .map_err(io::Error::other)??;
        Ok(path)
    }
}

fn escape() -> BlobError {
    BlobError::Io(io::Error::new(
        io::ErrorKind::PermissionDenied,
        "blob path leaves the store root or crosses a symlink",
    ))
}

/// Rejects a path that crosses a symlink below `root`, or that resolves outside `root`.
///
/// Only the part that exists is checked; a missing component cannot be a link.
fn confine(root: &Path, path: &Path) -> Result<(), BlobError> {
    let relative = path.strip_prefix(root).map_err(|_| escape())?;
    let mut current = root.to_path_buf();
    for component in relative.components() {
        current.push(component);
        match fs::symlink_metadata(&current) {
            Ok(meta) if meta.file_type().is_symlink() => return Err(escape()),
            Ok(_) => {}
            Err(err)
                if matches!(
                    err.kind(),
                    io::ErrorKind::NotFound | io::ErrorKind::NotADirectory
                ) =>
            {
                return Ok(());
            }
            Err(err) => return Err(err.into()),
        }
    }
    if let Ok(real) = fs::canonicalize(path)
        && !real.starts_with(root)
    {
        return Err(escape());
    }
    Ok(())
}

fn not_found(key: &BlobKey, err: io::Error) -> BlobError {
    if matches!(
        err.kind(),
        io::ErrorKind::NotFound | io::ErrorKind::NotADirectory
    ) {
        BlobError::NotFound(key.as_str().to_owned())
    } else {
        err.into()
    }
}

#[async_trait]
impl BlobStore for FsBlobStore {
    async fn sweep_temporaries(&self, max_age: Duration) -> Result<u64, BlobError> {
        let store = self.clone();
        let removed = tokio::task::spawn_blocking(move || store.sweep_temp(max_age))
            .await
            .map_err(io::Error::other)??;
        Ok(removed)
    }

    async fn put_stream(&self, key: &BlobKey, body: ByteStream) -> Result<BlobMeta, BlobError> {
        let target = self.path_for(key).await?;
        let parent = target.parent().ok_or_else(escape)?;
        let dirs = parent.to_path_buf();
        tokio::task::spawn_blocking(move || private_dirs(&dirs))
            .await
            .map_err(io::Error::other)??;
        let temp = self.temp_dir().join(format!("{}.tmp", Uuid::new_v4()));
        // Removes the temporary file on every exit but success, including the future being
        // dropped mid-write when the runtime aborts a task whose lease was lost.
        let mut guard = TempGuard(Some(temp.clone()));
        let bytes = match write_then_rename(&temp, &target, body).await {
            Ok(bytes) => bytes,
            Err(err) => {
                // The file handle is closed by now, so the removal can finish before returning.
                // Any other failure leaves the guard armed to retry, and the write error wins.
                match tokio::fs::remove_file(&temp).await {
                    Ok(()) => guard.0 = None,
                    Err(rm) if rm.kind() == io::ErrorKind::NotFound => guard.0 = None,
                    Err(_) => {}
                }
                return Err(err);
            }
        };
        guard.0 = None;
        sync_dirs(&self.root, parent).await;
        Ok(BlobMeta::new(bytes))
    }

    async fn get_stream(&self, key: &BlobKey) -> Result<ByteStream, BlobError> {
        self.get_range(key, 0, u64::MAX).await
    }

    async fn get_range(
        &self,
        key: &BlobKey,
        start: u64,
        end: u64,
    ) -> Result<ByteStream, BlobError> {
        let path = self.path_for(key).await?;
        // Checked before opening: Windows refuses to open a directory with `PermissionDenied`.
        if tokio::fs::metadata(&path)
            .await
            .is_ok_and(|meta| meta.is_dir())
        {
            return Err(BlobError::NotFound(key.as_str().to_owned()));
        }
        let file = tokio::fs::File::open(&path)
            .await
            .map_err(|e| not_found(key, e))?;
        let mut file = file;
        let meta = file.metadata().await?;
        if !meta.is_file() {
            return Err(BlobError::NotFound(key.as_str().to_owned()));
        }
        // Before seeking: an offset past `i64::MAX` is an error to `lseek`, and the contract for
        // an empty or out-of-range span is an empty stream.
        if end <= start || start >= meta.len() {
            let empty: ByteStream = Box::pin(stream::empty());
            return Ok(empty);
        }
        if start > 0 {
            file.seek(io::SeekFrom::Start(start)).await?;
        }
        let remaining = end.saturating_sub(start);
        let chunks = stream::unfold((file, remaining), |(mut file, remaining)| async move {
            if remaining == 0 {
                return None;
            }
            let want = usize::try_from(remaining).map_or(READ_CHUNK, |r| r.min(READ_CHUNK));
            let mut buf = vec![0u8; want];
            match file.read(&mut buf).await {
                Ok(0) => None,
                Ok(read) => {
                    buf.truncate(read);
                    let left = remaining - u64::try_from(read).unwrap_or(remaining);
                    Some((Ok(Bytes::from(buf)), (file, left)))
                }
                Err(err) => Some((Err(err), (file, 0))),
            }
        });
        let boxed: ByteStream = Box::pin(chunks);
        Ok(boxed)
    }

    async fn head(&self, key: &BlobKey) -> Result<Option<BlobMeta>, BlobError> {
        let path = self.path_for(key).await?;
        match tokio::fs::metadata(&path).await {
            Ok(meta) if meta.is_file() => Ok(Some(BlobMeta::new(meta.len()))),
            Ok(_) => Ok(None),
            Err(err)
                if matches!(
                    err.kind(),
                    io::ErrorKind::NotFound | io::ErrorKind::NotADirectory
                ) =>
            {
                Ok(None)
            }
            Err(err) => Err(err.into()),
        }
    }

    async fn delete(&self, key: &BlobKey) -> Result<(), BlobError> {
        let path = self.path_for(key).await?;
        // A key that names a directory holds no blob, so there is nothing to delete.
        if tokio::fs::metadata(&path)
            .await
            .is_ok_and(|meta| meta.is_dir())
        {
            return Ok(());
        }
        match tokio::fs::remove_file(&path).await {
            Ok(()) => Ok(()),
            Err(err)
                if matches!(
                    err.kind(),
                    io::ErrorKind::NotFound | io::ErrorKind::NotADirectory
                ) =>
            {
                Ok(())
            }
            Err(err) => Err(err.into()),
        }
    }

    async fn list_before(
        &self,
        prefix: &BlobKey,
        cutoff: OffsetDateTime,
    ) -> Result<KeyStream, BlobError> {
        let base = self.path_for(prefix).await?;
        let root = self.root.clone();
        let cutoff = SystemTime::from(cutoff);
        let (tx, rx) = tokio::sync::mpsc::channel(LIST_DEPTH);
        // A thread of its own, not one from Tokio's blocking pool: the walk waits whenever its
        // reader pauses, and a reader that pauses to delete what it was given needs that pool
        // for the delete, which a small pool would leave it without.
        std::thread::Builder::new()
            .name("tabula-blob-list".to_owned())
            .spawn(move || {
                let mut emit = |item| tx.blocking_send(item).is_ok();
                list_tree(&root, &base, cutoff, &mut emit);
            })?;
        let keys: KeyStream = Box::pin(stream::unfold(rx, |mut rx| async move {
            rx.recv().await.map(|item| (item, rx))
        }));
        Ok(keys)
    }

    async fn delete_prefix(&self, prefix: &BlobKey) -> Result<u64, BlobError> {
        // A key prefix is a whole path, so its blobs are the file at that path or everything in
        // the directory there; nothing outside that subtree is visited.
        let base = self.path_for(prefix).await?;
        let removed = tokio::task::spawn_blocking(move || remove_tree(&base))
            .await
            .map_err(io::Error::other)??;
        Ok(removed)
    }
}

/// Emits the key of every file below `path` last written before `cutoff`, without following
/// symlinks. Returns `false` once the receiver has gone.
fn list_tree(
    root: &Path,
    path: &Path,
    cutoff: SystemTime,
    emit: &mut dyn FnMut(io::Result<BlobKey>) -> bool,
) -> bool {
    let entries = match fs::read_dir(path) {
        Ok(entries) => entries,
        Err(err)
            if matches!(
                err.kind(),
                io::ErrorKind::NotFound | io::ErrorKind::NotADirectory
            ) =>
        {
            return true;
        }
        Err(err) => return emit(Err(err)),
    };
    for entry in entries {
        let seen = entry.and_then(|entry| Ok((entry.path(), entry.metadata()?)));
        let (path, meta) = match seen {
            Ok(seen) => seen,
            // Deleted while the directory was being read.
            Err(err) if err.kind() == io::ErrorKind::NotFound => continue,
            Err(err) => {
                if emit(Err(err)) {
                    continue;
                }
                return false;
            }
        };
        // `DirEntry::metadata` does not follow links, so a link is neither a directory nor a file.
        let more = if meta.is_dir() {
            list_tree(root, &path, cutoff, emit)
        } else if meta.is_file() && meta.modified().is_ok_and(|at| at < cutoff) {
            // A file whose name is not a key was not written by this store.
            key_of(root, &path).is_none_or(|key| emit(Ok(key)))
        } else {
            true
        };
        if !more {
            return false;
        }
    }
    true
}

/// The key `path` is stored under.
fn key_of(root: &Path, path: &Path) -> Option<BlobKey> {
    let segments: Option<Vec<&str>> = path
        .strip_prefix(root)
        .ok()?
        .components()
        .map(|c| c.as_os_str().to_str())
        .collect();
    BlobKey::new(segments?.join("/")).ok()
}

/// Creates `dir` and any missing parents, readable by the owner only where the platform allows.
fn private_dirs(dir: &Path) -> io::Result<()> {
    let mut builder = fs::DirBuilder::new();
    builder.recursive(true);
    #[cfg(unix)]
    std::os::unix::fs::DirBuilderExt::mode(&mut builder, 0o700);
    builder.create(dir)
}

/// Deletes `path` and everything below it without following symlinks, and returns how many
/// files were removed. Keeps going past a failure, then reports the first one.
fn remove_tree(path: &Path) -> io::Result<u64> {
    let meta = match fs::symlink_metadata(path) {
        Ok(meta) => meta,
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(0),
        Err(err) => return Err(err),
    };
    if meta.file_type().is_symlink() {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "blob prefix is a symlink",
        ));
    }
    if meta.is_file() {
        fs::remove_file(path)?;
        return Ok(1);
    }
    let mut removed = 0;
    let mut first_error = None;
    for entry in fs::read_dir(path)? {
        let result = entry.and_then(|entry| {
            let file_type = entry.file_type()?;
            if file_type.is_symlink() {
                // Never followed; the link itself is not a blob, but it must not survive erasure.
                fs::remove_file(entry.path()).map(|()| 0)
            } else if file_type.is_dir() {
                remove_tree(&entry.path())
            } else {
                fs::remove_file(entry.path()).map(|()| 1)
            }
        });
        match result {
            Ok(n) => removed += n,
            Err(err) => {
                first_error.get_or_insert(err);
            }
        }
    }
    if let Some(err) = first_error {
        return Err(err);
    }
    fs::remove_dir(path)?;
    Ok(removed)
}

/// Deletes the held path on drop, unless disarmed by taking it.
struct TempGuard(Option<PathBuf>);

impl Drop for TempGuard {
    fn drop(&mut self) {
        let Some(path) = self.0.take() else {
            return;
        };
        // Asynchronous, so a blocking remove never stalls a runtime worker thread.
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            runtime.spawn(async move {
                // On Windows a write still in flight holds the handle, so the delete can fail
                // until it finishes. Retry briefly; the startup sweep catches the rest.
                for _ in 0..10 {
                    match tokio::fs::remove_file(&path).await {
                        Ok(()) => return,
                        Err(err) if err.kind() == io::ErrorKind::NotFound => return,
                        Err(_) => tokio::time::sleep(Duration::from_millis(100)).await,
                    }
                }
            });
        } else {
            let _ = fs::remove_file(&path);
        }
    }
}

async fn write_then_rename(
    temp: &Path,
    target: &Path,
    mut body: ByteStream,
) -> Result<u64, BlobError> {
    let mut options = tokio::fs::OpenOptions::new();
    options.write(true).create_new(true);
    // Subject data stays readable by its owner only.
    #[cfg(unix)]
    options.mode(0o600);
    let mut file = options.open(temp).await?;
    let mut written = 0u64;
    while let Some(chunk) = body.next().await {
        let chunk = chunk?;
        file.write_all(&chunk).await?;
        written += u64::try_from(chunk.len()).unwrap_or(u64::MAX);
    }
    file.flush().await?;
    file.sync_all().await?;
    drop(file);
    tokio::fs::rename(temp, target).await?;
    Ok(written)
}

/// Flushes `dir` and each directory above it up to `root`, so the rename and any directories
/// `create_dir_all` made survive a crash. Best effort: the blob is already in place.
async fn sync_dirs(root: &Path, dir: &Path) {
    let root = root.to_path_buf();
    let dir = dir.to_path_buf();
    let _ = tokio::task::spawn_blocking(move || {
        let mut current = Some(dir.as_path());
        while let Some(path) = current {
            let _ = sync_dir(path);
            if path == root {
                break;
            }
            current = path.parent();
        }
    })
    .await;
}

#[cfg(unix)]
fn sync_dir(dir: &Path) -> io::Result<()> {
    fs::File::open(dir)?.sync_all()
}

#[cfg(windows)]
fn sync_dir(dir: &Path) -> io::Result<()> {
    use std::os::windows::fs::OpenOptionsExt as _;
    // FILE_FLAG_BACKUP_SEMANTICS: required to open a directory handle at all.
    const BACKUP_SEMANTICS: u32 = 0x0200_0000;
    fs::OpenOptions::new()
        .write(true)
        .custom_flags(BACKUP_SEMANTICS)
        .open(dir)?
        .sync_all()
}

#[cfg(not(any(unix, windows)))]
fn sync_dir(_dir: &Path) -> io::Result<()> {
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;
    use std::sync::Arc;

    use futures::stream;

    use super::*;

    struct Scratch(PathBuf);

    impl Scratch {
        fn new() -> Self {
            let dir = std::env::temp_dir().join(format!("tabula-blob-test-{}", Uuid::new_v4()));
            fs::create_dir_all(&dir).expect("scratch dir");
            Self(dir)
        }
    }

    impl Drop for Scratch {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn key(value: &str) -> BlobKey {
        BlobKey::new(value).expect("test key is valid")
    }

    fn body(chunks: Vec<&'static [u8]>) -> ByteStream {
        Box::pin(stream::iter(
            chunks
                .into_iter()
                .map(|c| Ok(Bytes::from_static(c)))
                .collect::<Vec<_>>(),
        ))
    }

    fn temp_files(root: &Path) -> usize {
        fs::read_dir(root.join(TEMP_DIR)).expect("temp dir").count()
    }

    #[tokio::test]
    async fn listing_returns_only_old_blobs_under_the_prefix() {
        let scratch = Scratch::new();
        let store = FsBlobStore::new(&scratch.0).expect("store");
        for name in ["jobs/a/x", "jobs/a/b/y", "other/z"] {
            store
                .put_stream(&key(name), body(vec![b"1"]))
                .await
                .expect("put");
        }
        let list = async |cutoff| {
            let keys = store.list_before(&key("jobs"), cutoff).await.expect("list");
            let mut keys: Vec<BlobKey> = keys.map(|k| k.expect("key")).collect().await;
            keys.sort();
            keys
        };
        let now = OffsetDateTime::now_utc();
        let hour = time::Duration::hours(1);
        assert_eq!(list(now - hour).await, Vec::new());
        assert_eq!(
            list(now + hour).await,
            vec![key("jobs/a/b/y"), key("jobs/a/x")]
        );
        let missing = store.list_before(&key("none"), now).await.expect("list");
        assert_eq!(missing.count().await, 0);
    }

    #[tokio::test]
    async fn a_read_only_store_reads_without_creating_anything() {
        let scratch = Scratch::new();
        assert!(FsBlobStore::open_read_only(scratch.0.join("missing")).is_err());
        let store = FsBlobStore::open_read_only(&scratch.0).expect("store");
        assert_eq!(store.head(&key("jobs/a")).await.expect("head"), None);
        assert_eq!(fs::read_dir(&scratch.0).expect("root").count(), 0);
    }

    #[test]
    fn key_rejects_parent_segments_absolute_paths_and_backslashes() {
        for bad in [
            "../escape",
            "a/../b",
            "/abs/path",
            "a\\b",
            "",
            "a//b",
            "./a",
            "C:/x",
        ] {
            assert!(BlobKey::new(bad).is_err(), "{bad:?} must be rejected");
        }
        assert!(BlobKey::new("jobs/abc/sections/orders/part-00001.ndjson").is_ok());
    }

    #[test]
    fn key_rejects_names_unsafe_on_some_platform() {
        let long = "a".repeat(129);
        for bad in [
            "a/con",
            "nul.txt",
            "jobs/com1",
            "lpt9.log",
            "a\0b",
            "Upper",
            "a.",
            ".tmp/x",
            "a b",
            long.as_str(),
        ] {
            assert!(BlobKey::new(bad).is_err(), "{bad:?} must be rejected");
        }
        assert!(
            BlobKey::new("jobs/console/x").is_ok(),
            "only exact device names are reserved"
        );
    }

    #[tokio::test]
    async fn put_then_get_round_trips_the_bytes() {
        let scratch = Scratch::new();
        let store = FsBlobStore::new(&scratch.0).expect("store");
        let meta = store
            .put_stream(&key("jobs/j1/part.ndjson"), body(vec![b"hello ", b"world"]))
            .await
            .expect("put");
        assert_eq!(meta.bytes, 11);
        let mut read = store
            .get_stream(&key("jobs/j1/part.ndjson"))
            .await
            .expect("get");
        let mut out = Vec::new();
        while let Some(chunk) = read.next().await {
            out.extend_from_slice(&chunk.expect("chunk"));
        }
        assert_eq!(out, b"hello world");
        assert_eq!(
            store.head(&key("jobs/j1/part.ndjson")).await.expect("head"),
            Some(BlobMeta::new(11))
        );
    }

    /// Pins the range bounds the filesystem store once seeked to before checking: an empty
    /// span, one starting at or past the end, and `u64::MAX` (an `lseek` error) are all empty.
    #[tokio::test]
    async fn an_empty_or_out_of_range_span_is_an_empty_stream() {
        let scratch = Scratch::new();
        let store = FsBlobStore::new(&scratch.0).expect("store");
        let k = key("jobs/j1/range");
        store
            .put_stream(&k, body(vec![b"0123456789"]))
            .await
            .expect("put");
        for (start, end) in [
            (5, 5),
            (7, 3),
            (10, 20),
            (u64::MAX, u64::MAX),
            (u64::MAX - 1, u64::MAX),
        ] {
            let mut read = store.get_range(&k, start, end).await.expect("range");
            assert!(read.next().await.is_none(), "{start}..{end}");
        }
        assert!(matches!(
            store.get_range(&key("jobs/none"), u64::MAX, u64::MAX).await,
            Err(BlobError::NotFound(_))
        ));
    }

    #[tokio::test]
    async fn a_missing_blob_is_not_found() {
        let scratch = Scratch::new();
        let store = FsBlobStore::new(&scratch.0).expect("store");
        let missing = key("jobs/none");
        assert!(matches!(
            store.get_stream(&missing).await,
            Err(BlobError::NotFound(_))
        ));
        assert_eq!(store.head(&missing).await.expect("head"), None);
    }

    #[tokio::test]
    async fn put_replaces_an_existing_blob() {
        let scratch = Scratch::new();
        let store = FsBlobStore::new(&scratch.0).expect("store");
        let k = key("jobs/j1/part");
        store
            .put_stream(&k, body(vec![b"first"]))
            .await
            .expect("put");
        store.put_stream(&k, body(vec![b"2nd"])).await.expect("put");
        assert_eq!(store.head(&k).await.expect("head"), Some(BlobMeta::new(3)));
    }

    /// Pins the atomic-write guarantee: a stream that fails partway must not leave a partial blob
    /// under the final key, nor a temporary file behind.
    #[tokio::test]
    async fn failed_stream_leaves_no_partial_blob_behind() {
        let scratch = Scratch::new();
        let store = FsBlobStore::new(&scratch.0).expect("store");
        let failing: ByteStream = Box::pin(stream::iter(vec![
            Ok(Bytes::from_static(b"partial")),
            Err(io::Error::other("connection dropped")),
        ]));
        let result = store.put_stream(&key("jobs/j1/part.ndjson"), failing).await;
        assert!(result.is_err());
        assert!(!scratch.0.join("jobs/j1/part.ndjson").exists());
        assert_eq!(temp_files(&scratch.0), 0, "temporary file was not removed");
    }

    /// Pins the cancelled-write leak: when the runtime aborts a task mid-write, dropping
    /// `put_stream` must not leave the partial temporary file, which holds subject data, behind.
    #[tokio::test]
    async fn a_write_dropped_midway_leaves_no_temporary_file() {
        let scratch = Scratch::new();
        let store = FsBlobStore::new(&scratch.0).expect("store");
        let stalled: ByteStream = Box::pin(
            stream::iter(vec![Ok(Bytes::from_static(b"partial"))]).chain(stream::pending()),
        );
        let target = key("jobs/j1/part");
        // Cancelled only once the body is asked for more after its first chunk, so the partial
        // write is on disk however long the setup took.
        let asked = Arc::new(tokio::sync::Notify::new());
        let signal = Arc::clone(&asked);
        let stalled: ByteStream = Box::pin(stalled.take(1).chain(stream::once(async move {
            signal.notify_one();
            std::future::pending::<io::Result<Bytes>>().await
        })));
        let put = store.put_stream(&target, stalled);
        tokio::select! {
            result = put => panic!("the stalled write finished: {result:?}"),
            () = asked.notified() => {}
        }
        for _ in 0..30 {
            if temp_files(&scratch.0) == 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        assert_eq!(temp_files(&scratch.0), 0);
        assert!(!scratch.0.join("jobs/j1/part").exists());
    }

    /// Pins the crash leftover: a temporary file older than the cutoff holds subject data and must
    /// go when a store opens, while a fresh one may belong to a live writer and must stay.
    #[tokio::test]
    async fn opening_a_store_sweeps_stale_temporary_files() {
        let scratch = Scratch::new();
        drop(FsBlobStore::new(&scratch.0).expect("store"));
        let temp = scratch.0.join(TEMP_DIR);
        let orphan = fs::File::create(temp.join("orphan.tmp")).expect("orphan");
        orphan
            .set_modified(SystemTime::now() - STALE_TEMP - Duration::from_secs(60))
            .expect("age the orphan");
        drop(orphan);
        fs::write(temp.join("live.tmp"), b"in flight").expect("live");
        FsBlobStore::new(&scratch.0).expect("reopen");
        assert!(!temp.join("orphan.tmp").exists());
        assert!(temp.join("live.tmp").exists());
    }

    #[tokio::test]
    async fn a_key_below_a_blob_or_naming_a_directory_holds_nothing() {
        let scratch = Scratch::new();
        let store = FsBlobStore::new(&scratch.0).expect("store");
        store
            .put_stream(&key("jobs/j1/part"), body(vec![b"1"]))
            .await
            .expect("put");
        let below = key("jobs/j1/part/x");
        assert!(matches!(
            store.get_stream(&below).await,
            Err(BlobError::NotFound(_))
        ));
        assert_eq!(store.head(&below).await.expect("head"), None);
        store.delete(&below).await.expect("delete below a blob");
        let dir = key("jobs/j1");
        assert!(matches!(
            store.get_stream(&dir).await,
            Err(BlobError::NotFound(_))
        ));
        store.delete(&dir).await.expect("delete a directory key");
        assert!(scratch.0.join("jobs/j1/part").exists());
    }

    #[tokio::test]
    async fn delete_prefix_removes_only_matching_keys_under_the_root() {
        let scratch = Scratch::new();
        let store = FsBlobStore::new(&scratch.0).expect("store");
        for (k, v) in [
            ("jobs/abc/x", b"1"),
            ("jobs/abc/s/y", b"2"),
            ("jobs/abcd/x", b"3"),
        ] {
            store
                .put_stream(&key(k), body(vec![v.as_slice()]))
                .await
                .expect("put");
        }
        let removed = store.delete_prefix(&key("jobs/abc")).await.expect("delete");
        assert_eq!(removed, 2);
        assert!(scratch.0.join("jobs/abcd/x").exists());
        assert!(!scratch.0.join("jobs/abc").exists());
        assert_eq!(
            store.delete_prefix(&key("jobs/abc")).await.expect("again"),
            0
        );
    }

    #[tokio::test]
    async fn delete_prefix_naming_a_single_blob_removes_it() {
        let scratch = Scratch::new();
        let store = FsBlobStore::new(&scratch.0).expect("store");
        store
            .put_stream(&key("a/b"), body(vec![b"1"]))
            .await
            .expect("put");
        assert_eq!(store.delete_prefix(&key("a/b")).await.expect("delete"), 1);
        assert_eq!(store.head(&key("a/b")).await.expect("head"), None);
    }

    /// Pins a symlinked temporary directory reached through a read-only handle: the sweep must
    /// not follow it out of the root and delete what is there.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_symlinked_temporary_directory_is_never_swept() {
        let scratch = Scratch::new();
        let outside = Scratch::new();
        fs::write(outside.0.join("host.tmp"), b"host data").expect("outside file");
        std::os::unix::fs::symlink(&outside.0, scratch.0.join(TEMP_DIR)).expect("symlink");
        let store = FsBlobStore::open_read_only(&scratch.0).expect("store");
        assert!(store.sweep_temp(Duration::ZERO).is_err());
        assert!(store.sweep_temporaries(Duration::ZERO).await.is_err());
        assert!(outside.0.join("host.tmp").exists());
        assert!(FsBlobStore::new(&scratch.0).is_err());
    }

    /// Pins the sweep the sweeper runs on every pass: it removes stale temporary files and
    /// keeps fresh ones, and a read-only handle without a temporary directory has none.
    #[tokio::test]
    async fn the_periodic_sweep_removes_stale_temporary_files() {
        let scratch = Scratch::new();
        let store = FsBlobStore::new(&scratch.0).expect("store");
        let temp = scratch.0.join(TEMP_DIR);
        let stale = fs::File::create(temp.join("stale.tmp")).expect("stale");
        stale
            .set_modified(SystemTime::now() - Duration::from_secs(120))
            .expect("age");
        drop(stale);
        fs::write(temp.join("fresh.tmp"), b"x").expect("fresh");
        let removed = store
            .sweep_temporaries(Duration::from_secs(60))
            .await
            .expect("sweep");
        assert_eq!(removed, 1);
        assert!(temp.join("fresh.tmp").exists());
        let bare = Scratch::new();
        let read_only = FsBlobStore::open_read_only(&bare.0).expect("store");
        assert_eq!(
            read_only.sweep_temporaries(Duration::ZERO).await.ok(),
            Some(0)
        );
    }

    /// Pins the listing that held Tokio's only blocking thread: a reader that pauses to delete
    /// what it was given must not wait behind the walk it paused.
    #[test]
    fn a_paused_listing_leaves_the_blocking_pool_free() {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .max_blocking_threads(1)
            .enable_all()
            .build()
            .expect("runtime");
        runtime.block_on(async {
            let scratch = Scratch::new();
            let store = FsBlobStore::new(&scratch.0).expect("store");
            let cutoff = OffsetDateTime::now_utc() + time::Duration::hours(1);
            for i in 0..(LIST_DEPTH * 2) {
                store
                    .put_stream(&key(&format!("jobs/j/{i}")), body(vec![b"1"]))
                    .await
                    .expect("put");
            }
            let mut keys = store.list_before(&key("jobs"), cutoff).await.expect("list");
            let first = keys.next().await.expect("one key").expect("key");
            // Let the walk fill the channel and block on it.
            tokio::time::sleep(Duration::from_millis(200)).await;
            let deleted = tokio::time::timeout(Duration::from_secs(5), store.delete(&first)).await;
            assert!(matches!(deleted, Ok(Ok(()))), "{deleted:?}");
            let rest = keys.count().await;
            assert_eq!(rest, LIST_DEPTH * 2 - 1);
        });
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn symlink_out_of_the_root_is_rejected() {
        let scratch = Scratch::new();
        let outside = Scratch::new();
        let store = FsBlobStore::new(&scratch.0).expect("store");
        std::os::unix::fs::symlink(&outside.0, scratch.0.join("link")).expect("symlink");
        let result = store.put_stream(&key("link/x"), body(vec![b"x"])).await;
        assert!(result.is_err());
        assert!(!outside.0.join("x").exists());
        assert!(store.delete_prefix(&key("link")).await.is_err());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn a_symlinked_final_component_is_rejected() {
        let scratch = Scratch::new();
        let outside = Scratch::new();
        let store = FsBlobStore::new(&scratch.0).expect("store");
        fs::write(outside.0.join("secret"), b"host data").expect("outside file");
        fs::create_dir_all(scratch.0.join("jobs")).expect("dir");
        std::os::unix::fs::symlink(outside.0.join("secret"), scratch.0.join("jobs/x"))
            .expect("symlink");
        assert!(store.get_stream(&key("jobs/x")).await.is_err());
        assert!(store.delete(&key("jobs/x")).await.is_err());
        assert!(outside.0.join("secret").exists());
    }
}
