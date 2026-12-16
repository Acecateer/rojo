use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant, SystemTime};
use std::{fs, io, thread};

use crossbeam_channel::{Receiver, RecvTimeoutError, Sender};

use crate::{DirEntry, Metadata, ReadDir, VfsBackend, VfsEvent};

/// Pause between two scans. A scan of a large game (about 1,400 watched paths)
/// costs roughly 60 ms of CPU, so this sets how busy an idle server is.
const POLL_INTERVAL: Duration = Duration::from_millis(350);

/// `VfsBackend` that uses `std::fs` and watches for changes by polling.
///
/// WWS fork: upstream watches with `notify`'s native watcher, which keeps a
/// handle open on every watched folder. Windows then refuses to rename or
/// recycle any folder above one of them. `notify`'s own `PollWatcher` is no
/// replacement: it compares modified times in whole seconds, so it misses the
/// second of two saves made within one second.
pub struct StdBackend {
    new_watches: Sender<(PathBuf, Snapshot)>,
    events: Receiver<VfsEvent>,
    watches: HashSet<PathBuf>,
}

impl StdBackend {
    pub fn new() -> io::Result<StdBackend> {
        let (new_watches, watch_receiver) = crossbeam_channel::unbounded();
        let (event_sender, events) = crossbeam_channel::unbounded();

        thread::Builder::new()
            .name("memofs watcher".to_owned())
            .spawn(move || poll(watch_receiver, event_sender))?;

        Ok(Self {
            new_watches,
            events,
            watches: HashSet::new(),
        })
    }
}

#[derive(Debug, PartialEq)]
enum Stamp {
    Dir,
    File {
        modified: Option<SystemTime>,
        len: u64,
    },
}

type Snapshot = HashMap<PathBuf, Stamp>;

/// Runs until the `StdBackend` holding the other end of `new_watches` is dropped.
fn poll(new_watches: Receiver<(PathBuf, Snapshot)>, events: Sender<VfsEvent>) {
    let mut watches: HashMap<PathBuf, Snapshot> = HashMap::new();

    loop {
        let next_scan = Instant::now() + POLL_INTERVAL;
        loop {
            match new_watches.recv_deadline(next_scan) {
                Ok((path, snapshot)) => {
                    watches.insert(path, snapshot);
                }
                Err(RecvTimeoutError::Timeout) => break,
                Err(RecvTimeoutError::Disconnected) => return,
            }
        }

        for (path, snapshot) in &mut watches {
            let current = scan(path);
            for event in changes(snapshot, &current) {
                if events.send(event).is_err() {
                    return;
                }
            }
            *snapshot = current;
        }
    }
}

fn scan(path: &Path) -> Snapshot {
    let mut snapshot = Snapshot::new();
    if let Ok(metadata) = fs::metadata(path) {
        scan_into(&mut snapshot, path.to_path_buf(), metadata);
    }
    snapshot
}

/// Paths that can't be read are left out. If that was only temporary, they are
/// reported as removed and then created, and both make the caller look again.
fn scan_into(snapshot: &mut Snapshot, path: PathBuf, metadata: fs::Metadata) {
    if !metadata.is_dir() {
        let stamp = Stamp::File {
            modified: metadata.modified().ok(),
            len: metadata.len(),
        };
        snapshot.insert(path, stamp);
        return;
    }

    if let Ok(entries) = fs::read_dir(&path) {
        for entry in entries.flatten() {
            let metadata = entry.metadata().and_then(|metadata| {
                if metadata.file_type().is_symlink() {
                    fs::metadata(entry.path())
                } else {
                    Ok(metadata)
                }
            });
            if let Ok(metadata) = metadata {
                scan_into(snapshot, entry.path(), metadata);
            }
        }
    }
    snapshot.insert(path, Stamp::Dir);
}

/// Removals list children before their folder and creations the folder first,
/// so each event finds the smallest part of the tree it affects.
fn changes(old: &Snapshot, new: &Snapshot) -> Vec<VfsEvent> {
    let mut removed: Vec<_> = old.keys().filter(|path| !new.contains_key(*path)).collect();
    removed.sort_unstable_by(|a, b| b.cmp(a));

    let mut created = Vec::new();
    let mut written = Vec::new();
    for (path, stamp) in new {
        match old.get(path) {
            None => created.push(path),
            Some(old_stamp) if old_stamp != stamp => written.push(path),
            Some(_) => {}
        }
    }
    created.sort_unstable();

    let removed = removed.into_iter().cloned().map(VfsEvent::Remove);
    let created = created.into_iter().cloned().map(VfsEvent::Create);
    let written = written.into_iter().cloned().map(VfsEvent::Write);
    removed.chain(created).chain(written).collect()
}

impl VfsBackend for StdBackend {
    fn read(&mut self, path: &Path) -> io::Result<Vec<u8>> {
        fs_err::read(path)
    }

    fn write(&mut self, path: &Path, data: &[u8]) -> io::Result<()> {
        fs_err::write(path, data)
    }

    fn exists(&mut self, path: &Path) -> io::Result<bool> {
        std::fs::exists(path)
    }

    fn read_dir(&mut self, path: &Path) -> io::Result<ReadDir> {
        let entries: Result<Vec<_>, _> = fs_err::read_dir(path)?.collect();
        let mut entries = entries?;

        entries.sort_by_cached_key(|entry| entry.file_name());

        let inner = entries
            .into_iter()
            .map(|entry| Ok(DirEntry { path: entry.path() }));

        Ok(ReadDir {
            inner: Box::new(inner),
        })
    }

    fn create_dir(&mut self, path: &Path) -> io::Result<()> {
        fs_err::create_dir(path)
    }

    fn create_dir_all(&mut self, path: &Path) -> io::Result<()> {
        fs_err::create_dir_all(path)
    }

    fn remove_file(&mut self, path: &Path) -> io::Result<()> {
        fs_err::remove_file(path)
    }

    fn remove_dir_all(&mut self, path: &Path) -> io::Result<()> {
        fs_err::remove_dir_all(path)
    }

    fn metadata(&mut self, path: &Path) -> io::Result<Metadata> {
        let inner = fs_err::metadata(path)?;

        Ok(Metadata {
            is_file: inner.is_file(),
        })
    }

    fn canonicalize(&mut self, path: &Path) -> io::Result<PathBuf> {
        dunce::canonicalize(path)
    }

    fn event_receiver(&self) -> crossbeam_channel::Receiver<VfsEvent> {
        self.events.clone()
    }

    fn watch(&mut self, path: &Path) -> io::Result<()> {
        if path
            .ancestors()
            .any(|ancestor| self.watches.contains(ancestor))
        {
            return Ok(());
        }

        self.watches.insert(path.to_path_buf());
        self.new_watches
            .send((path.to_path_buf(), scan(path)))
            .map_err(io::Error::other)
    }

    /// Does nothing: polling a missing path is cheap, and a deleted folder can
    /// come back (reinstalled packages) and has to be picked up again.
    fn unwatch(&mut self, _path: &Path) -> io::Result<()> {
        Ok(())
    }
}

#[cfg(test)]
mod test {
    use super::*;

    fn write(path: &Path, contents: &str, modified: SystemTime) {
        fs::write(path, contents).unwrap();
        let file = fs::File::options().write(true).open(path).unwrap();
        file.set_modified(modified).unwrap();
    }

    fn describe(events: Vec<VfsEvent>, root: &Path) -> Vec<String> {
        let name = |path: PathBuf| {
            let relative = path.strip_prefix(root).unwrap();
            relative.to_str().unwrap().replace('\\', "/")
        };
        let describe = |event| match event {
            VfsEvent::Create(path) => format!("create {}", name(path)),
            VfsEvent::Write(path) => format!("write {}", name(path)),
            VfsEvent::Remove(path) => format!("remove {}", name(path)),
        };
        events.into_iter().map(describe).collect()
    }

    #[test]
    fn sees_every_save_within_one_second() {
        let root = tempfile::tempdir().unwrap();
        let file = root.path().join("module.luau");
        let second = SystemTime::UNIX_EPOCH + Duration::from_secs(1_700_000_000);

        write(&file, "return 1", second);
        let first = scan(root.path());
        write(&file, "return 2", second + Duration::from_millis(1));
        let later = scan(root.path());
        write(&file, "return 3", second - Duration::from_secs(60));
        let older = scan(root.path());

        let events = |old, new| describe(changes(old, new), root.path());
        assert_eq!(events(&first, &later), ["write module.luau"]);
        assert_eq!(events(&later, &older), ["write module.luau"]);
        assert!(events(&older, &scan(root.path())).is_empty());
    }

    #[test]
    fn orders_folder_removals_and_creations() {
        let root = tempfile::tempdir().unwrap();
        let empty = scan(root.path());
        fs::create_dir_all(root.path().join("a/b")).unwrap();
        fs::write(root.path().join("a/b/c.luau"), "").unwrap();
        let full = scan(root.path());

        assert_eq!(
            describe(changes(&empty, &full), root.path()),
            ["create a", "create a/b", "create a/b/c.luau"]
        );
        assert_eq!(
            describe(changes(&full, &empty), root.path()),
            ["remove a/b/c.luau", "remove a/b", "remove a"]
        );
    }

    #[test]
    fn watched_folder_can_be_renamed_and_come_back() {
        let root = tempfile::tempdir().unwrap();
        let systems = root.path().join("systems");
        let watched = systems.join("combat");
        fs::create_dir_all(&watched).unwrap();

        let mut backend = StdBackend::new().unwrap();
        backend.watch(&watched).unwrap();
        let events = backend.event_receiver();
        let next = || events.recv_timeout(Duration::from_secs(10)).unwrap();

        fs::rename(&systems, root.path().join("renamed")).unwrap();
        assert!(matches!(next(), VfsEvent::Remove(path) if path == watched));
        backend.unwatch(&watched).unwrap();

        fs::create_dir_all(&watched).unwrap();
        assert!(matches!(next(), VfsEvent::Create(path) if path == watched));
    }
}
