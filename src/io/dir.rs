//! Directories of files, which the `cluster` engine stores a database in.

use std::{
    collections::BTreeMap,
    fmt, io,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
};

use super::{IoBackend, Memory};
use crate::num::lock;

/// A directory of named files, flat, under the `cluster` engine.
///
/// Creating and removing files becomes durable only after
/// [`sync`](Self::sync), as writes to a file do after
/// [`IoBackend::sync`].
pub trait Dir: Send + Sync + fmt::Debug {
    /// Opens file `name`, creating it empty if it doesn't exist.
    ///
    /// # Errors
    /// Fails if the storage does.
    fn open(&self, name: &str) -> io::Result<Box<dyn IoBackend>>;

    /// Removes file `name`, which may not exist.
    ///
    /// # Errors
    /// Fails if the storage does.
    fn remove(&self, name: &str) -> io::Result<()>;

    /// The names of all files, in sorted order.
    ///
    /// # Errors
    /// Fails if the storage does.
    fn list(&self) -> io::Result<Vec<String>>;

    /// Makes the files created and removed so far durable.
    ///
    /// # Errors
    /// Fails if the storage does.
    fn sync(&self) -> io::Result<()>;
}

/// A directory on the file system. Each file is opened as a
/// [`Posix`](super::Posix) backend, which locks it.
#[cfg(any(unix, windows))]
#[derive(Debug)]
pub struct Directory {
    path: PathBuf,
}

#[cfg(any(unix, windows))]
impl Directory {
    /// Opens the directory at `path`, creating it if it doesn't exist.
    ///
    /// # Errors
    /// Fails if `path` can't be created or isn't a directory.
    pub fn open(path: &Path) -> io::Result<Self> {
        #[cfg(unix)]
        let existed = path.is_dir();
        #[cfg(unix)]
        let missing = path
            .ancestors()
            .skip(1)
            .take_while(|p| !p.as_os_str().is_empty() && !p.exists())
            .count();
        std::fs::create_dir_all(path)?;
        #[cfg(unix)]
        for created in path.ancestors().take(missing.saturating_add(1)) {
            match super::sync_parent_dir(created) {
                // Only matters if a crash cut its creation short, and can't be
                // done where the parent may be entered but not read.
                Err(e) if existed && e.kind() == io::ErrorKind::PermissionDenied => {}
                done => done?,
            }
        }
        Ok(Self {
            path: path.to_owned(),
        })
    }
}

#[cfg(any(unix, windows))]
impl Dir for Directory {
    fn open(&self, name: &str) -> io::Result<Box<dyn IoBackend>> {
        Ok(Box::new(super::Posix::open(&self.path.join(name))?))
    }

    fn remove(&self, name: &str) -> io::Result<()> {
        match std::fs::remove_file(self.path.join(name)) {
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
            done => done,
        }
    }

    fn list(&self) -> io::Result<Vec<String>> {
        let mut names = Vec::new();
        for entry in std::fs::read_dir(&self.path)? {
            if let Ok(name) = entry?.file_name().into_string() {
                names.push(name);
            }
        }
        names.sort_unstable();
        Ok(names)
    }

    fn sync(&self) -> io::Result<()> {
        #[cfg(unix)]
        std::fs::File::open(&self.path)?.sync_all()?;
        Ok(())
    }
}

/// A directory in memory, of [`Memory`] files. Clones share the files.
///
/// With crash simulation on, [`crash`](Self::crash) gives the directory as
/// power loss could leave it: every file crashed as [`Memory::crash`] does.
/// Creating and removing files counts as durable at once.
#[derive(Clone, Debug, Default)]
pub struct MemoryDir {
    files: Arc<Mutex<BTreeMap<String, Memory>>>,
    simulate: bool,
}

impl MemoryDir {
    /// An empty directory.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// An empty directory whose files simulate crashes.
    #[must_use]
    pub fn with_crash_simulation() -> Self {
        Self {
            simulate: true,
            ..Self::default()
        }
    }

    /// The directory after a crash: each unsynced write of each file
    /// survives, torn or not at all as `keep` decides, as in
    /// [`Memory::crash`]. `keep` gets the file's name and the sector's index
    /// in the write.
    #[must_use]
    pub fn crash(&self, mut keep: impl FnMut(&str, usize) -> bool) -> Self {
        let files = lock(&self.files)
            .iter()
            .map(|(name, file)| (name.clone(), file.crash(|i| keep(name, i))))
            .collect();
        Self {
            files: Arc::new(Mutex::new(files)),
            simulate: self.simulate,
        }
    }

    /// The file `name`, if it exists.
    #[must_use]
    pub fn file(&self, name: &str) -> Option<Memory> {
        lock(&self.files).get(name).cloned()
    }
}

impl Dir for MemoryDir {
    fn open(&self, name: &str) -> io::Result<Box<dyn IoBackend>> {
        let file = lock(&self.files)
            .entry(name.to_owned())
            .or_insert_with(|| {
                if self.simulate {
                    Memory::with_crash_simulation()
                } else {
                    Memory::new()
                }
            })
            .clone();
        Ok(Box::new(file))
    }

    fn remove(&self, name: &str) -> io::Result<()> {
        lock(&self.files).remove(name);
        Ok(())
    }

    fn list(&self) -> io::Result<Vec<String>> {
        Ok(lock(&self.files).keys().cloned().collect())
    }

    fn sync(&self) -> io::Result<()> {
        Ok(())
    }
}

#[cfg(all(test, unix))]
mod tests {
    use std::{
        fs::{self, Permissions},
        os::unix::fs::PermissionsExt,
    };

    use super::*;

    /// A service's directory often sits in one it can enter but not read.
    #[test]
    fn opens_below_an_unreadable_parent() {
        let parent = std::env::temp_dir().join(format!("tachyon-dir-{:x}", rand::random::<u64>()));
        let path = parent.join("db");
        Directory::open(&path).unwrap();
        fs::set_permissions(&parent, Permissions::from_mode(0o311)).unwrap();
        let opened = Directory::open(&path);
        fs::set_permissions(&parent, Permissions::from_mode(0o700)).unwrap();
        fs::remove_dir_all(parent).unwrap();
        opened.unwrap();
    }
}
