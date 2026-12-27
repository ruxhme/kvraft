use fs2::FileExt;
use std::fs::{self, File, OpenOptions};
use std::io;
use std::path::Path;

pub(crate) struct DirectoryLock {
    _file: File,
}

impl DirectoryLock {
    pub(crate) fn acquire(directory: &Path) -> io::Result<Self> {
        fs::create_dir_all(directory)?;
        // Keep this file in place so every owner locks the same inode. The OS
        // releases the lock when the file is closed, including on process exit.
        let file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(directory.join("LOCK"))?;
        loop {
            match FileExt::try_lock_exclusive(&file) {
                Ok(()) => return Ok(Self { _file: file }),
                Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                Err(error)
                    if error.raw_os_error() == fs2::lock_contended_error().raw_os_error() =>
                {
                    return Err(io::Error::new(
                        io::ErrorKind::WouldBlock,
                        format!("data directory is already in use: {}", directory.display()),
                    ));
                }
                Err(error) => return Err(error),
            }
        }
    }
}
