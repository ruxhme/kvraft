use fs2::FileExt;
use std::fs::{self, File, OpenOptions};
use std::io;
use std::path::Path;

pub(crate) struct DirectoryLock {
    file: File,
}

impl DirectoryLock {
    pub(crate) fn acquire(directory: &Path) -> io::Result<Self> {
        fs::create_dir_all(directory)?;
        // Keep this file in place so every owner locks the same inode.
        let file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(directory.join("LOCK"))?;
        loop {
            match FileExt::try_lock_exclusive(&file) {
                Ok(()) => return Ok(Self { file }),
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

impl Drop for DirectoryLock {
    fn drop(&mut self) {
        // A child spawned concurrently can still hold a copy of this descriptor
        // until exec. Release the lock now so a new owner can open the directory.
        while let Err(error) = FileExt::unlock(&self.file) {
            if error.kind() != io::ErrorKind::Interrupted {
                break;
            }
        }
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;

    #[test]
    fn owner_releases_lock_even_with_a_duplicate_descriptor() -> io::Result<()> {
        let directory =
            std::env::temp_dir().join(format!("kvraft-lock-drop-{}", std::process::id()));
        fs::create_dir(&directory)?;
        let result = (|| {
            let owner = DirectoryLock::acquire(&directory)?;
            let duplicate = owner.file.try_clone()?;
            assert_eq!(
                DirectoryLock::acquire(&directory)
                    .err()
                    .map(|error| error.kind()),
                Some(io::ErrorKind::WouldBlock)
            );
            drop(owner);

            let reopened = DirectoryLock::acquire(&directory)?;
            drop(duplicate);
            assert_eq!(
                DirectoryLock::acquire(&directory)
                    .err()
                    .map(|error| error.kind()),
                Some(io::ErrorKind::WouldBlock)
            );
            drop(reopened);
            Ok(())
        })();
        fs::remove_dir_all(directory)?;
        result
    }
}
