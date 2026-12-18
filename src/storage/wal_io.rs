use std::{fs::File, io, io::Write, path::Path};

use super::codec::{Record, encode_record_into};

const CHUNK_BYTES: usize = 4 * 1024 * 1024;

#[derive(Clone, Copy)]
pub(super) enum Mode {
    Blocking,
    #[cfg(all(target_os = "linux", feature = "uring"))]
    Uring,
}

impl Mode {
    pub fn configured() -> io::Result<Self> {
        match std::env::var("KVRAFT_WAL_BACKEND") {
            Err(std::env::VarError::NotPresent) => Ok(Self::Blocking),
            Ok(value) if value == "blocking" => Ok(Self::Blocking),
            #[cfg(all(target_os = "linux", feature = "uring"))]
            Ok(value) if value == "io_uring" => Ok(Self::Uring),
            #[cfg(not(all(target_os = "linux", feature = "uring")))]
            Ok(value) if value == "io_uring" => Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "the io_uring WAL backend requires a Linux build with --features uring",
            )),
            _ => Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "KVRAFT_WAL_BACKEND must be blocking or io_uring",
            )),
        }
    }

    pub fn name(self) -> &'static str {
        match self {
            Self::Blocking => "blocking",
            #[cfg(all(target_os = "linux", feature = "uring"))]
            Self::Uring => "io_uring",
        }
    }
}

pub(super) struct Writer {
    backend: Backend,
    buffer: Vec<u8>,
}

enum Backend {
    Blocking,
    #[cfg(all(target_os = "linux", feature = "uring"))]
    Uring(UringWriter),
}

impl Writer {
    pub fn open(mode: Mode) -> io::Result<Self> {
        let backend = match mode {
            Mode::Blocking => Backend::Blocking,
            #[cfg(all(target_os = "linux", feature = "uring"))]
            Mode::Uring => Backend::Uring(UringWriter::open()?),
        };
        Ok(Self {
            backend,
            buffer: Vec::new(),
        })
    }

    pub fn write_batch<'a>(
        &mut self,
        file: &mut File,
        path: &Path,
        mut offset: u64,
        records: impl Iterator<Item = &'a Record>,
    ) -> io::Result<u64> {
        // Both backends write the same chunks and use one sync per group.
        // A chunk can exceed the target by at most one record.
        let mut buffer = std::mem::take(&mut self.buffer);
        let result = (|| {
            for record in records {
                encode_record_into(record, &mut buffer)?;
                if buffer.len() >= CHUNK_BYTES {
                    offset = self.backend.write_chunk(file, path, offset, &mut buffer)?;
                    buffer.clear();
                }
            }
            if !buffer.is_empty() {
                offset = self.backend.write_chunk(file, path, offset, &mut buffer)?;
            }
            self.backend.sync(file)?;
            Ok(offset)
        })();
        if buffer.capacity() <= CHUNK_BYTES * 2 {
            buffer.clear();
            self.buffer = buffer;
        }
        result
    }
}

impl Backend {
    #[cfg_attr(
        not(all(target_os = "linux", feature = "uring")),
        allow(
            clippy::ptr_arg,
            reason = "the Linux backend transfers the buffer to the kernel"
        )
    )]
    fn write_chunk(
        &mut self,
        file: &mut File,
        path: &Path,
        offset: u64,
        buffer: &mut Vec<u8>,
    ) -> io::Result<u64> {
        let end = offset
            .checked_add(buffer.len() as u64)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "WAL offset overflow"))?;
        match self {
            Self::Blocking => {
                let _ = path;
                file.write_all(buffer)
            }
            #[cfg(all(target_os = "linux", feature = "uring"))]
            Self::Uring(writer) => writer.write_chunk(file, path, offset, buffer),
        }?;
        Ok(end)
    }

    fn sync(&self, file: &File) -> io::Result<()> {
        match self {
            Self::Blocking => file.sync_data(),
            #[cfg(all(target_os = "linux", feature = "uring"))]
            Self::Uring(writer) => {
                let (_, active) = writer
                    .file
                    .as_ref()
                    .expect("WAL batch wrote at least one chunk");
                writer.runtime.block_on(active.sync_data())
            }
        }
    }
}

#[cfg(all(target_os = "linux", feature = "uring"))]
struct UringWriter {
    file: Option<(std::path::PathBuf, tokio_uring::fs::File)>,
    runtime: tokio_uring::Runtime,
}

#[cfg(all(target_os = "linux", feature = "uring"))]
impl UringWriter {
    fn open() -> io::Result<Self> {
        let runtime = tokio_uring::Runtime::new(&tokio_uring::builder()).map_err(|error| {
            io::Error::new(
                error.kind(),
                format!("could not initialize the io_uring WAL backend: {error}"),
            )
        })?;
        Ok(Self {
            file: None,
            runtime,
        })
    }

    fn write_chunk(
        &mut self,
        file: &File,
        path: &Path,
        offset: u64,
        buffer: &mut Vec<u8>,
    ) -> io::Result<()> {
        if self
            .file
            .as_ref()
            .is_none_or(|(current, _)| current != path)
        {
            if let Some((_, old_file)) = self.file.take() {
                self.runtime.block_on(old_file.close())?;
            }
            self.file = Some((
                path.to_path_buf(),
                tokio_uring::fs::File::from_std(file.try_clone()?),
            ));
        }
        let file = &self.file.as_ref().expect("WAL file initialized").1;
        let (result, returned) = self
            .runtime
            .block_on(file.write_all_at(std::mem::take(buffer), offset));
        *buffer = returned;
        result
    }
}
