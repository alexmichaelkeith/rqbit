//! Allocate new space before starting transfer. Existing payload bytes are
//! never zeroed. The caller owns the file exclusively during initialization.
use std::{fs::File, io};

pub(super) fn reserve(file: &File, length: u64) -> io::Result<()> {
    let current = file.metadata()?.len();
    if current == length {
        return Ok(());
    }
    if current > length {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "existing file exceeds expected length",
        ));
    }
    let length = i64::try_from(length).map_err(|_| {
        io::Error::new(io::ErrorKind::InvalidInput, "file too large to preallocate")
    })?;
    reserve_tail(file, current as i64, length)?;
    file.set_len(length as u64)
}

#[cfg(target_os = "macos")]
fn reserve_tail(file: &File, current: i64, length: i64) -> io::Result<()> {
    use nix::libc;
    use std::os::fd::AsRawFd;
    // F_PEOFPOSMODE extends from the physical end of the file. A final
    // set_len below sets logical EOF without overwriting an existing prefix.
    let mut request = libc::fstore_t {
        fst_flags: libc::F_ALLOCATEALL,
        fst_posmode: libc::F_PEOFPOSMODE,
        fst_offset: 0,
        fst_length: length - current,
        fst_bytesalloc: 0,
    };
    // SAFETY: file keeps this descriptor alive for the whole synchronous
    // call. The OS reads/writes a valid, uniquely borrowed fstore_t.
    if unsafe { libc::fcntl(file.as_raw_fd(), libc::F_PREALLOCATE, &mut request) } < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

#[cfg(any(target_os = "linux", target_os = "freebsd"))]
fn reserve_tail(file: &File, current: i64, length: i64) -> io::Result<()> {
    use nix::libc;
    use std::os::fd::AsRawFd;
    let offset = libc::off_t::try_from(current).map_err(|_| io::ErrorKind::InvalidInput)?;
    let end = libc::off_t::try_from(length).map_err(|_| io::ErrorKind::InvalidInput)?;
    // SAFETY: descriptor comes from the borrowed file and the non-negative
    // range fits off_t. posix_fallocate returns the error number directly.
    let code = unsafe { libc::posix_fallocate(file.as_raw_fd(), offset, end - offset) };
    if code != 0 {
        return Err(io::Error::from_raw_os_error(code));
    }
    Ok(())
}

#[cfg(not(any(target_os = "linux", target_os = "freebsd", target_os = "macos")))]
fn reserve_tail(mut file: &File, current: i64, length: i64) -> io::Result<()> {
    use std::io::{Read, Seek, SeekFrom};
    file.seek(SeekFrom::Start(current as u64))?;
    io::copy(
        &mut io::repeat(0).take((length - current) as u64),
        &mut file,
    )?;
    file.sync_data()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Read, Seek, Write};

    #[test]
    fn preallocate_preserves_existing_data_and_reserves_the_tail() -> io::Result<()> {
        let mut file = tempfile::tempfile()?;
        file.write_all(b"abc")?;
        let length = 256 * 1024;
        reserve(&file, length)?;
        reserve(&file, length)?;
        assert_eq!(file.metadata()?.len(), length);
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            assert!(file.metadata()?.blocks() * 512 >= length);
        }
        assert!(reserve(&file, 1).is_err());
        file.rewind()?;
        let mut data = Vec::new();
        file.read_to_end(&mut data)?;
        assert_eq!(&data[..3], b"abc");
        assert!(data[3..].iter().all(|&v| v == 0));
        Ok(())
    }
}
