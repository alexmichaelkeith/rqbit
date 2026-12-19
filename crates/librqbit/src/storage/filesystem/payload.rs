//! Treat every component supplied by the torrent as untrusted, including
//! components from an earlier run that are now being opened for a recheck.
use std::{
    fs::{self, File},
    io,
    path::{Component, Path},
};

fn parts(path: &Path) -> io::Result<(&Path, &Path)> {
    let invalid = || io::Error::new(io::ErrorKind::InvalidInput, "invalid payload path");
    if path
        .components()
        .any(|part| !matches!(part, Component::Normal(_)))
    {
        return Err(invalid());
    }
    Ok((
        path.parent().ok_or_else(invalid)?,
        Path::new(path.file_name().ok_or_else(invalid)?),
    ))
}

fn changed() -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        "expected the original regular payload file",
    )
}

pub(super) use platform::Root;

#[cfg(unix)]
mod platform {
    use super::*;
    use nix::{
        errno::Errno,
        fcntl::{AtFlags, OFlag, open, openat},
        sys::stat::{Mode, SFlag, fstat, fstatat, mkdirat},
        unistd::{UnlinkatFlags, unlinkat},
    };

    pub(in super::super) struct Root(File);

    fn directory_flags() -> OFlag {
        OFlag::O_CLOEXEC | OFlag::O_DIRECTORY | OFlag::O_NOFOLLOW | OFlag::O_RDONLY
    }

    impl Root {
        pub(in super::super) fn open(root: &Path, create: bool) -> io::Result<Self> {
            let root = if root.as_os_str().is_empty() {
                Path::new(".")
            } else {
                root
            };
            if create {
                fs::create_dir_all(root)?;
            }
            Ok(Self(open(root, directory_flags(), Mode::empty())?.into()))
        }

        fn parent<'a>(&self, path: &'a Path, create: bool) -> io::Result<(File, &'a Path)> {
            let (parent, name) = parts(path)?;
            let mut fd = self.0.try_clone()?;
            for component in parent.iter() {
                let child = || openat(&fd, component, directory_flags(), Mode::empty());
                let opened = match child() {
                    Err(Errno::ENOENT) if create => {
                        match mkdirat(&fd, component, Mode::from_bits_truncate(0o777)) {
                            Ok(()) | Err(Errno::EEXIST) => {}
                            Err(e) => return Err(e.into()),
                        }
                        child()?
                    }
                    other => other?,
                };
                fd = opened.into();
            }
            Ok((fd, name))
        }

        pub(in super::super) fn payload(&self, path: &Path, overwrite: bool) -> io::Result<File> {
            let (parent, name) = self.parent(path, true)?;
            let mut flags = OFlag::O_NOFOLLOW
                | OFlag::O_NONBLOCK
                | OFlag::O_CLOEXEC
                | OFlag::O_RDWR
                | OFlag::O_CREAT;
            if !overwrite {
                flags |= OFlag::O_EXCL;
            } else {
                match fstatat(&parent, name, AtFlags::AT_SYMLINK_NOFOLLOW) {
                    Ok(st) if st.st_mode & SFlag::S_IFMT.bits() != SFlag::S_IFREG.bits() => {
                        return Err(changed());
                    }
                    Ok(_) | Err(Errno::ENOENT) => {}
                    Err(e) => return Err(e.into()),
                }
            }
            // One open for exclusive creation. Never close the new file and
            // reopen its name, which another process could have replaced.
            let file = File::from(openat(
                &parent,
                name,
                flags,
                Mode::from_bits_truncate(0o666),
            )?);
            if !file.metadata()?.is_file() {
                return Err(changed());
            }
            Ok(file)
        }

        pub(in super::super) fn remove(&self, path: &Path, original: &File) -> io::Result<()> {
            let (parent, name) = self.parent(path, false)?;
            let expected = fstat(original)?;
            let actual = fstatat(&parent, name, AtFlags::AT_SYMLINK_NOFOLLOW)?;
            if (actual.st_dev, actual.st_ino) != (expected.st_dev, expected.st_ino) {
                return Err(changed());
            }
            Ok(unlinkat(&parent, name, UnlinkatFlags::NoRemoveDir)?)
        }

        pub(in super::super) fn remove_directory(&self, path: &Path) -> io::Result<()> {
            let (parent, name) = self.parent(path, false)?;
            Ok(unlinkat(&parent, name, UnlinkatFlags::RemoveDir)?)
        }
    }
}

#[cfg(not(unix))]
mod platform {
    use super::*;
    use std::path::PathBuf;
    pub(in super::super) struct Root(PathBuf);

    fn metadata(path: &Path) -> io::Result<fs::Metadata> {
        let meta = fs::symlink_metadata(path)?;
        #[cfg(windows)]
        {
            use std::os::windows::fs::MetadataExt;
            // Reject reparse points including directory junctions.
            if meta.file_attributes() & 0x400 != 0 {
                return Err(changed());
            }
        }
        if meta.is_symlink() {
            return Err(changed());
        }
        Ok(meta)
    }

    impl Root {
        pub(in super::super) fn open(root: &Path, create: bool) -> io::Result<Self> {
            let root = if root.as_os_str().is_empty() {
                Path::new(".")
            } else {
                root
            };
            if create {
                fs::create_dir_all(root)?;
            }
            if !metadata(root)?.is_dir() {
                return Err(changed());
            }
            Ok(Self(root.to_owned()))
        }
        fn resolve(&self, path: &Path, create: bool) -> io::Result<PathBuf> {
            let (parent, name) = parts(path)?;
            let mut result = self.0.clone();
            for component in parent.iter() {
                result.push(component);
                if create {
                    match fs::create_dir(&result) {
                        Ok(()) => {}
                        Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {}
                        Err(e) => return Err(e),
                    }
                }
                if !metadata(&result)?.is_dir() {
                    return Err(changed());
                }
            }
            Ok(result.join(name))
        }
        pub(in super::super) fn payload(&self, path: &Path, overwrite: bool) -> io::Result<File> {
            let full = self.resolve(path, true)?;
            match metadata(&full) {
                Ok(m) if !m.is_file() => return Err(changed()),
                Ok(_) => {}
                Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                Err(e) => return Err(e),
            }
            fs::OpenOptions::new()
                .read(true)
                .write(true)
                .create(true)
                .truncate(false)
                .create_new(!overwrite)
                .open(full)
        }
        pub(in super::super) fn remove(&self, path: &Path, original: &File) -> io::Result<()> {
            let file = self.resolve(path, false)?;
            let actual = metadata(&file)?;
            let expected = original.metadata()?;
            if !actual.is_file()
                || actual.created().ok() != expected.created().ok()
                || actual.len() != expected.len()
            {
                return Err(changed());
            }
            fs::remove_file(file)
        }
        pub(in super::super) fn remove_directory(&self, path: &Path) -> io::Result<()> {
            let full = self.resolve(path, false)?;
            if !metadata(&full)?.is_dir() {
                return Err(changed());
            }
            fs::remove_dir(full)
        }
    }
}
