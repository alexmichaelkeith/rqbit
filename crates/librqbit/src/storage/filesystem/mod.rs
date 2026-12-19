mod fs;
pub(crate) mod opened_file;
mod preallocate;
mod sparse;

pub use fs::{FilesystemStorage, FilesystemStorageFactory};
pub use opened_file::OurFileExt;
