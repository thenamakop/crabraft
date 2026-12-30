//! The file operations that the log works on (Sim 7.1). Real files and the simulated disk
//! provide them, and one list of steps shows that both behave the same.

/// The operations on one node folder. Every name is a name inside that folder.
///
/// There is no rename, because the log doesn't need it.
///
/// # Errors
/// Every operation returns a [`FileError`]. A missing file or folder is
/// [`FileErrorKind::NotFound`].
pub trait Files {
    /// Makes the folder itself. `AlreadyExists` if it is there.
    ///
    /// # Errors
    /// See the trait.
    fn make_folder(&mut self) -> Result<(), FileError>;

    /// Creates an empty file. `AlreadyExists` if the name exists.
    ///
    /// # Errors
    /// See the trait.
    fn create(&mut self, name: &str) -> Result<(), FileError>;

    /// Writes the bytes at a position of a file that exists. Behind the old end, the gap
    /// reads as zeros. An empty write changes nothing.
    ///
    /// # Errors
    /// See the trait.
    fn write(&mut self, name: &str, at: u64, bytes: &[u8]) -> Result<(), FileError>;

    /// Cuts the file, or makes it longer with zeros.
    ///
    /// # Errors
    /// See the trait.
    fn set_len(&mut self, name: &str, len: u64) -> Result<(), FileError>;

    /// Makes the content and the length of a file durable.
    ///
    /// # Errors
    /// See the trait.
    fn sync(&mut self, name: &str) -> Result<(), FileError>;

    /// Makes the names in the folder durable.
    ///
    /// # Errors
    /// See the trait.
    fn sync_folder(&mut self) -> Result<FolderSync, FileError>;

    /// Makes the folder's own name durable.
    ///
    /// # Errors
    /// See the trait.
    fn sync_parent(&mut self) -> Result<FolderSync, FileError>;

    /// Deletes a file. The same name can be created again.
    ///
    /// # Errors
    /// See the trait.
    fn delete(&mut self, name: &str) -> Result<(), FileError>;

    /// Everything in the folder, sorted by name.
    ///
    /// # Errors
    /// See the trait.
    fn list(&self) -> Result<Vec<Listed>, FileError>;

    /// The whole content of a file, also what isn't synced.
    ///
    /// # Errors
    /// See the trait.
    fn read(&self, name: &str) -> Result<Vec<u8>, FileError>;
}

/// What a sync of a folder did. Windows has no such sync, and a node goes on there: it is
/// not an error, because a failed folder sync stops a node (rule K2).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FolderSync {
    Done,
    NotSupported,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Listed {
    pub name: String,
    /// A folder inside the folder has length 0.
    pub len: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("{message}")]
pub struct FileError {
    pub kind: FileErrorKind,
    /// The words of the system, for the report of a refusal.
    pub message: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FileErrorKind {
    NotFound,
    AlreadyExists,
    Other,
}
