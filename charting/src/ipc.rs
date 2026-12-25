use anyhow::{Result, ensure};
use std::fs;
#[cfg(unix)]
use std::fs::{File, OpenOptions};
use std::path::Path;

#[cfg(unix)]
use std::os::unix::fs::{FileTypeExt, PermissionsExt};
#[cfg(unix)]
pub use std::os::unix::net::UnixStream;
#[cfg(unix)]
use std::os::unix::net::UnixListener;
#[cfg(windows)]
pub use uds_windows::UnixStream;
#[cfg(windows)]
use uds_windows::UnixListener;

pub fn prepare_directory(path: &Path) -> Result<()> {
    fs::create_dir_all(path)?;
    #[cfg(unix)]
    fs::set_permissions(path, fs::Permissions::from_mode(0o700))?;
    Ok(())
}

#[cfg(unix)]
pub fn create_transfer(path: &Path) -> Result<File> {
    Ok(OpenOptions::new().write(true).create_new(true).open(path)?)
}

#[cfg(unix)]
pub struct ArrowMapping;

#[cfg(windows)]
pub struct ArrowMapping {
    handle: windows_sys::Win32::Foundation::HANDLE,
    view: windows_sys::Win32::System::Memory::MEMORY_MAPPED_VIEW_ADDRESS,
    size: usize,
}

// Windows section handles and views are process-wide. Ownership transfers
// between threads, and the writer finishes before publishing the mapping.
#[cfg(windows)]
unsafe impl Send for ArrowMapping {}

#[cfg(windows)]
impl ArrowMapping {
    pub fn new(name: &str, size: usize) -> Result<Self> {
        use windows_sys::Win32::Foundation::{CloseHandle, GetLastError, ERROR_ALREADY_EXISTS, INVALID_HANDLE_VALUE};
        use windows_sys::Win32::System::Memory::{CreateFileMappingW, FILE_MAP_WRITE, MapViewOfFile, PAGE_READWRITE};
        ensure!((1..=128 << 20).contains(&size), "Invalid Arrow mapping capacity");
        let wide: Vec<u16> = name.encode_utf16().chain(Some(0)).collect();
        // The section is pagefile-backed and initially private to the current
        // Windows session. It has no temporary filesystem entry.
        let handle = unsafe { CreateFileMappingW(INVALID_HANDLE_VALUE, std::ptr::null(),
            PAGE_READWRITE, 0, size as u32, wide.as_ptr()) };
        if handle.is_null() { return Err(std::io::Error::last_os_error().into()); }
        if unsafe { GetLastError() } == ERROR_ALREADY_EXISTS {
            unsafe { CloseHandle(handle); }
            anyhow::bail!("Arrow mapping name already exists");
        }
        let view = unsafe { MapViewOfFile(handle, FILE_MAP_WRITE, 0, 0, size) };
        if view.Value.is_null() {
            let error = std::io::Error::last_os_error();
            unsafe { CloseHandle(handle); }
            return Err(error.into());
        }
        Ok(Self { handle, view, size })
    }

    pub fn buffer(&mut self) -> &mut [u8] {
        // The view owns the section and no reader receives its name until the
        // Arrow writer is finished. Only this mutable borrow writes to it.
        unsafe { std::slice::from_raw_parts_mut(self.view.Value.cast::<u8>(), self.size) }
    }
}

#[cfg(windows)]
impl Drop for ArrowMapping {
    fn drop(&mut self) {
        use windows_sys::Win32::Foundation::CloseHandle;
        use windows_sys::Win32::System::Memory::UnmapViewOfFile;
        unsafe { UnmapViewOfFile(self.view); CloseHandle(self.handle); }
    }
}

pub fn bind(path: &Path) -> Result<UnixListener> {
    #[cfg(unix)]
    if path.exists() {
        ensure!(fs::symlink_metadata(path)?.file_type().is_socket()
            && UnixStream::connect(path).is_err(), "Socket is already in use");
        fs::remove_file(path)?;
    }
    // Windows launchers allocate a unique private runtime directory for each
    // instance, so no stale socket file needs to be removed.
    #[cfg(windows)]
    ensure!(!path.exists(), "Socket path already exists");
    let listener = UnixListener::bind(path)?;
    #[cfg(unix)]
    fs::set_permissions(path, fs::Permissions::from_mode(0o600))?;
    Ok(listener)
}
