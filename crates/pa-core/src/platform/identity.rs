//! The stable file identity a disposable sidecar can certify against.
//!
//! Unix certificates use the inode pair directly. Windows has no stable
//! `std::fs` file id on the supported toolchain, so this module asks
//! `GetFileInformationByHandleEx(FileIdInfo)` for the volume serial and the
//! 128-bit file id. A filesystem that cannot supply one returns `None`; the
//! caller then keeps its cold path and writes no sidecar.

use std::fs::File;

/// One file's stable identity on the host volume.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FileIdentity {
    /// The volume serial the file id is scoped to.
    pub volume_serial_number: u64,
    /// The 128-bit `FILE_ID_INFO.file_id`.
    pub file_id: [u8; 16],
}

/// The stable identity of an open file, when the platform and filesystem
/// supply one. Unix callers keep using inode metadata and can ignore this.
#[must_use]
pub fn file_identity(file: &File) -> Option<FileIdentity> {
    #[cfg(windows)]
    {
        windows_file_identity(file)
    }
    #[cfg(not(windows))]
    {
        let _ = file;
        None
    }
}

/// The Windows change time as Unix `(seconds, nanoseconds)`. A write updates
/// it even when the caller restores the last-write timestamp, so an unchanged
/// mtime cannot make an in-place rewrite look cached. Other platforms use
/// their metadata change time directly.
#[must_use]
pub fn file_change_time(file: &File) -> Option<(i64, i64)> {
    #[cfg(windows)]
    {
        windows_file_change_time(file)
    }
    #[cfg(not(windows))]
    {
        let _ = file;
        None
    }
}

#[cfg(windows)]
fn windows_file_identity(file: &File) -> Option<FileIdentity> {
    use std::os::windows::io::AsRawHandle;

    #[repr(C)]
    struct FileIdInfo {
        volume_serial_number: u64,
        file_id: [u8; 16],
    }
    #[link(name = "kernel32")]
    extern "system" {
        fn GetFileInformationByHandleEx(
            file: *mut std::ffi::c_void,
            class: i32,
            info: *mut std::ffi::c_void,
            size: u32,
        ) -> i32;
    }
    const FILE_ID_INFO_CLASS: i32 = 18;
    let mut info = FileIdInfo {
        volume_serial_number: 0,
        file_id: [0; 16],
    };
    // SAFETY: the handle is live for `file`'s borrow, `info` is a correctly
    // sized `FILE_ID_INFO`, and the class's buffer contract is satisfied.
    let ok = unsafe {
        GetFileInformationByHandleEx(
            file.as_raw_handle(),
            FILE_ID_INFO_CLASS,
            (&raw mut info).cast(),
            std::mem::size_of::<FileIdInfo>() as u32,
        )
    };
    (ok != 0).then_some(FileIdentity {
        volume_serial_number: info.volume_serial_number,
        file_id: info.file_id,
    })
}

#[cfg(windows)]
fn windows_file_change_time(file: &File) -> Option<(i64, i64)> {
    use std::os::windows::io::AsRawHandle;

    #[repr(C)]
    struct FileBasicInfo {
        creation_time: i64,
        last_access_time: i64,
        last_write_time: i64,
        change_time: i64,
        file_attributes: u32,
    }
    #[link(name = "kernel32")]
    extern "system" {
        fn GetFileInformationByHandleEx(
            file: *mut std::ffi::c_void,
            class: i32,
            info: *mut std::ffi::c_void,
            size: u32,
        ) -> i32;
    }
    const FILE_BASIC_INFO_CLASS: i32 = 0;
    const WINDOWS_TO_UNIX_SECS: i64 = 11_644_473_600;
    let mut info = FileBasicInfo {
        creation_time: 0,
        last_access_time: 0,
        last_write_time: 0,
        change_time: 0,
        file_attributes: 0,
    };
    // SAFETY: the handle is live for `file`'s borrow, `info` is a correctly
    // sized `FILE_BASIC_INFO`, and the class's buffer contract is satisfied.
    let ok = unsafe {
        GetFileInformationByHandleEx(
            file.as_raw_handle(),
            FILE_BASIC_INFO_CLASS,
            (&raw mut info).cast(),
            std::mem::size_of::<FileBasicInfo>() as u32,
        )
    };
    (ok != 0).then(|| {
        (
            info.change_time / 10_000_000 - WINDOWS_TO_UNIX_SECS,
            (info.change_time % 10_000_000) * 100,
        )
    })
}
