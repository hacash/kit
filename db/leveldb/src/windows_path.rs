use std::os::windows::ffi::OsStrExt;
use std::path::Path;
use std::ptr;

use sys::Ret;
use windows_sys::Win32::Globalization::{
    MultiByteToWideChar, WideCharToMultiByte, CP_ACP, CP_OEMCP,
};
use windows_sys::Win32::Storage::FileSystem::AreFileApisANSI;

pub(super) fn encode(path: &Path) -> Ret<Vec<u8>> {
    // LevelDB 1.23 uses narrow Windows file APIs. Match their process-wide
    // encoding and reject lossy conversions before handing them the path.
    let code_page = if unsafe { AreFileApisANSI() } != 0 {
        CP_ACP
    } else {
        CP_OEMCP
    };
    let wide: Vec<u16> = path.as_os_str().encode_wide().collect();
    encode_wide(&wide, code_page).ok_or_else(|| {
        sys::errc(
            sys::codes::STORAGE_READ_FAILED,
            format!(
                "LevelDB path {} is not representable in the Windows file API code page",
                path.display()
            ),
        )
    })
}

fn encode_wide(wide: &[u16], code_page: u32) -> Option<Vec<u8>> {
    let wide_len = i32::try_from(wide.len()).ok()?;
    // SAFETY: Each call gets the valid input slice. Output is either null
    // with zero length (size probe) or writable for the provided length.
    let convert = |output, length| unsafe {
        WideCharToMultiByte(
            code_page,
            0,
            wide.as_ptr(),
            wide_len,
            output,
            length,
            ptr::null(),
            ptr::null_mut(),
        )
    };
    let byte_len = convert(ptr::null_mut(), 0);
    if byte_len <= 0 {
        return None;
    }
    let mut bytes = vec![0u8; byte_len as usize];
    if convert(bytes.as_mut_ptr(), byte_len) != byte_len {
        return None;
    }

    // SAFETY: Both pointers are valid for the sizes passed to the decoder.
    let mut decoded = vec![0u16; wide.len()];
    let decoded_len = unsafe {
        MultiByteToWideChar(
            code_page,
            0,
            bytes.as_ptr(),
            byte_len,
            decoded.as_mut_ptr(),
            wide_len,
        )
    };
    (decoded_len == wide_len && decoded == wide).then_some(bytes)
}
