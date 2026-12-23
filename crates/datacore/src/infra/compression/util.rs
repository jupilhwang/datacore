// Compression utility helpers (safe Rust equivalents of C interop helpers).

pub fn cstring_to_string(cstr: u8) -> String {
    if cstr == 0 {
        String::new()
    } else {
        (cstr as char).to_string()
    }
}

pub fn isnulptr(ptr: u8) -> bool {
    ptr == 0
}
