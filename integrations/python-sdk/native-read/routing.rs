// SPDX-License-Identifier: Apache-2.0

const fn crc_table() -> [u64; 256] {
    let mut table = [0; 256];
    let mut index = 0;
    while index < table.len() {
        let mut crc = index as u64;
        let mut bit = 0;
        while bit < 8 {
            crc = (crc >> 1) ^ if crc & 1 == 0 { 0 } else { 0x95ac9329ac4bc9b5 };
            bit += 1;
        }
        table[index] = crc;
        index += 1;
    }
    table
}

static CRC_TABLE: [u64; 256] = crc_table();

/// Match the SDK's CRC-64 routing bucket for a UTF-8 key.
///
/// # Safety
/// For nonempty keys, `data` must point to `len` readable bytes for this call.
#[no_mangle]
unsafe extern "C" fn temporalstore_routing_bucket(data: *const u8, len: usize) -> u32 {
    if len == 0 {
        return 0;
    }
    let key = unsafe { std::slice::from_raw_parts(data, len) };
    let mut crc = 0_u64;
    for &byte in key {
        crc = CRC_TABLE[((crc ^ u64::from(byte)) & 255) as usize] ^ (crc >> 8);
    }
    (crc >> 34) as u32
}
