// SPDX-License-Identifier: Apache-2.0
use bytes::Bytes;
use http::{Request, Version};
mod decoder;
use decoder::Decoder;

async fn read_body(
    mut body: h2::RecvStream,
    buffers: &mut [&mut [u8]],
    hits: &mut [u8],
    widths: &[usize],
) -> Option<()> {
    let mut decoder = Decoder::new(widths);
    while let Some(data) = body.data().await {
        let data = data.ok()?;
        decoder.feed(&data, buffers, hits).ok()?;
        body.flow_control().release_capacity(data.len()).ok()?;
    }
    decoder.finish().ok()?;
    let trailers = body.trailers().await.ok()??;
    (trailers.get("grpc-status")? == "0").then_some(())
}

use std::{
    ffi::{c_char, CStr},
    panic::{catch_unwind, AssertUnwindSafe},
    slice,
    time::Duration,
};

struct Reader {
    runtime: tokio::runtime::Runtime,
    client: h2::client::SendRequest<Bytes>,
    uri: String,
    authority: http::uri::Authority,
}

#[no_mangle]
unsafe extern "C" fn native_read_open(
    address: *const c_char,
    window: u32,
    frame: u32,
    timeout_ms: u64,
) -> *mut Reader {
    if address.is_null() {
        return std::ptr::null_mut();
    }
    catch_unwind(|| {
        let address = unsafe { CStr::from_ptr(address) }.to_str().ok()?;
        let authority = address.parse::<http::uri::Authority>().ok()?;
        authority.port_u16()?;
        let uri = format!(
            "http://{authority}/temporalstore.v1.TemporalStoreService/BatchReadStringChunks"
        );
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .ok()?;
        let client = runtime.block_on(async {
            tokio::time::timeout(Duration::from_millis(timeout_ms.min(2000)), async {
                let stream = tokio::net::TcpStream::connect(address).await.ok()?;
                stream.set_nodelay(true).ok()?;
                let (client, connection) = h2::client::Builder::new()
                    .initial_window_size(window)
                    .initial_connection_window_size(window)
                    .max_frame_size(frame)
                    .handshake(stream)
                    .await
                    .ok()?;
                tokio::spawn(connection);
                Some(client)
            })
            .await
            .ok()
            .flatten()
        })?;
        Some(Box::into_raw(Box::new(Reader {
            runtime,
            client,
            uri,
            authority,
        })))
    })
    .ok()
    .flatten()
    .unwrap_or(std::ptr::null_mut())
}

#[no_mangle]
unsafe extern "C" fn native_read_close(reader: *mut Reader) {
    if !reader.is_null() {
        unsafe { drop(Box::from_raw(reader)) };
    }
}

#[repr(C)]
struct Output {
    address: *mut u8,
    length: usize,
}

// The caller owns all buffers until this synchronous call returns. Destination
// spans are disjoint, and calls and close are serialized per reader.
#[no_mangle]
unsafe extern "C" fn native_read_grouped(
    reader: *mut Reader,
    source: *const u8,
    length: usize,
    outputs: *const Output,
    count: usize,
    timeout_ms: u64,
    hit_bytes: *mut u8,
    widths: *const usize,
    rows: usize,
) -> i32 {
    if reader.is_null()
        || source.is_null()
        || outputs.is_null()
        || hit_bytes.is_null()
        || widths.is_null()
    {
        return 0;
    }
    let Ok(wire_length) = u32::try_from(length) else {
        return 0;
    };
    catch_unwind(AssertUnwindSafe(|| {
        let reader = unsafe { &mut *reader };
        let source = unsafe { slice::from_raw_parts(source, length) };
        let outputs = unsafe { slice::from_raw_parts(outputs, count) };
        let widths = unsafe { slice::from_raw_parts(widths, rows) };
        if widths
            .iter()
            .try_fold(0usize, |sum, width| sum.checked_add(*width))
            != Some(count)
        {
            return 0;
        }
        let mut buffers: Vec<&mut [u8]> = outputs
            .iter()
            .map(|output| {
                if output.length == 0 {
                    &mut []
                } else {
                    unsafe { slice::from_raw_parts_mut(output.address, output.length) }
                }
            })
            .collect();
        let mut hits = vec![0; count];
        let mut framed = Vec::with_capacity(length + 5);
        framed.push(0);
        framed.extend_from_slice(&wire_length.to_be_bytes());
        framed.extend_from_slice(source);
        let outcome = reader.runtime.block_on(async {
            tokio::time::timeout(Duration::from_millis(timeout_ms), async {
                let request = Request::post(&reader.uri)
                    .version(Version::HTTP_2)
                    .header("content-type", "application/grpc")
                    .header("te", "trailers")
                    .body(())
                    .unwrap();
                let mut client = reader.client.clone().ready().await.ok()?;
                let (reply, mut send) = client.send_request(request, false).ok()?;
                send.send_data(framed.into(), true).ok()?;
                let reply = reply.await.ok()?;
                if reply.status() != 200 {
                    return None;
                }
                read_body(reply.into_body(), &mut buffers, &mut hits, widths).await
            })
            .await
            .ok()
            .flatten()
        });
        if outcome.is_none() {
            return 0;
        }
        unsafe { slice::from_raw_parts_mut(hit_bytes, count) }.copy_from_slice(&hits);
        1
    }))
    .unwrap_or(0)
}

// The caller pins both buffers and serializes calls and close for this reader.
#[no_mangle]
unsafe extern "C" fn native_read_lookup(
    reader: *mut Reader,
    checked: bool,
    source: *const u8,
    length: usize,
    output: *mut u8,
    capacity: usize,
    timeout_ms: u64,
) -> usize {
    if reader.is_null() || source.is_null() || output.is_null() {
        return 0;
    }
    let Ok(wire_length) = u32::try_from(length) else {
        return 0;
    };
    catch_unwind(AssertUnwindSafe(|| {
        let reader = unsafe { &mut *reader };
        let source = unsafe { slice::from_raw_parts(source, length) };
        let output = unsafe { slice::from_raw_parts_mut(output, capacity) };
        let mut framed = Vec::with_capacity(length + 5);
        framed.push(0);
        framed.extend_from_slice(&wire_length.to_be_bytes());
        framed.extend_from_slice(source);
        let method = if checked {
            "BatchExecuteChecked"
        } else {
            "BatchExecute"
        };
        reader.runtime.block_on(async {
            tokio::time::timeout(Duration::from_millis(timeout_ms), async {
                let uri = format!(
                    "http://{}/temporalstore.v1.TemporalStoreService/{method}",
                    reader.authority
                );
                let request = Request::post(uri)
                    .version(Version::HTTP_2)
                    .header("content-type", "application/grpc")
                    .header("te", "trailers")
                    .header("grpc-timeout", format!("{timeout_ms}m"))
                    .body(())
                    .ok()?;
                let mut client = reader.client.clone().ready().await.ok()?;
                let (reply, mut send) = client.send_request(request, false).ok()?;
                send.send_data(framed.into(), true).ok()?;
                let reply = reply.await.ok()?;
                if reply.status() != 200 {
                    return None;
                }
                let mut body = reply.into_body();
                let mut used = 0;
                while let Some(data) = body.data().await {
                    let data = data.ok()?;
                    let end = used + data.len();
                    output.get_mut(used..end)?.copy_from_slice(&data);
                    used = end;
                    body.flow_control().release_capacity(data.len()).ok()?;
                }
                let trailers = body.trailers().await.ok()??;
                if trailers.get("grpc-status")? != "0" || used < 5 || output[0] != 0 {
                    return None;
                }
                let len = u32::from_be_bytes(output[1..5].try_into().ok()?) as usize;
                (len == used - 5).then_some(used)
            })
            .await
            .ok()
            .flatten()
            .unwrap_or(0)
        })
    }))
    .unwrap_or(0)
}
