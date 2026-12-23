// SPDX-License-Identifier: Apache-2.0
//! rwebtransport native addon: a WebTransport **client** for Node.js.
//!
//! This crate binds a native QUIC/HTTP-3/WebTransport client (Cloudflare quiche
//! with BoringSSL) to Node through neon (N-API). The public surface is
//! intentionally low-level and event-driven; the WHATWG `WebTransport` API is
//! layered on top in TypeScript. See the JS↔native contract below.
//!
//! ## JS-visible functions
//! * `connect(url, hashes[], insecure, origin|null, hdrNames[], hdrVals[], protocols[], onEvent) -> handle`
//! * `openStream(handle, bidi, requestId)`
//! * `writeStream(handle, streamId, bytes, requestId)`
//! * `finStream(handle, streamId)`
//! * `resetStream(handle, streamId, code)`
//! * `stopSending(handle, streamId, code)`
//! * `setPaused(handle, streamId, paused)`
//! * `sendDatagram(handle, bytes, requestId)`
//! * `maxDatagramSize(handle) -> number`
//! * `isReady(handle) -> boolean` / `isClosed(handle) -> boolean`
//! * `closeSession(handle, code, reasonBytes)`
//! * `shutdown(handle)`
//!
//! Events delivered to `onEvent(ev)` are plain objects `{ type, ... }`. See
//! `ev_to_js`.

mod boundary;
mod config;
mod driver;
mod parser_memory;
mod server;
mod session;
#[cfg(test)]
mod test_support;
mod tls;

use std::net::IpAddr;
use std::sync::atomic::Ordering;
use std::sync::mpsc::Sender;
use std::sync::{Arc, Mutex};

use neon::prelude::*;
use neon::types::buffer::TypedArray;

use config::ClientConfigParams;
use driver::{Command, DriverShared, EventSink};
use session::Ev;
use tls::CertVerification;

/// JS-facing session handle (a `JsBox`).
struct SessionHandle {
    tx: Mutex<Option<Sender<Command>>>,
    waker: Arc<mio::Waker>,
    shared: Arc<DriverShared>,
    thread: Mutex<Option<std::thread::JoinHandle<()>>>,
}

impl SessionHandle {
    fn send(&self, cmd: Command) {
        if let Ok(guard) = self.tx.lock() {
            if let Some(tx) = guard.as_ref() {
                let _ = tx.send(cmd);
                let _ = self.waker.wake();
            }
        }
    }
}

impl Finalize for SessionHandle {
    fn finalize<'a, C: Context<'a>>(self, _cx: &mut C) {
        // Tell the driver thread to stop, then JOIN it before returning. Finalize
        // runs while the Node environment is still valid, so the thread drops its
        // neon `Channel` and `Root` here rather than racing the environment's
        // teardown from a detached thread (which crashes the process on Windows).
        self.send(Command::Shutdown);
        if let Ok(mut guard) = self.thread.lock() {
            if let Some(handle) = guard.take() {
                let _ = handle.join();
            }
        }
    }
}

/// Decrement the in-flight batch counter once the JS thread has dequeued (or failed to schedule) a
/// batch, and WAKE the driver when this decrement crosses back below the cap. Back-pressure
/// ([`driver::MAX_INFLIGHT_BATCHES`]) is set on the driver thread but cleared here on the JS thread, so
/// without this wake the driver would keep withholding stream data (a completed stream's terminal
/// bytes stranded in quiche, its JS consumer hung) until some unrelated event happened to run another
/// driver iteration. `fetch_sub` returns the PREVIOUS value, so `== cap` is exactly the crossing.
fn release_inflight_batch(shared: &DriverShared, waker: &mio::Waker) {
    if shared.inflight.fetch_sub(1, Ordering::Relaxed) == driver::MAX_INFLIGHT_BATCHES {
        let _ = waker.wake();
    }
}

/// Bridges driver events onto the JS event loop.
struct NeonSink {
    channel: Channel,
    callback: Arc<Root<JsFunction>>,
    shared: Arc<DriverShared>,
    /// Wakes the driver thread when a dequeued batch clears back-pressure (see `release_inflight_batch`).
    waker: Arc<mio::Waker>,
}

impl EventSink for NeonSink {
    fn emit(&self, events: Vec<Ev>) {
        let cb = self.callback.clone();
        let shared = self.shared.clone();
        let waker = self.waker.clone();
        // Count this batch as in flight to the JS loop; the driver reads this to
        // back off from pulling more data out of quiche when JS falls behind.
        self.shared.inflight.fetch_add(1, Ordering::Relaxed);
        // `try_send`, not `send`: `send` panics if the callback cannot be
        // scheduled (for example while the Node environment is shutting down),
        // and that panic would unwind across the N-API C frame (undefined
        // behaviour that aborts the process on some platforms). Failing the emit
        // silently is the correct behaviour during teardown.
        let result = self.channel.try_send(move |mut cx| {
            // Dequeued by the JS loop: no longer contributing to queue depth. Wake
            // the driver if this cleared back-pressure so it re-drains withheld data.
            release_inflight_batch(&shared, &waker);
            boundary::deliver(&mut cx, |cx| {
                let f = cb.to_inner(cx);
                for ev in &events {
                    let obj = ev_to_js(cx, ev)?;
                    let this = cx.undefined();
                    let args = [obj.upcast::<JsValue>()];
                    f.call(cx, this, args)?;
                }
                Ok(())
            });
            Ok(())
        });
        if result.is_err() {
            // The callback will never run, so undo the in-flight increment here.
            release_inflight_batch(&self.shared, &self.waker);
        }
    }
}

struct ParsedUrl {
    host: String,
    port: u16,
    /// SNI / verification host (None for IP literals).
    sni: Option<String>,
    authority: String,
    path: String,
}

/// Parse a WebTransport URL WITHOUT resolving DNS (resolution is deferred to the
/// driver thread so it never blocks the JS event loop).
fn parse_url(url: &str) -> Result<ParsedUrl, String> {
    let parsed = url::Url::parse(url).map_err(|e| format!("invalid WebTransport URL: {e}"))?;
    if parsed.scheme() != "https"
        || parsed.fragment().is_some()
        || !parsed.username().is_empty()
        || parsed.password().is_some()
    {
        return Err("WebTransport URL must use HTTPS without credentials or a fragment".into());
    }
    let host = match parsed.host().ok_or("WebTransport URL has no host")? {
        url::Host::Domain(name) => name.to_string(),
        url::Host::Ipv4(ip) => ip.to_string(),
        url::Host::Ipv6(ip) => ip.to_string(),
    };
    let port = parsed.port_or_known_default().ok_or("invalid port")?;
    let authority = parsed[url::Position::BeforeHost..url::Position::AfterPort].to_string();
    let path = parsed[url::Position::BeforePath..url::Position::AfterQuery].to_string();
    let sni = host.parse::<IpAddr>().is_err().then(|| host.clone());
    Ok(ParsedUrl {
        host,
        port,
        sni,
        authority,
        path,
    })
}

/// Convert a JS number to a stream id. NaN / negative / non-finite values map to
/// `u64::MAX`, which matches no real stream, so a malformed call is ignored
/// instead of aliasing the CONNECT (session) stream id 0.
fn to_stream_id(v: f64) -> u64 {
    if v.is_finite() && v >= 0.0 {
        v as u64
    } else {
        u64::MAX
    }
}

/// Convert a JS number to a QUIC/WebTransport application code, clamped below the
/// 62-bit varint ceiling so quiche's varint encoder can never panic.
fn to_code(v: f64) -> u64 {
    if v.is_finite() && v >= 0.0 {
        (v as u64).min((1u64 << 62) - 1)
    } else {
        0
    }
}

/// Convert a JS number to a request id (NaN / non-finite → 0).
fn to_request_id(v: f64) -> u64 {
    if v.is_finite() && v >= 0.0 {
        v as u64
    } else {
        0
    }
}

fn connect<'cx>(cx: &mut FunctionContext<'cx>) -> JsResult<'cx, JsBox<SessionHandle>> {
    let url = cx.argument::<JsString>(0)?.value(cx);
    let hashes_arr = cx.argument::<JsArray>(1)?;
    let insecure = cx.argument::<JsBoolean>(2)?.value(cx);
    let origin = {
        let v = cx.argument::<JsValue>(3)?;
        if v.is_a::<JsString, _>(cx) {
            Some(v.downcast_or_throw::<JsString, _>(cx)?.value(cx))
        } else {
            None
        }
    };
    let names_arr = cx.argument::<JsArray>(4)?;
    let vals_arr = cx.argument::<JsArray>(5)?;
    let protocols_arr = cx.argument::<JsArray>(6)?;
    let callback = cx.argument::<JsFunction>(7)?;

    // Certificate hashes.
    let mut hashes: Vec<[u8; 32]> = Vec::new();
    let hlen = hashes_arr.len(cx);
    for i in 0..hlen {
        let elem = hashes_arr.get::<JsTypedArray<u8>, _, _>(cx, i)?;
        let slice = elem.as_slice(cx);
        if slice.len() == 32 {
            let mut h = [0u8; 32];
            h.copy_from_slice(slice);
            hashes.push(h);
        } else {
            return cx.throw_error("serverCertificateHashes entries must be 32 bytes (sha-256)");
        }
    }

    // Extra headers.
    let mut extra_headers: Vec<(String, String)> = Vec::new();
    let nlen = names_arr.len(cx).min(vals_arr.len(cx));
    for i in 0..nlen {
        let k = names_arr.get::<JsString, _, _>(cx, i)?.value(cx);
        let v = vals_arr.get::<JsString, _, _>(cx, i)?.value(cx);
        extra_headers.push((k, v));
    }

    // Offered WebTransport subprotocols.
    let mut protocols: Vec<String> = Vec::new();
    let plen = protocols_arr.len(cx);
    for i in 0..plen {
        protocols.push(protocols_arr.get::<JsString, _, _>(cx, i)?.value(cx));
    }

    let parsed = match parse_url(&url) {
        Ok(p) => p,
        Err(e) => return cx.throw_error(e),
    };

    let verify = if !hashes.is_empty() {
        CertVerification::Hashes(hashes)
    } else if insecure {
        CertVerification::Insecure
    } else {
        CertVerification::PkiDefault
    };

    let params = ClientConfigParams {
        expected_ip: parsed.host.parse().ok(),
        verify,
        ..ClientConfigParams::default()
    };

    // Event-loop plumbing (created here so the poll registry can back the waker
    // stored in the handle). DNS resolution, socket bind, TLS/QUIC config, and
    // the handshake all run on the driver thread; see `driver::SessionSetup`.
    let poll = match mio::Poll::new() {
        Ok(p) => p,
        Err(e) => return cx.throw_error(format!("mio poll: {e}")),
    };
    let waker = match mio::Waker::new(poll.registry(), driver::WAKE_TOKEN) {
        Ok(w) => Arc::new(w),
        Err(e) => return cx.throw_error(format!("mio waker: {e}")),
    };
    let (tx, rx) = std::sync::mpsc::channel::<Command>();
    let shared = Arc::new(DriverShared::default());

    let sink: Box<dyn EventSink> = Box::new(NeonSink {
        channel: cx.channel(),
        callback: Arc::new(callback.root(cx)),
        shared: shared.clone(),
        waker: waker.clone(),
    });

    let setup = driver::SessionSetup {
        host: parsed.host,
        port: parsed.port,
        sni: parsed.sni,
        authority: parsed.authority,
        path: parsed.path,
        origin,
        extra_headers,
        protocols,
        config: params,
    };

    // The handle exists before its thread does: creating it fails while the environment is being
    // stopped, and a thread started without one would never be told to end.
    let handle = cx.boxed(SessionHandle {
        tx: Mutex::new(Some(tx)),
        waker,
        shared: shared.clone(),
        thread: Mutex::new(None),
    });
    let spawned = std::thread::Builder::new()
        .name("rwt-driver".into())
        .spawn(move || {
            driver::run(setup, poll, rx, sink, shared);
        });
    match spawned {
        Ok(thread) => {
            if let Ok(mut slot) = handle.thread.lock() {
                *slot = Some(thread);
            }
            Ok(handle)
        }
        Err(e) => cx.throw_error(format!("failed to spawn driver thread: {e}")),
    }
}

fn open_stream<'cx>(cx: &mut FunctionContext<'cx>) -> JsResult<'cx, JsUndefined> {
    let handle = cx.argument::<JsBox<SessionHandle>>(0)?;
    let bidi = cx.argument::<JsBoolean>(1)?.value(cx);
    let request_id = to_request_id(cx.argument::<JsNumber>(2)?.value(cx));
    handle.send(Command::OpenStream { request_id, bidi });
    Ok(cx.undefined())
}

fn write_stream<'cx>(cx: &mut FunctionContext<'cx>) -> JsResult<'cx, JsUndefined> {
    let handle = cx.argument::<JsBox<SessionHandle>>(0)?;
    let id = to_stream_id(cx.argument::<JsNumber>(1)?.value(cx));
    let data = cx.argument::<JsTypedArray<u8>>(2)?.as_slice(cx).to_vec();
    let request_id = to_request_id(cx.argument::<JsNumber>(3)?.value(cx));
    handle.send(Command::Write {
        id,
        data,
        request_id,
    });
    Ok(cx.undefined())
}

fn fin_stream<'cx>(cx: &mut FunctionContext<'cx>) -> JsResult<'cx, JsUndefined> {
    let handle = cx.argument::<JsBox<SessionHandle>>(0)?;
    let id = to_stream_id(cx.argument::<JsNumber>(1)?.value(cx));
    handle.send(Command::Fin { id });
    Ok(cx.undefined())
}

fn reset_stream<'cx>(cx: &mut FunctionContext<'cx>) -> JsResult<'cx, JsUndefined> {
    let handle = cx.argument::<JsBox<SessionHandle>>(0)?;
    let id = to_stream_id(cx.argument::<JsNumber>(1)?.value(cx));
    let code = to_code(cx.argument::<JsNumber>(2)?.value(cx));
    handle.send(Command::ResetStream { id, code });
    Ok(cx.undefined())
}

fn stop_sending<'cx>(cx: &mut FunctionContext<'cx>) -> JsResult<'cx, JsUndefined> {
    let handle = cx.argument::<JsBox<SessionHandle>>(0)?;
    let id = to_stream_id(cx.argument::<JsNumber>(1)?.value(cx));
    let code = to_code(cx.argument::<JsNumber>(2)?.value(cx));
    handle.send(Command::StopSending { id, code });
    Ok(cx.undefined())
}

fn set_paused<'cx>(cx: &mut FunctionContext<'cx>) -> JsResult<'cx, JsUndefined> {
    let handle = cx.argument::<JsBox<SessionHandle>>(0)?;
    let id = to_stream_id(cx.argument::<JsNumber>(1)?.value(cx));
    let paused = cx.argument::<JsBoolean>(2)?.value(cx);
    handle.send(Command::SetPaused { id, paused });
    Ok(cx.undefined())
}

fn send_datagram<'cx>(cx: &mut FunctionContext<'cx>) -> JsResult<'cx, JsUndefined> {
    let handle = cx.argument::<JsBox<SessionHandle>>(0)?;
    let data = cx.argument::<JsTypedArray<u8>>(1)?.as_slice(cx).to_vec();
    let request_id = to_request_id(cx.argument::<JsNumber>(2)?.value(cx));
    handle.send(Command::SendDatagram { data, request_id });
    Ok(cx.undefined())
}

fn max_datagram_size<'cx>(cx: &mut FunctionContext<'cx>) -> JsResult<'cx, JsNumber> {
    let handle = cx.argument::<JsBox<SessionHandle>>(0)?;
    let n = handle.shared.max_datagram_size.load(Ordering::Relaxed);
    Ok(cx.number(n as f64))
}

fn is_ready<'cx>(cx: &mut FunctionContext<'cx>) -> JsResult<'cx, JsBoolean> {
    let handle = cx.argument::<JsBox<SessionHandle>>(0)?;
    Ok(cx.boolean(handle.shared.ready.load(Ordering::Relaxed)))
}

fn is_closed<'cx>(cx: &mut FunctionContext<'cx>) -> JsResult<'cx, JsBoolean> {
    let handle = cx.argument::<JsBox<SessionHandle>>(0)?;
    Ok(cx.boolean(handle.shared.closed.load(Ordering::Relaxed)))
}

fn close_session<'cx>(cx: &mut FunctionContext<'cx>) -> JsResult<'cx, JsUndefined> {
    let handle = cx.argument::<JsBox<SessionHandle>>(0)?;
    let code = to_code(cx.argument::<JsNumber>(1)?.value(cx)) as u32;
    let reason = cx.argument::<JsTypedArray<u8>>(2)?.as_slice(cx).to_vec();
    handle.send(Command::Close { code, reason });
    Ok(cx.undefined())
}

fn drain<'cx>(cx: &mut FunctionContext<'cx>) -> JsResult<'cx, JsUndefined> {
    let handle = cx.argument::<JsBox<SessionHandle>>(0)?;
    handle.send(Command::Drain);
    Ok(cx.undefined())
}

fn get_stats<'cx>(cx: &mut FunctionContext<'cx>) -> JsResult<'cx, JsUndefined> {
    let handle = cx.argument::<JsBox<SessionHandle>>(0)?;
    let request_id = to_request_id(cx.argument::<JsNumber>(1)?.value(cx));
    handle.send(Command::GetStats { request_id });
    Ok(cx.undefined())
}

fn export_keying_material<'cx>(cx: &mut FunctionContext<'cx>) -> JsResult<'cx, JsUndefined> {
    let handle = cx.argument::<JsBox<SessionHandle>>(0)?;
    let request_id = to_request_id(cx.argument::<JsNumber>(1)?.value(cx));
    let label = cx.argument::<JsTypedArray<u8>>(2)?.as_slice(cx).to_vec();
    let context = cx.argument::<JsTypedArray<u8>>(3)?.as_slice(cx).to_vec();
    let length = cx.argument::<JsNumber>(4)?.value(cx);
    if !length.is_finite() || length.fract() != 0.0 || !(1.0..=4096.0).contains(&length) {
        return cx.throw_range_error("outputLength must be an integer between 1 and 4096");
    }
    let length = length as u32;
    handle.send(Command::ExportKeyingMaterial {
        request_id,
        label,
        context,
        length,
    });
    Ok(cx.undefined())
}

fn shutdown<'cx>(cx: &mut FunctionContext<'cx>) -> JsResult<'cx, JsUndefined> {
    let handle = cx.argument::<JsBox<SessionHandle>>(0)?;
    handle.send(Command::Shutdown);
    Ok(cx.undefined())
}

use server::{ServerCommand, ServerEventSink, ServerMsg, ServerSetup};

/// JS-facing server handle (a `JsBox`).
struct ServerHandle {
    tx: Mutex<Option<Sender<ServerCommand>>>,
    waker: Arc<mio::Waker>,
    thread: Mutex<Option<std::thread::JoinHandle<()>>>,
}

impl ServerHandle {
    fn send(&self, cmd: ServerCommand) {
        if let Ok(guard) = self.tx.lock() {
            if let Some(tx) = guard.as_ref() {
                let _ = tx.send(cmd);
                let _ = self.waker.wake();
            }
        }
    }
}

impl Finalize for ServerHandle {
    fn finalize<'a, C: Context<'a>>(self, _cx: &mut C) {
        // Stop and JOIN the server thread before finalize returns, so it never
        // races the Node environment teardown from a detached thread. See
        // SessionHandle::finalize.
        self.send(ServerCommand::Shutdown);
        if let Ok(mut guard) = self.thread.lock() {
            if let Some(handle) = guard.take() {
                let _ = handle.join();
            }
        }
    }
}

struct NeonServerSink {
    channel: Channel,
    callback: Arc<Root<JsFunction>>,
    shared: Arc<DriverShared>,
    /// Wakes the server driver when a dequeued batch clears back-pressure (see `release_inflight_batch`).
    waker: Arc<mio::Waker>,
}

impl ServerEventSink for NeonServerSink {
    fn emit(&self, messages: Vec<ServerMsg>) {
        let cb = self.callback.clone();
        let shared = self.shared.clone();
        let waker = self.waker.clone();
        // Balance every emit (setup, teardown, and per-loop batches) so the
        // backpressure counter can never underflow and silently disable itself.
        self.shared.inflight.fetch_add(1, Ordering::Relaxed);
        // `try_send`, not `send`: see NeonSink::emit. `send` would panic across
        // the N-API boundary if the environment is shutting down.
        let result = self.channel.try_send(move |mut cx| {
            // Dequeued: decrement and, if this cleared back-pressure, wake the driver.
            release_inflight_batch(&shared, &waker);
            boundary::deliver(&mut cx, |cx| {
                let f = cb.to_inner(cx);
                for msg in &messages {
                    let obj = server_msg_to_js(cx, msg)?;
                    let this = cx.undefined();
                    let args = [obj.upcast::<JsValue>()];
                    f.call(cx, this, args)?;
                }
                Ok(())
            });
            Ok(())
        });
        if result.is_err() {
            release_inflight_batch(&self.shared, &self.waker);
        }
    }
}

fn server_listen<'cx>(cx: &mut FunctionContext<'cx>) -> JsResult<'cx, JsBox<ServerHandle>> {
    let cert_path = cx.argument::<JsString>(0)?.value(cx);
    let key_path = cx.argument::<JsString>(1)?.value(cx);
    let host = cx.argument::<JsString>(2)?.value(cx);
    let port = cx.argument::<JsNumber>(3)?.value(cx) as u16;
    let reuse_port = cx.argument::<JsBoolean>(4)?.value(cx);
    let supported_arr = cx.argument::<JsArray>(5)?;
    let origins_val = cx.argument::<JsValue>(6)?;
    let resp_names = cx.argument::<JsArray>(7)?;
    let resp_vals = cx.argument::<JsArray>(8)?;
    let callback = cx.argument::<JsFunction>(9)?;

    let mut supported_protocols: Vec<String> = Vec::new();
    let slen = supported_arr.len(cx);
    for i in 0..slen {
        supported_protocols.push(supported_arr.get::<JsString, _, _>(cx, i)?.value(cx));
    }

    // `allowedOrigins` is an array (allowlist) or null (allow any).
    let allowed_origins: Option<Vec<String>> = if origins_val.is_a::<JsArray, _>(cx) {
        let arr = origins_val.downcast_or_throw::<JsArray, _>(cx)?;
        let olen = arr.len(cx);
        let mut v = Vec::with_capacity(olen as usize);
        for i in 0..olen {
            v.push(arr.get::<JsString, _, _>(cx, i)?.value(cx));
        }
        Some(v)
    } else {
        None
    };

    let mut response_headers: Vec<(String, String)> = Vec::new();
    let rlen = resp_names.len(cx).min(resp_vals.len(cx));
    for i in 0..rlen {
        let k = resp_names.get::<JsString, _, _>(cx, i)?.value(cx);
        let v = resp_vals.get::<JsString, _, _>(cx, i)?.value(cx);
        response_headers.push((k, v));
    }

    let poll = match mio::Poll::new() {
        Ok(p) => p,
        Err(e) => return cx.throw_error(format!("mio poll: {e}")),
    };
    let waker = match mio::Waker::new(poll.registry(), driver::WAKE_TOKEN) {
        Ok(w) => Arc::new(w),
        Err(e) => return cx.throw_error(format!("mio waker: {e}")),
    };
    let (tx, rx) = std::sync::mpsc::channel::<ServerCommand>();
    let shared = Arc::new(DriverShared::default());

    let sink: Box<dyn ServerEventSink> = Box::new(NeonServerSink {
        channel: cx.channel(),
        callback: Arc::new(callback.root(cx)),
        shared: shared.clone(),
        waker: waker.clone(),
    });

    let setup = ServerSetup {
        host,
        port,
        cert_path,
        key_path,
        reuse_port,
        supported_protocols,
        allowed_origins,
        response_headers,
    };

    // The handle exists before its thread does: creating it fails while the environment is being
    // stopped, and a thread started without one would never be told to end.
    let handle = cx.boxed(ServerHandle {
        tx: Mutex::new(Some(tx)),
        waker,
        thread: Mutex::new(None),
    });
    let spawned = std::thread::Builder::new()
        .name("rwt-server".into())
        .spawn(move || {
            server::run(setup, poll, rx, sink, shared);
        });
    match spawned {
        Ok(thread) => {
            if let Ok(mut slot) = handle.thread.lock() {
                *slot = Some(thread);
            }
            Ok(handle)
        }
        Err(e) => cx.throw_error(format!("failed to spawn server thread: {e}")),
    }
}

fn server_open_stream<'cx>(cx: &mut FunctionContext<'cx>) -> JsResult<'cx, JsUndefined> {
    let handle = cx.argument::<JsBox<ServerHandle>>(0)?;
    let session = to_stream_id(cx.argument::<JsNumber>(1)?.value(cx));
    let bidi = cx.argument::<JsBoolean>(2)?.value(cx);
    let request_id = to_request_id(cx.argument::<JsNumber>(3)?.value(cx));
    handle.send(ServerCommand::OpenStream {
        session,
        request_id,
        bidi,
    });
    Ok(cx.undefined())
}

fn server_write<'cx>(cx: &mut FunctionContext<'cx>) -> JsResult<'cx, JsUndefined> {
    let handle = cx.argument::<JsBox<ServerHandle>>(0)?;
    let session = to_stream_id(cx.argument::<JsNumber>(1)?.value(cx));
    let id = to_stream_id(cx.argument::<JsNumber>(2)?.value(cx));
    let data = cx.argument::<JsTypedArray<u8>>(3)?.as_slice(cx).to_vec();
    let request_id = to_request_id(cx.argument::<JsNumber>(4)?.value(cx));
    handle.send(ServerCommand::Write {
        session,
        id,
        data,
        request_id,
    });
    Ok(cx.undefined())
}

fn server_fin<'cx>(cx: &mut FunctionContext<'cx>) -> JsResult<'cx, JsUndefined> {
    let handle = cx.argument::<JsBox<ServerHandle>>(0)?;
    let session = to_stream_id(cx.argument::<JsNumber>(1)?.value(cx));
    let id = to_stream_id(cx.argument::<JsNumber>(2)?.value(cx));
    handle.send(ServerCommand::Fin { session, id });
    Ok(cx.undefined())
}

fn server_reset<'cx>(cx: &mut FunctionContext<'cx>) -> JsResult<'cx, JsUndefined> {
    let handle = cx.argument::<JsBox<ServerHandle>>(0)?;
    let session = to_stream_id(cx.argument::<JsNumber>(1)?.value(cx));
    let id = to_stream_id(cx.argument::<JsNumber>(2)?.value(cx));
    let code = to_code(cx.argument::<JsNumber>(3)?.value(cx));
    handle.send(ServerCommand::ResetStream { session, id, code });
    Ok(cx.undefined())
}

fn server_stop_sending<'cx>(cx: &mut FunctionContext<'cx>) -> JsResult<'cx, JsUndefined> {
    let handle = cx.argument::<JsBox<ServerHandle>>(0)?;
    let session = to_stream_id(cx.argument::<JsNumber>(1)?.value(cx));
    let id = to_stream_id(cx.argument::<JsNumber>(2)?.value(cx));
    let code = to_code(cx.argument::<JsNumber>(3)?.value(cx));
    handle.send(ServerCommand::StopSending { session, id, code });
    Ok(cx.undefined())
}

fn server_set_paused<'cx>(cx: &mut FunctionContext<'cx>) -> JsResult<'cx, JsUndefined> {
    let handle = cx.argument::<JsBox<ServerHandle>>(0)?;
    let session = to_stream_id(cx.argument::<JsNumber>(1)?.value(cx));
    let id = to_stream_id(cx.argument::<JsNumber>(2)?.value(cx));
    let paused = cx.argument::<JsBoolean>(3)?.value(cx);
    handle.send(ServerCommand::SetPaused {
        session,
        id,
        paused,
    });
    Ok(cx.undefined())
}

fn server_send_datagram<'cx>(cx: &mut FunctionContext<'cx>) -> JsResult<'cx, JsUndefined> {
    let handle = cx.argument::<JsBox<ServerHandle>>(0)?;
    let session = to_stream_id(cx.argument::<JsNumber>(1)?.value(cx));
    let data = cx.argument::<JsTypedArray<u8>>(2)?.as_slice(cx).to_vec();
    let request_id = to_request_id(cx.argument::<JsNumber>(3)?.value(cx));
    handle.send(ServerCommand::SendDatagram {
        session,
        data,
        request_id,
    });
    Ok(cx.undefined())
}

fn server_close_session<'cx>(cx: &mut FunctionContext<'cx>) -> JsResult<'cx, JsUndefined> {
    let handle = cx.argument::<JsBox<ServerHandle>>(0)?;
    let session = to_stream_id(cx.argument::<JsNumber>(1)?.value(cx));
    let code = to_code(cx.argument::<JsNumber>(2)?.value(cx)) as u32;
    let reason = cx.argument::<JsTypedArray<u8>>(3)?.as_slice(cx).to_vec();
    handle.send(ServerCommand::CloseSession {
        session,
        code,
        reason,
    });
    Ok(cx.undefined())
}

fn server_drain<'cx>(cx: &mut FunctionContext<'cx>) -> JsResult<'cx, JsUndefined> {
    let handle = cx.argument::<JsBox<ServerHandle>>(0)?;
    let session = to_stream_id(cx.argument::<JsNumber>(1)?.value(cx));
    handle.send(ServerCommand::Drain { session });
    Ok(cx.undefined())
}

fn server_get_stats<'cx>(cx: &mut FunctionContext<'cx>) -> JsResult<'cx, JsUndefined> {
    let handle = cx.argument::<JsBox<ServerHandle>>(0)?;
    let session = to_stream_id(cx.argument::<JsNumber>(1)?.value(cx));
    let request_id = to_request_id(cx.argument::<JsNumber>(2)?.value(cx));
    handle.send(ServerCommand::GetStats {
        session,
        request_id,
    });
    Ok(cx.undefined())
}

fn server_export_keying_material<'cx>(cx: &mut FunctionContext<'cx>) -> JsResult<'cx, JsUndefined> {
    let handle = cx.argument::<JsBox<ServerHandle>>(0)?;
    let session = to_stream_id(cx.argument::<JsNumber>(1)?.value(cx));
    let request_id = to_request_id(cx.argument::<JsNumber>(2)?.value(cx));
    let label = cx.argument::<JsTypedArray<u8>>(3)?.as_slice(cx).to_vec();
    let context = cx.argument::<JsTypedArray<u8>>(4)?.as_slice(cx).to_vec();
    let length = cx.argument::<JsNumber>(5)?.value(cx);
    if !length.is_finite() || length.fract() != 0.0 || !(1.0..=4096.0).contains(&length) {
        return cx.throw_range_error("outputLength must be an integer between 1 and 4096");
    }
    let length = length as u32;
    handle.send(ServerCommand::ExportKeyingMaterial {
        session,
        request_id,
        label,
        context,
        length,
    });
    Ok(cx.undefined())
}

fn server_shutdown<'cx>(cx: &mut FunctionContext<'cx>) -> JsResult<'cx, JsUndefined> {
    let handle = cx.argument::<JsBox<ServerHandle>>(0)?;
    handle.send(ServerCommand::Shutdown);
    Ok(cx.undefined())
}

fn server_msg_to_js<'a>(cx: &mut TaskContext<'a>, msg: &ServerMsg) -> JsResult<'a, JsObject> {
    match msg {
        ServerMsg::Listening(port) => {
            let obj = cx.empty_object();
            set_str(cx, &obj, "type", "listening")?;
            set_num(cx, &obj, "port", *port as f64)?;
            Ok(obj)
        }
        ServerMsg::ServerError(m) => {
            let obj = cx.empty_object();
            set_str(cx, &obj, "type", "serverError")?;
            set_str(cx, &obj, "message", m)?;
            Ok(obj)
        }
        ServerMsg::ServerClosed => {
            let obj = cx.empty_object();
            set_str(cx, &obj, "type", "serverClosed")?;
            Ok(obj)
        }
        ServerMsg::Session(session, ev) => {
            let obj = ev_to_js(cx, ev)?;
            set_num(cx, &obj, "session", *session as f64)?;
            Ok(obj)
        }
    }
}

fn ev_to_js<'a>(cx: &mut TaskContext<'a>, ev: &Ev) -> JsResult<'a, JsObject> {
    let obj = cx.empty_object();
    match ev {
        Ev::Ready { protocol, headers } => {
            set_str(cx, &obj, "type", "ready")?;
            match protocol {
                Some(p) => set_str(cx, &obj, "protocol", p)?,
                None => {
                    let n = cx.null();
                    obj.set(cx, "protocol", n)?;
                }
            }
            // Ordered [name, value] pairs so the TS layer can build a Headers
            // without collapsing duplicate header names.
            let arr = cx.empty_array();
            for (i, (k, v)) in headers.iter().enumerate() {
                let pair = cx.empty_array();
                let kn = cx.string(k);
                let vn = cx.string(v);
                pair.set(cx, 0, kn)?;
                pair.set(cx, 1, vn)?;
                arr.set(cx, i as u32, pair)?;
            }
            obj.set(cx, "responseHeaders", arr)?;
        }
        Ev::Draining => {
            set_str(cx, &obj, "type", "draining")?;
        }
        Ev::Stats {
            request_id,
            bytes_sent,
            bytes_received,
            packets_sent,
            packets_received,
            packets_lost,
            smoothed_rtt_ms,
            rtt_variation_ms,
            min_rtt_ms,
        } => {
            set_str(cx, &obj, "type", "stats")?;
            set_num(cx, &obj, "requestId", *request_id as f64)?;
            set_num(cx, &obj, "bytesSent", *bytes_sent as f64)?;
            set_num(cx, &obj, "bytesReceived", *bytes_received as f64)?;
            set_num(cx, &obj, "packetsSent", *packets_sent as f64)?;
            set_num(cx, &obj, "packetsReceived", *packets_received as f64)?;
            set_num(cx, &obj, "packetsLost", *packets_lost as f64)?;
            set_num(cx, &obj, "smoothedRtt", *smoothed_rtt_ms)?;
            set_num(cx, &obj, "rttVariation", *rtt_variation_ms)?;
            set_num(cx, &obj, "minRtt", *min_rtt_ms)?;
        }
        Ev::ServerReady {
            authority,
            path,
            origin,
            headers,
            requested_protocols,
            protocol,
            remote_addr,
            remote_port,
        } => {
            set_str(cx, &obj, "type", "serverReady")?;
            set_str(cx, &obj, "authority", authority)?;
            set_str(cx, &obj, "path", path)?;
            match origin {
                Some(o) => set_str(cx, &obj, "origin", o)?,
                None => {
                    let n = cx.null();
                    obj.set(cx, "origin", n)?;
                }
            }
            let hobj = cx.empty_object();
            for (k, v) in headers {
                set_str(cx, &hobj, k, v)?;
            }
            obj.set(cx, "headers", hobj)?;
            let parr = cx.empty_array();
            for (i, p) in requested_protocols.iter().enumerate() {
                let s = cx.string(p);
                parr.set(cx, i as u32, s)?;
            }
            obj.set(cx, "requestedProtocols", parr)?;
            match protocol {
                Some(p) => set_str(cx, &obj, "protocol", p)?,
                None => {
                    let n = cx.null();
                    obj.set(cx, "protocol", n)?;
                }
            }
            set_str(cx, &obj, "remoteAddress", remote_addr)?;
            set_num(cx, &obj, "remotePort", *remote_port as f64)?;
        }
        Ev::Closed {
            code,
            reason,
            remote,
        } => {
            set_str(cx, &obj, "type", "closed")?;
            set_num(cx, &obj, "code", *code as f64)?;
            set_buf(cx, &obj, "reason", reason)?;
            set_bool(cx, &obj, "remote", *remote)?;
        }
        Ev::Error(msg) => {
            set_str(cx, &obj, "type", "error")?;
            set_str(cx, &obj, "message", msg)?;
        }
        Ev::Datagram(data) => {
            set_str(cx, &obj, "type", "datagram")?;
            set_buf(cx, &obj, "data", data)?;
        }
        Ev::DatagramSize(size) => {
            set_str(cx, &obj, "type", "datagramSize")?;
            set_num(cx, &obj, "size", *size as f64)?;
        }
        Ev::IncomingStream { id, bidi } => {
            set_str(cx, &obj, "type", "stream")?;
            set_num(cx, &obj, "streamId", *id as f64)?;
            set_bool(cx, &obj, "bidi", *bidi)?;
        }
        Ev::StreamData { id, data } => {
            set_str(cx, &obj, "type", "streamData")?;
            set_num(cx, &obj, "streamId", *id as f64)?;
            set_buf(cx, &obj, "data", data)?;
        }
        Ev::StreamFinished { id } => {
            set_str(cx, &obj, "type", "streamFin")?;
            set_num(cx, &obj, "streamId", *id as f64)?;
        }
        Ev::StreamReset { id, code } => {
            set_str(cx, &obj, "type", "streamReset")?;
            set_num(cx, &obj, "streamId", *id as f64)?;
            set_num(cx, &obj, "code", *code as f64)?;
        }
        Ev::StreamStopSending { id, code } => {
            set_str(cx, &obj, "type", "streamStopSending")?;
            set_num(cx, &obj, "streamId", *id as f64)?;
            set_num(cx, &obj, "code", *code as f64)?;
        }
        Ev::StreamOpened { request_id, id } => {
            set_str(cx, &obj, "type", "streamOpened")?;
            set_num(cx, &obj, "requestId", *request_id as f64)?;
            set_num(cx, &obj, "streamId", *id as f64)?;
        }
        Ev::WriteAck {
            request_id,
            accepted,
        } => {
            set_str(cx, &obj, "type", "writeAck")?;
            set_num(cx, &obj, "requestId", *request_id as f64)?;
            set_bool(cx, &obj, "accepted", *accepted)?;
        }
        Ev::DatagramAck { request_id, sent } => {
            set_str(cx, &obj, "type", "datagramAck")?;
            set_num(cx, &obj, "requestId", *request_id as f64)?;
            set_bool(cx, &obj, "sent", *sent)?;
        }
        Ev::KeyingMaterial { request_id, data } => {
            set_str(cx, &obj, "type", "keyingMaterial")?;
            set_num(cx, &obj, "requestId", *request_id as f64)?;
            match data {
                Some(bytes) => {
                    set_bool(cx, &obj, "ok", true)?;
                    set_buf(cx, &obj, "data", bytes)?;
                }
                None => {
                    set_bool(cx, &obj, "ok", false)?;
                }
            }
        }
    }
    Ok(obj)
}

fn set_str<'a>(
    cx: &mut TaskContext<'a>,
    obj: &Handle<'a, JsObject>,
    key: &str,
    val: &str,
) -> NeonResult<()> {
    let v = cx.string(val);
    obj.set(cx, key, v)?;
    Ok(())
}

fn set_num<'a>(
    cx: &mut TaskContext<'a>,
    obj: &Handle<'a, JsObject>,
    key: &str,
    val: f64,
) -> NeonResult<()> {
    let v = cx.number(val);
    obj.set(cx, key, v)?;
    Ok(())
}

fn set_bool<'a>(
    cx: &mut TaskContext<'a>,
    obj: &Handle<'a, JsObject>,
    key: &str,
    val: bool,
) -> NeonResult<()> {
    let v = cx.boolean(val);
    obj.set(cx, key, v)?;
    Ok(())
}

fn set_buf<'a>(
    cx: &mut TaskContext<'a>,
    obj: &Handle<'a, JsObject>,
    key: &str,
    val: &[u8],
) -> NeonResult<()> {
    let v = JsBuffer::from_slice(cx, val)?;
    obj.set(cx, key, v)?;
    Ok(())
}

#[neon::main]
fn main(mut cx: ModuleContext) -> NeonResult<()> {
    cx.export_function("connect", |cx| boundary::guard(cx, connect))?;
    cx.export_function("openStream", |cx| boundary::guard(cx, open_stream))?;
    cx.export_function("writeStream", |cx| boundary::guard(cx, write_stream))?;
    cx.export_function("finStream", |cx| boundary::guard(cx, fin_stream))?;
    cx.export_function("resetStream", |cx| boundary::guard(cx, reset_stream))?;
    cx.export_function("stopSending", |cx| boundary::guard(cx, stop_sending))?;
    cx.export_function("setPaused", |cx| boundary::guard(cx, set_paused))?;
    cx.export_function("sendDatagram", |cx| boundary::guard(cx, send_datagram))?;
    cx.export_function("maxDatagramSize", |cx| {
        boundary::guard(cx, max_datagram_size)
    })?;
    cx.export_function("isReady", |cx| boundary::guard(cx, is_ready))?;
    cx.export_function("isClosed", |cx| boundary::guard(cx, is_closed))?;
    cx.export_function("closeSession", |cx| boundary::guard(cx, close_session))?;
    cx.export_function("drain", |cx| boundary::guard(cx, drain))?;
    cx.export_function("getStats", |cx| boundary::guard(cx, get_stats))?;
    cx.export_function("exportKeyingMaterial", |cx| {
        boundary::guard(cx, export_keying_material)
    })?;
    cx.export_function("shutdown", |cx| boundary::guard(cx, shutdown))?;

    // Server surface.
    cx.export_function("serverListen", |cx| boundary::guard(cx, server_listen))?;
    cx.export_function("serverOpenStream", |cx| {
        boundary::guard(cx, server_open_stream)
    })?;
    cx.export_function("serverWrite", |cx| boundary::guard(cx, server_write))?;
    cx.export_function("serverFin", |cx| boundary::guard(cx, server_fin))?;
    cx.export_function("serverReset", |cx| boundary::guard(cx, server_reset))?;
    cx.export_function("serverStopSending", |cx| {
        boundary::guard(cx, server_stop_sending)
    })?;
    cx.export_function("serverSetPaused", |cx| {
        boundary::guard(cx, server_set_paused)
    })?;
    cx.export_function("serverSendDatagram", |cx| {
        boundary::guard(cx, server_send_datagram)
    })?;
    cx.export_function("serverCloseSession", |cx| {
        boundary::guard(cx, server_close_session)
    })?;
    cx.export_function("serverDrain", |cx| boundary::guard(cx, server_drain))?;
    cx.export_function("serverGetStats", |cx| boundary::guard(cx, server_get_stats))?;
    cx.export_function("serverExportKeyingMaterial", |cx| {
        boundary::guard(cx, server_export_keying_material)
    })?;
    cx.export_function("serverShutdown", |cx| boundary::guard(cx, server_shutdown))?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn shared_with_inflight(n: i64) -> Arc<DriverShared> {
        let shared = Arc::new(DriverShared::default());
        shared.inflight.store(n, Ordering::Relaxed);
        shared
    }

    /// Whether the driver's waker fired: poll with a zero timeout and look for `WAKE_TOKEN`.
    fn waker_fired(poll: &mut mio::Poll) -> bool {
        let mut events = mio::Events::with_capacity(4);
        poll.poll(&mut events, Some(std::time::Duration::from_millis(0)))
            .expect("poll");
        events.iter().any(|e| e.token() == driver::WAKE_TOKEN)
    }

    // Back-pressure is set on the driver thread but cleared here on the JS thread, so releasing a batch
    // must wake the driver EXACTLY when the decrement crosses back below the cap: not while still at or
    // above it (still back-pressured), and not when already below it (a spurious wake). Getting this
    // wrong is the stranded-terminal-frame hang.
    #[test]
    fn urls_are_canonicalized_without_credentials_or_fragments() {
        let parsed = super::parse_url("https://example.com:8443?query=1").unwrap();
        assert_eq!(parsed.host, "example.com");
        assert_eq!(parsed.port, 8443);
        assert_eq!(parsed.path, "/?query=1");
        let parsed = super::parse_url("https://[::1]:8443/a?b=2").unwrap();
        assert_eq!(parsed.host, "::1");
        assert_eq!(parsed.authority, "[::1]:8443");
        assert_eq!(parsed.path, "/a?b=2");
        assert!(parsed.sni.is_none());
        for url in [
            "http://example.com/",
            "https://user:password@example.com/",
            "https://example.com/#",
            "https://[::1]garbage/",
        ] {
            assert!(super::parse_url(url).is_err());
        }
    }

    #[test]
    fn release_wakes_only_when_the_decrement_clears_backpressure() {
        let mut poll = mio::Poll::new().expect("poll");
        let waker = mio::Waker::new(poll.registry(), driver::WAKE_TOKEN).expect("waker");

        // Already below the cap: not back-pressured, so no wake.
        release_inflight_batch(
            &shared_with_inflight(driver::MAX_INFLIGHT_BATCHES - 1),
            &waker,
        );
        assert!(
            !waker_fired(&mut poll),
            "no wake when already below the cap"
        );

        // Still at/above the cap after the decrement: still back-pressured, so no wake.
        release_inflight_batch(
            &shared_with_inflight(driver::MAX_INFLIGHT_BATCHES + 1),
            &waker,
        );
        assert!(
            !waker_fired(&mut poll),
            "no wake while still at or above the cap"
        );

        // Exactly at the cap: the decrement crosses below it, clearing back-pressure -> wake.
        release_inflight_batch(&shared_with_inflight(driver::MAX_INFLIGHT_BATCHES), &waker);
        assert!(
            waker_fired(&mut poll),
            "wake exactly when back-pressure clears"
        );
    }
}
