#include "ipc_internal.hpp"

#if defined(__EMSCRIPTEN__)

#include "keel/atomic.h"
#include "keel/sync.h"

#include <emscripten/emscripten.h>

namespace keel::ipc {

namespace {

struct WasmWorkerChannel : IpcChannel::Impl {
    ChannelOptions opts{};
    Atomic<bool> closed{false};
    i32 handle_id = 0;
    bool is_worker_scope = false;
    Mutex rx_mutex{};
    WakeCallback on_wake = nullptr;
    void* wake_user_data = nullptr;
    FrameStreamDecoder decoder;

    WasmWorkerChannel(
        const detail::ChannelOps* o,
        Allocator* a,
        const ChannelOptions& co,
        i32 hid,
        bool worker_scope
    ) noexcept
        : IpcChannel::Impl(o, a),
          opts(co),
          handle_id(hid),
          is_worker_scope(worker_scope),
          decoder(co.max_payload_bytes, co.magic, a) {}
};

extern "C" {

EMSCRIPTEN_KEEPALIVE void keel_ipc_wasm_on_message(WasmWorkerChannel* ch, const u8* data, u32 len) {
    if (!ch || ch->closed.load(MemoryOrder::Acquire) || !data || len == 0u) return;
    WakeCallback wake_fn = nullptr;
    void* wake_ud = nullptr;
    {
        LockGuard<Mutex> guard(ch->rx_mutex);
        keel::discard(ch->decoder.feed(ByteRef(data, as<usize>(len))));
        wake_fn = ch->on_wake;
        wake_ud = ch->wake_user_data;
    }
    if (wake_fn) {
        wake_fn(wake_ud);
    }
}

} // extern "C"

EM_JS(i32, keel_ipc_wasm_spawn_worker, (const char* url_ptr, u32 url_len, void* ch_ptr), {
    if (typeof Worker === 'undefined') return -1;
    const url = UTF8ToString(url_ptr, url_len);
    const w = new Worker(url);
    if (!globalThis.__keelIpcWorkers) {
        globalThis.__keelIpcWorkers = new Map();
        globalThis.__keelIpcNextId = 1;
    }
    const id = globalThis.__keelIpcNextId++;
    w.onmessage = function(ev) {
        if (!(ev.data instanceof ArrayBuffer)) return;
        const view = new Uint8Array(ev.data);
        const ptr = _malloc(view.byteLength);
        if (!ptr) return;
        HEAPU8.set(view, ptr);
        _keel_ipc_wasm_on_message(ch_ptr, ptr, view.byteLength);
        _free(ptr);
    };
    let sabView = null;
    if (typeof SharedArrayBuffer !== 'undefined' && globalThis.crossOriginIsolated) {
        const sab = new SharedArrayBuffer(4);
        sabView = new Int32Array(sab);
        w.postMessage({ __keelIpcSab: sab });
    }
    let tokenUrl = null;
    if (typeof Blob !== 'undefined' && typeof URL !== 'undefined' && typeof URL.createObjectURL === 'function') {
        tokenUrl = URL.createObjectURL(new Blob(['1'], { type: 'text/plain' }));
        w.postMessage({ __keelIpcToken: tokenUrl });
    }
    globalThis.__keelIpcWorkers.set(id, { worker: w, sabView: sabView, tokenUrl: tokenUrl });
    return id;
});

EM_JS(void, keel_ipc_wasm_bind_scope, (void* ch_ptr), {
    self.__keelIpcSabView = null;
    self.__keelIpcToken = null;
    self.onmessage = function(ev) {
        const d = ev.data;
        if (d && !(d instanceof ArrayBuffer) && typeof d === 'object') {
            if (d.__keelIpcSab) {
                self.__keelIpcSabView = new Int32Array(d.__keelIpcSab);
                return;
            }
            if (d.__keelIpcClearSab) {
                if (self.__keelIpcSabView && typeof Atomics !== 'undefined') {
                    Atomics.store(self.__keelIpcSabView, 0, 0);
                }
                return;
            }
            if (typeof d.__keelIpcToken === 'string') {
                self.__keelIpcToken = d.__keelIpcToken;
                return;
            }
            return;
        }
        if (!(d instanceof ArrayBuffer)) return;
        const view = new Uint8Array(d);
        const ptr = _malloc(view.byteLength);
        if (!ptr) return;
        HEAPU8.set(view, ptr);
        _keel_ipc_wasm_on_message(ch_ptr, ptr, view.byteLength);
        _free(ptr);
    };
});

EM_JS(void, keel_ipc_wasm_post, (i32 handle_id, i32 is_scope, const u8* ptr, u32 len), {
    const copy = new Uint8Array(len);
    copy.set(HEAPU8.subarray(ptr, ptr + len));
    if (is_scope) {
        self.postMessage(copy.buffer, [copy.buffer]);
    } else if (globalThis.__keelIpcWorkers) {
        const entry = globalThis.__keelIpcWorkers.get(handle_id);
        if (entry && entry.worker) entry.worker.postMessage(copy.buffer, [copy.buffer]);
    }
});

EM_JS(void, keel_ipc_wasm_signal_interrupt, (i32 handle_id, i32 is_scope), {
    if (is_scope || !globalThis.__keelIpcWorkers) return;
    const entry = globalThis.__keelIpcWorkers.get(handle_id);
    if (!entry || !entry.worker) return;
    if (entry.sabView && typeof Atomics !== 'undefined') {
        Atomics.store(entry.sabView, 0, 1);
        entry.worker.postMessage({ __keelIpcClearSab: 1 });
    }
    if (entry.tokenUrl && typeof Blob !== 'undefined' && typeof URL !== 'undefined' && typeof URL.createObjectURL === 'function') {
        const oldUrl = entry.tokenUrl;
        const nextUrl = URL.createObjectURL(new Blob(['1'], { type: 'text/plain' }));
        entry.tokenUrl = nextUrl;
        entry.worker.postMessage({ __keelIpcToken: nextUrl });
        if (typeof URL.revokeObjectURL === 'function') {
            URL.revokeObjectURL(oldUrl);
        }
    }
});

EM_JS(i32, keel_ipc_wasm_poll_interrupt, (i32 is_scope), {
    if (!is_scope) return 0;
    if (self.__keelIpcSabView && typeof Atomics !== 'undefined') {
        if (Atomics.exchange(self.__keelIpcSabView, 0, 0) !== 0) {
            return 1;
        }
    }
    const url = self.__keelIpcToken;
    if (typeof url === 'string' && url.length > 0 && typeof XMLHttpRequest !== 'undefined') {
        try {
            const xhr = new XMLHttpRequest();
            xhr.open('GET', url, false);
            if (xhr.overrideMimeType) {
                xhr.overrideMimeType('text/plain');
            }
            xhr.send(null);
            if (xhr.status === 200) {
                return 0;
            }
        } catch (_e) {
            // Revoked Blob URL raises NetworkError synchronously.
        }
        self.__keelIpcToken = null;
        return 1;
    }
    return 0;
});

EM_JS(void, keel_ipc_wasm_close, (i32 handle_id, i32 is_scope), {
    if (!is_scope && globalThis.__keelIpcWorkers) {
        const entry = globalThis.__keelIpcWorkers.get(handle_id);
        if (entry) {
            if (entry.tokenUrl && typeof URL !== 'undefined' && typeof URL.revokeObjectURL === 'function') {
                URL.revokeObjectURL(entry.tokenUrl);
                entry.tokenUrl = null;
            }
            if (entry.worker) {
                entry.worker.terminate();
            }
            globalThis.__keelIpcWorkers.delete(handle_id);
        }
    }
});

Error wasm_send(IpcChannel::Impl* base, u16 msg_type, u32 request_id, ByteRef payload) {
    auto* ch = static_cast<WasmWorkerChannel*>(base);
    if (ch->closed.load(MemoryOrder::Acquire)) return Error{ErrorCode::EndOfFile, 0};

    Array<u8> packet(ch->alloc);
    const Error err = detail::send_framed_packet(
        ch->opts,
        msg_type,
        request_id,
        payload,
        [&packet](ByteRef chunk) -> Error {
            packet.append(chunk);
            return Error::ok();
        }
    );
    if (err.is_err()) return err;

    keel_ipc_wasm_post(
        ch->handle_id,
        ch->is_worker_scope ? 1 : 0,
        packet.data(),
        as<u32>(packet.size())
    );
    return Error::ok();
}

Result<Optional<Frame>> wasm_try_recv(IpcChannel::Impl* base, Allocator* alloc) {
    auto* ch = static_cast<WasmWorkerChannel*>(base);
    if (ch->closed.load(MemoryOrder::Acquire)) return Error{ErrorCode::EndOfFile, 0};
    LockGuard<Mutex> guard(ch->rx_mutex);
    return ch->decoder.next_frame(alloc ? alloc : ch->alloc);
}

Result<Frame> wasm_recv(IpcChannel::Impl* base, u64 timeout_ms, Allocator* alloc) {
    auto got = wasm_try_recv(base, alloc);
    if (got.is_err()) return got.error();
    if (got.value().has_value()) return keel::move(*got.value());
    keel::unused(timeout_ms);
    return Error{ErrorCode::WouldBlock, 0};
}

void wasm_set_wake(IpcChannel::Impl* base, WakeCallback fn, void* user_data) noexcept {
    auto* ch = static_cast<WasmWorkerChannel*>(base);
    LockGuard<Mutex> guard(ch->rx_mutex);
    ch->on_wake = fn;
    ch->wake_user_data = user_data;
}

bool wasm_is_open(const IpcChannel::Impl* base) noexcept {
    const auto* ch = static_cast<const WasmWorkerChannel*>(base);
    return !ch->closed.load(MemoryOrder::Acquire);
}

void wasm_close(IpcChannel::Impl* base) noexcept {
    auto* ch = static_cast<WasmWorkerChannel*>(base);
    if (ch->closed.exchange(true, MemoryOrder::AcqRel)) return;
    keel_ipc_wasm_close(ch->handle_id, ch->is_worker_scope ? 1 : 0);
}

void wasm_destroy(IpcChannel::Impl* base) noexcept {
    auto* ch = static_cast<WasmWorkerChannel*>(base);
    wasm_close(base);
    Allocator* a = ch->alloc;
    a->destroy(ch);
}

void wasm_signal_interrupt(IpcChannel::Impl* base) noexcept {
    auto* ch = static_cast<WasmWorkerChannel*>(base);
    if (ch->closed.load(MemoryOrder::Acquire)) return;
    keel_ipc_wasm_signal_interrupt(ch->handle_id, ch->is_worker_scope ? 1 : 0);
}

bool wasm_poll_interrupt(IpcChannel::Impl* base) noexcept {
    auto* ch = static_cast<WasmWorkerChannel*>(base);
    if (ch->closed.load(MemoryOrder::Acquire)) return false;
    return keel_ipc_wasm_poll_interrupt(ch->is_worker_scope ? 1 : 0) != 0;
}

const detail::ChannelOps kWasmOps = {
    &wasm_send,
    &wasm_recv,
    &wasm_try_recv,
    &wasm_set_wake,
    &wasm_is_open,
    &wasm_close,
    &wasm_destroy,
    &wasm_signal_interrupt,
    &wasm_poll_interrupt,
};

} // namespace

namespace detail {

Result<IpcChannel> connect_os_channel(StringRef endpoint, const ChannelOptions& opts, Allocator* alloc) {
    keel::unused(endpoint, opts, alloc);
    return Error{ErrorCode::NotSupported, 0};
}

Result<IpcListener> bind_os_listener(StringRef endpoint, const ChannelOptions& opts, Allocator* alloc) {
    keel::unused(endpoint, opts, alloc);
    return Error{ErrorCode::NotSupported, 0};
}

Result<IpcChannel> spawn_wasm_worker_channel(
    StringRef worker_script_url,
    const ChannelOptions& opts,
    Allocator* alloc
) {
    if (worker_script_url.empty()) {
        return Error{ErrorCode::InvalidArgument, 0};
    }
    Allocator* a = alloc ? alloc : default_allocator();
    auto* ch = a->create<WasmWorkerChannel>(&kWasmOps, a, opts, 0, false);
    ch->on_wake = opts.on_wake;
    ch->wake_user_data = opts.wake_user_data;
    const i32 hid = keel_ipc_wasm_spawn_worker(
        worker_script_url.data(),
        as<u32>(worker_script_url.size()),
        ch
    );
    if (hid <= 0) {
        a->destroy(ch);
        return Error{ErrorCode::NotSupported, 0};
    }
    ch->handle_id = hid;
    return IpcChannel::Impl::wrap(ch);
}

Result<IpcChannel> bind_wasm_worker_channel(const ChannelOptions& opts, Allocator* alloc) {
    Allocator* a = alloc ? alloc : default_allocator();
    auto* ch = a->create<WasmWorkerChannel>(&kWasmOps, a, opts, 0, true);
    ch->on_wake = opts.on_wake;
    ch->wake_user_data = opts.wake_user_data;
    keel_ipc_wasm_bind_scope(ch);
    return IpcChannel::Impl::wrap(ch);
}

} // namespace detail

} // namespace keel::ipc

#else

namespace keel::ipc::detail {

Result<IpcChannel> spawn_wasm_worker_channel(
    StringRef worker_script_url,
    const ChannelOptions& opts,
    Allocator* alloc
) {
    keel::unused(worker_script_url, opts, alloc);
    return Error{ErrorCode::NotSupported, 0};
}

Result<IpcChannel> bind_wasm_worker_channel(const ChannelOptions& opts, Allocator* alloc) {
    keel::unused(opts, alloc);
    return Error{ErrorCode::NotSupported, 0};
}

} // namespace keel::ipc::detail

#endif // __EMSCRIPTEN__
