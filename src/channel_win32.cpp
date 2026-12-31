#include "ipc_internal.hpp"

#if defined(_WIN32) && !defined(KEEL_FREESTANDING)

#include "keel/atomic.h"
#include "keel/format.h"
#include "keel/ring.h"
#include "keel/sync.h"
#include "keel/thread.h"

#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <windows.h>

namespace keel::ipc {

namespace {

[[nodiscard]] Error map_win32_error(DWORD err) noexcept {
    switch (err) {
    case ERROR_SUCCESS:
        return Error::ok();
    case ERROR_FILE_NOT_FOUND:
    case ERROR_PATH_NOT_FOUND:
        return Error{ErrorCode::NotFound, as<i32>(err)};
    case ERROR_ACCESS_DENIED:
        return Error{ErrorCode::PermissionDenied, as<i32>(err)};
    case ERROR_ALREADY_EXISTS:
    case ERROR_FILE_EXISTS:
        return Error{ErrorCode::AlreadyExists, as<i32>(err)};
    case ERROR_BROKEN_PIPE:
    case ERROR_PIPE_NOT_CONNECTED:
    case ERROR_NO_DATA:
    case ERROR_HANDLE_EOF:
        return Error{ErrorCode::EndOfFile, as<i32>(err)};
    case ERROR_TIMEOUT:
    case WAIT_TIMEOUT:
    case ERROR_SEM_TIMEOUT:
        return Error{ErrorCode::TimedOut, as<i32>(err)};
    case ERROR_OPERATION_ABORTED:
        return Error{ErrorCode::Cancelled, as<i32>(err)};
    case ERROR_INVALID_PARAMETER:
        return Error{ErrorCode::InvalidArgument, as<i32>(err)};
    default:
        return Error{ErrorCode::IoError, as<i32>(err)};
    }
}

[[nodiscard]] Result<Array<wchar_t>> utf8_to_wide_z(StringRef s, Allocator* alloc) {
    Array<wchar_t> out(alloc);
    if (s.empty()) {
        out.push_back(L'\0');
        return out;
    }
    const i32 needed = MultiByteToWideChar(
        CP_UTF8,
        MB_ERR_INVALID_CHARS,
        s.data(),
        as<i32>(s.size()),
        nullptr,
        0
    );
    if (needed <= 0) {
        return map_win32_error(GetLastError());
    }
    out.resize(as<usize>(needed) + 1u);
    const i32 written = MultiByteToWideChar(
        CP_UTF8,
        MB_ERR_INVALID_CHARS,
        s.data(),
        as<i32>(s.size()),
        out.data(),
        needed
    );
    if (written <= 0) {
        return map_win32_error(GetLastError());
    }
    out[as<usize>(written)] = L'\0';
    return out;
}

[[nodiscard]] String format_win_pipe_name(StringRef endpoint, Allocator* alloc) {
    if (endpoint.starts_with("\\\\.\\pipe\\") || endpoint.starts_with("//./pipe/")) {
        String out(alloc);
        out.reserve(endpoint.size());
        for (usize i = 0; i < endpoint.size(); ++i) {
            out.push_back(endpoint[i] == '/' ? '\\' : endpoint[i]);
        }
        return out;
    }
    String clean = detail::sanitize_name(endpoint, alloc);
    return keel::format_alloc(alloc, "\\\\.\\pipe\\{}", clean);
}

[[nodiscard]] Result<HANDLE> create_pipe_server_instance(const wchar_t* wpath, bool first_instance) noexcept {
    DWORD open_mode = PIPE_ACCESS_DUPLEX | FILE_FLAG_OVERLAPPED;
    if (first_instance) {
        open_mode |= FILE_FLAG_FIRST_PIPE_INSTANCE;
    }
    const HANDLE h = CreateNamedPipeW(
        wpath,
        open_mode,
        PIPE_TYPE_BYTE | PIPE_READMODE_BYTE | PIPE_WAIT | PIPE_REJECT_REMOTE_CLIENTS,
        PIPE_UNLIMITED_INSTANCES,
        65536u,
        65536u,
        0u,
        nullptr
    );
    if (h == INVALID_HANDLE_VALUE) {
        const DWORD err = GetLastError();
        if (first_instance && err == ERROR_ACCESS_DENIED) {
            if (WaitNamedPipeW(wpath, 0u) || GetLastError() != ERROR_FILE_NOT_FOUND) {
                return Error{ErrorCode::AlreadyExists, as<i32>(err)};
            }
        }
        return map_win32_error(err);
    }
    return h;
}

struct WinPipeChannel : IpcChannel::Impl {
    static constexpr usize kReadScratchBytes = 32768u;
    static constexpr usize kMaxQueuedFrames = 4096u;

    ChannelOptions opts{};
    Atomic<bool> closed{false};
    Atomic<bool> peer_eof{false};
    HANDLE pipe = INVALID_HANDLE_VALUE;
    HANDLE cancel_event = nullptr;
    HANDLE read_event = nullptr;
    HANDLE write_event = nullptr;
    Mutex read_mutex{};
    Mutex write_mutex{};
    FrameStreamDecoder decoder;
    u8 read_scratch[kReadScratchBytes]{};

    // Async RX mode (lazily activated only when set_wake_callback is installed).
    // Lock ordering:
    //   read_mutex      -> rx_queue_mutex (only during one-time transition)
    //   wake_call_mutex -> rx_queue_mutex (if wake_fn calls try_recv)
    // Never acquire wake_call_mutex while holding rx_queue_mutex or read_mutex.
    Mutex wake_call_mutex{};
    Mutex rx_queue_mutex{};
    CondVar rx_queue_cv{};
    Ring<Frame> rx_queue;
    Error rx_sticky_error = Error::ok();
    bool rx_eof = false;
    WakeCallback wake_fn = nullptr;
    void* wake_user_data = nullptr;
    Atomic<bool> reader_active{false};
    Atomic<u64> reader_tid{0ULL};
    Thread reader_thread{};

    WinPipeChannel(const detail::ChannelOps* o, Allocator* a, HANDLE p, const ChannelOptions& co) noexcept
        : IpcChannel::Impl(o, a),
          opts(co),
          pipe(p),
          decoder(co.max_payload_bytes, co.magic, a),
          rx_queue(a) {}

    ~WinPipeChannel() noexcept {
        if (pipe != INVALID_HANDLE_VALUE) {
            CloseHandle(pipe);
            pipe = INVALID_HANDLE_VALUE;
        }
        if (read_event) {
            CloseHandle(read_event);
            read_event = nullptr;
        }
        if (write_event) {
            CloseHandle(write_event);
            write_event = nullptr;
        }
        if (cancel_event) {
            CloseHandle(cancel_event);
            cancel_event = nullptr;
        }
    }
};

[[nodiscard]] Error win_write_all_locked(WinPipeChannel* ch, ByteRef bytes) noexcept {
    usize offset = 0u;
    while (offset < bytes.size()) {
        if (ch->closed.load(MemoryOrder::Acquire) || ch->pipe == INVALID_HANDLE_VALUE) {
            return Error{ErrorCode::EndOfFile, 0};
        }
        const usize rem = bytes.size() - offset;
        const DWORD chunk_len = as<DWORD>(min<usize>(rem, 65536u));

        ResetEvent(ch->write_event);
        OVERLAPPED ov{};
        ov.hEvent = ch->write_event;
        DWORD written = 0u;
        const BOOL ok = WriteFile(ch->pipe, bytes.data() + offset, chunk_len, &written, &ov);
        if (!ok) {
            const DWORD err = GetLastError();
            if (err != ERROR_IO_PENDING) {
                const Error mapped = map_win32_error(err);
                if (mapped.code == ErrorCode::EndOfFile && !ch->reader_active.load(MemoryOrder::Acquire)) {
                    ch->peer_eof.store(true, MemoryOrder::Release);
                }
                return mapped;
            }
            HANDLE handles[2] = {ch->write_event, ch->cancel_event};
            const DWORD wr = WaitForMultipleObjects(2u, handles, FALSE, INFINITE);
            if (wr != WAIT_OBJECT_0) {
                CancelIoEx(ch->pipe, &ov);
                DWORD dummy = 0u;
                keel::discard(GetOverlappedResult(ch->pipe, &ov, &dummy, TRUE));
                return Error{ErrorCode::EndOfFile, 0};
            }
            if (!GetOverlappedResult(ch->pipe, &ov, &written, FALSE)) {
                const Error mapped = map_win32_error(GetLastError());
                if (mapped.code == ErrorCode::EndOfFile && !ch->reader_active.load(MemoryOrder::Acquire)) {
                    ch->peer_eof.store(true, MemoryOrder::Release);
                }
                return mapped;
            }
        }
        if (written == 0u) {
            return Error{ErrorCode::IoError, 0};
        }
        offset += as<usize>(written);
    }
    return Error::ok();
}

Error win_pipe_send(IpcChannel::Impl* base, u16 msg_type, u32 request_id, ByteRef payload) {
    auto* ch = static_cast<WinPipeChannel*>(base);
    if (ch->closed.load(MemoryOrder::Acquire)) {
        return Error{ErrorCode::EndOfFile, 0};
    }

    LockGuard<Mutex> guard(ch->write_mutex);
    if (ch->closed.load(MemoryOrder::Acquire) || ch->pipe == INVALID_HANDLE_VALUE) {
        return Error{ErrorCode::EndOfFile, 0};
    }
    return detail::send_framed_packet(
        ch->opts,
        msg_type,
        request_id,
        payload,
        [ch](ByteRef chunk) { return win_write_all_locked(ch, chunk); }
    );
}

[[nodiscard]] Result<Optional<Frame>> win_try_recv_locked(WinPipeChannel* ch, Allocator* alloc) {
    if (ch->closed.load(MemoryOrder::Acquire) || ch->pipe == INVALID_HANDLE_VALUE) {
        return Error{ErrorCode::EndOfFile, 0};
    }

    {
        KEEL_TRY_ASSIGN(Optional<Frame> ready, ch->decoder.next_frame(alloc));
        if (ready.has_value()) return ready;
    }

    for (;;) {
        DWORD avail = 0u;
        if (!PeekNamedPipe(ch->pipe, nullptr, 0u, nullptr, &avail, nullptr)) {
            const Error mapped = map_win32_error(GetLastError());
            if (mapped.code == ErrorCode::EndOfFile) {
                ch->peer_eof.store(true, MemoryOrder::Release);
            }
            return mapped;
        }
        if (avail == 0u) {
            return Optional<Frame>{};
        }

        const DWORD to_read = as<DWORD>(min<usize>(as<usize>(avail), WinPipeChannel::kReadScratchBytes));
        ResetEvent(ch->read_event);
        OVERLAPPED ov{};
        ov.hEvent = ch->read_event;
        DWORD nread = 0u;
        const BOOL ok = ReadFile(ch->pipe, ch->read_scratch, to_read, &nread, &ov);
        if (!ok) {
            const DWORD err = GetLastError();
            if (err != ERROR_IO_PENDING) {
                const Error mapped = map_win32_error(err);
                if (mapped.code == ErrorCode::EndOfFile) {
                    ch->peer_eof.store(true, MemoryOrder::Release);
                }
                return mapped;
            }
            HANDLE handles[2] = {ch->read_event, ch->cancel_event};
            const DWORD wr = WaitForMultipleObjects(2u, handles, FALSE, INFINITE);
            if (wr != WAIT_OBJECT_0) {
                CancelIoEx(ch->pipe, &ov);
                DWORD dummy = 0u;
                keel::discard(GetOverlappedResult(ch->pipe, &ov, &dummy, TRUE));
                return Error{ErrorCode::EndOfFile, 0};
            }
            if (!GetOverlappedResult(ch->pipe, &ov, &nread, FALSE)) {
                const Error mapped = map_win32_error(GetLastError());
                if (mapped.code == ErrorCode::EndOfFile) {
                    ch->peer_eof.store(true, MemoryOrder::Release);
                }
                return mapped;
            }
        }
        if (nread == 0u) {
            ch->peer_eof.store(true, MemoryOrder::Release);
            return Error{ErrorCode::EndOfFile, 0};
        }

        const Error ferr = ch->decoder.feed(ByteRef(ch->read_scratch, as<usize>(nread)));
        if (ferr.is_err()) return ferr;

        KEEL_TRY_ASSIGN(Optional<Frame> ready, ch->decoder.next_frame(alloc));
        if (ready.has_value()) return ready;
    }
}

void win_fire_wake(WinPipeChannel* ch) noexcept {
    LockGuard<Mutex> wg(ch->wake_call_mutex);
    if (ch->wake_fn != nullptr) {
        ch->wake_fn(ch->wake_user_data);
    }
}

void win_pipe_reader_loop(WinPipeChannel* ch) {
    ch->reader_tid.store(thread_id(), MemoryOrder::Release);

    while (!ch->closed.load(MemoryOrder::Acquire)) {
        {
            UniqueLock<Mutex> qlock(ch->rx_queue_mutex);
            ch->rx_queue_cv.wait(qlock, [ch]() {
                return ch->rx_queue.size() < WinPipeChannel::kMaxQueuedFrames ||
                       ch->closed.load(MemoryOrder::Acquire);
            });
            if (ch->closed.load(MemoryOrder::Acquire)) {
                break;
            }
        }

        if (ch->pipe == INVALID_HANDLE_VALUE) {
            break;
        }

        ResetEvent(ch->read_event);
        OVERLAPPED ov{};
        ov.hEvent = ch->read_event;
        DWORD nread = 0u;
        const BOOL ok = ReadFile(
            ch->pipe,
            ch->read_scratch,
            as<DWORD>(WinPipeChannel::kReadScratchBytes),
            &nread,
            &ov
        );
        if (!ok) {
            const DWORD err = GetLastError();
            if (err != ERROR_IO_PENDING) {
                const Error mapped = map_win32_error(err);
                if (ch->closed.load(MemoryOrder::Acquire)) {
                    break;
                }
                {
                    LockGuard<Mutex> qg(ch->rx_queue_mutex);
                    if (mapped.code == ErrorCode::EndOfFile) {
                        ch->rx_eof = true;
                    } else if (ch->rx_sticky_error.is_ok()) {
                        ch->rx_sticky_error = mapped;
                    }
                    ch->rx_queue_cv.notify_all();
                }
                win_fire_wake(ch);
                break;
            }
            HANDLE handles[2] = {ch->read_event, ch->cancel_event};
            const DWORD wr = WaitForMultipleObjects(2u, handles, FALSE, INFINITE);
            if (wr != WAIT_OBJECT_0) {
                CancelIoEx(ch->pipe, &ov);
                DWORD dummy = 0u;
                keel::discard(GetOverlappedResult(ch->pipe, &ov, &dummy, TRUE));
                break;
            }
            if (!GetOverlappedResult(ch->pipe, &ov, &nread, FALSE)) {
                const Error mapped = map_win32_error(GetLastError());
                if (ch->closed.load(MemoryOrder::Acquire)) {
                    break;
                }
                {
                    LockGuard<Mutex> qg(ch->rx_queue_mutex);
                    if (mapped.code == ErrorCode::EndOfFile) {
                        ch->rx_eof = true;
                    } else if (ch->rx_sticky_error.is_ok()) {
                        ch->rx_sticky_error = mapped;
                    }
                    ch->rx_queue_cv.notify_all();
                }
                win_fire_wake(ch);
                break;
            }
        }

        if (nread == 0u) {
            {
                LockGuard<Mutex> qg(ch->rx_queue_mutex);
                ch->rx_eof = true;
                ch->rx_queue_cv.notify_all();
            }
            win_fire_wake(ch);
            break;
        }

        const Error ferr = ch->decoder.feed(ByteRef(ch->read_scratch, as<usize>(nread)));
        if (ferr.is_err()) {
            {
                LockGuard<Mutex> qg(ch->rx_queue_mutex);
                if (ch->rx_sticky_error.is_ok()) {
                    ch->rx_sticky_error = ferr;
                }
                ch->rx_queue_cv.notify_all();
            }
            win_fire_wake(ch);
            break;
        }

        bool pushed_any = false;
        Error decode_err = Error::ok();
        {
            LockGuard<Mutex> qg(ch->rx_queue_mutex);
            for (;;) {
                auto fr = ch->decoder.next_frame(ch->alloc);
                if (fr.is_err()) {
                    decode_err = fr.error();
                    if (ch->rx_sticky_error.is_ok()) {
                        ch->rx_sticky_error = decode_err;
                    }
                    break;
                }
                if (!fr.value().has_value()) {
                    break;
                }
                ch->rx_queue.push_back(keel::move(*fr.value()));
                pushed_any = true;
            }
            if (pushed_any || decode_err.is_err()) {
                ch->rx_queue_cv.notify_all();
            }
        }

        if (pushed_any || decode_err.is_err()) {
            win_fire_wake(ch);
        }
        if (decode_err.is_err()) {
            break;
        }
    }
}

Result<Optional<Frame>> win_pipe_try_recv(IpcChannel::Impl* base, Allocator* alloc) {
    auto* ch = static_cast<WinPipeChannel*>(base);
    if (ch->reader_active.load(MemoryOrder::Acquire)) {
        LockGuard<Mutex> qg(ch->rx_queue_mutex);
        if (ch->closed.load(MemoryOrder::Acquire)) {
            return Error{ErrorCode::EndOfFile, 0};
        }
        if (!ch->rx_queue.empty()) {
            const bool was_full = ch->rx_queue.size() >= WinPipeChannel::kMaxQueuedFrames;
            Frame f = keel::move(ch->rx_queue.front());
            ch->rx_queue.pop_front();
            if (was_full) {
                ch->rx_queue_cv.notify_all();
            }
            if (alloc && alloc != ch->alloc) {
                return Optional<Frame>(f.clone(alloc));
            }
            return Optional<Frame>(keel::move(f));
        }
        if (ch->rx_sticky_error.is_err()) {
            return ch->rx_sticky_error;
        }
        if (ch->rx_eof) {
            ch->peer_eof.store(true, MemoryOrder::Release);
            return Error{ErrorCode::EndOfFile, 0};
        }
        return Optional<Frame>{};
    }
    LockGuard<Mutex> guard(ch->read_mutex);
    return win_try_recv_locked(ch, alloc);
}

Result<Frame> win_pipe_recv(IpcChannel::Impl* base, u64 timeout_ms, Allocator* alloc) {
    auto* ch = static_cast<WinPipeChannel*>(base);
    if (ch->reader_active.load(MemoryOrder::Acquire)) {
        UniqueLock<Mutex> lock(ch->rx_queue_mutex);
        auto ready = [ch]() -> bool {
            return !ch->rx_queue.empty() ||
                   ch->rx_sticky_error.is_err() ||
                   ch->rx_eof ||
                   ch->closed.load(MemoryOrder::Acquire);
        };
        if (!ready()) {
            if (timeout_ms == 0ULL) {
                return Error{ErrorCode::TimedOut, 0};
            }
            if (timeout_ms == detail::kInfiniteTimeout) {
                ch->rx_queue_cv.wait(lock, ready);
            } else if (!ch->rx_queue_cv.wait_for_ms(lock, timeout_ms, ready)) {
                return Error{ErrorCode::TimedOut, 0};
            }
        }
        if (ch->closed.load(MemoryOrder::Acquire)) {
            return Error{ErrorCode::EndOfFile, 0};
        }
        if (!ch->rx_queue.empty()) {
            const bool was_full = ch->rx_queue.size() >= WinPipeChannel::kMaxQueuedFrames;
            Frame f = keel::move(ch->rx_queue.front());
            ch->rx_queue.pop_front();
            if (was_full) {
                ch->rx_queue_cv.notify_all();
            }
            if (alloc && alloc != ch->alloc) {
                return f.clone(alloc);
            }
            return f;
        }
        if (ch->rx_sticky_error.is_err()) {
            return ch->rx_sticky_error;
        }
        ch->peer_eof.store(true, MemoryOrder::Release);
        return Error{ErrorCode::EndOfFile, 0};
    }

    LockGuard<Mutex> guard(ch->read_mutex);

    if (ch->closed.load(MemoryOrder::Acquire) || ch->pipe == INVALID_HANDLE_VALUE) {
        return Error{ErrorCode::EndOfFile, 0};
    }

    {
        KEEL_TRY_ASSIGN(Optional<Frame> ready, ch->decoder.next_frame(alloc));
        if (ready.has_value()) return keel::move(*ready);
    }

    if (timeout_ms == 0ULL) {
        KEEL_TRY_ASSIGN(Optional<Frame> got, win_try_recv_locked(ch, alloc));
        if (got.has_value()) return keel::move(*got);
        return Error{ErrorCode::TimedOut, 0};
    }

    const u64 deadline_ns = detail::compute_deadline_ns(timeout_ms);

    for (;;) {
        if (ch->closed.load(MemoryOrder::Acquire) || ch->pipe == INVALID_HANDLE_VALUE) {
            return Error{ErrorCode::EndOfFile, 0};
        }

        DWORD wait_ms = INFINITE;
        if (timeout_ms != detail::kInfiniteTimeout) {
            const u64 rem_ms = detail::remaining_ms_to(deadline_ns);
            if (rem_ms == 0ULL) {
                return Error{ErrorCode::TimedOut, 0};
            }
            wait_ms = as<DWORD>(min<u64>(rem_ms, as<u64>(Limits<DWORD>::kMax - 1u)));
        }

        ResetEvent(ch->read_event);
        OVERLAPPED ov{};
        ov.hEvent = ch->read_event;
        DWORD nread = 0u;
        const BOOL ok = ReadFile(
            ch->pipe,
            ch->read_scratch,
            as<DWORD>(WinPipeChannel::kReadScratchBytes),
            &nread,
            &ov
        );
        if (!ok) {
            const DWORD err = GetLastError();
            if (err != ERROR_IO_PENDING) {
                const Error mapped = map_win32_error(err);
                if (mapped.code == ErrorCode::EndOfFile) {
                    ch->peer_eof.store(true, MemoryOrder::Release);
                }
                return mapped;
            }
            HANDLE handles[2] = {ch->read_event, ch->cancel_event};
            const DWORD wr = WaitForMultipleObjects(2u, handles, FALSE, wait_ms);
            if (wr == WAIT_OBJECT_0) {
                if (!GetOverlappedResult(ch->pipe, &ov, &nread, FALSE)) {
                    const Error mapped = map_win32_error(GetLastError());
                    if (mapped.code == ErrorCode::EndOfFile) {
                        ch->peer_eof.store(true, MemoryOrder::Release);
                    }
                    return mapped;
                }
            } else {
                CancelIoEx(ch->pipe, &ov);
                const BOOL gor = GetOverlappedResult(ch->pipe, &ov, &nread, TRUE);
                if (wr == WAIT_OBJECT_0 + 1u || ch->closed.load(MemoryOrder::Acquire)) {
                    return Error{ErrorCode::EndOfFile, 0};
                }
                if (gor && nread > 0u) {
                    const Error ferr = ch->decoder.feed(ByteRef(ch->read_scratch, as<usize>(nread)));
                    if (ferr.is_err()) return ferr;
                    KEEL_TRY_ASSIGN(Optional<Frame> ready, ch->decoder.next_frame(alloc));
                    if (ready.has_value()) return keel::move(*ready);
                } else if (!gor) {
                    const DWORD gerr = GetLastError();
                    if (gerr != ERROR_OPERATION_ABORTED) {
                        const Error mapped = map_win32_error(gerr);
                        if (mapped.code == ErrorCode::EndOfFile) {
                            ch->peer_eof.store(true, MemoryOrder::Release);
                        }
                        return mapped;
                    }
                }
                if (timeout_ms != detail::kInfiniteTimeout && detail::remaining_ms_to(deadline_ns) == 0ULL) {
                    return Error{ErrorCode::TimedOut, 0};
                }
                continue;
            }
        }

        if (nread == 0u) {
            ch->peer_eof.store(true, MemoryOrder::Release);
            return Error{ErrorCode::EndOfFile, 0};
        }

        const Error ferr = ch->decoder.feed(ByteRef(ch->read_scratch, as<usize>(nread)));
        if (ferr.is_err()) return ferr;

        KEEL_TRY_ASSIGN(Optional<Frame> ready, ch->decoder.next_frame(alloc));
        if (ready.has_value()) return keel::move(*ready);
    }
}

void win_pipe_set_wake(IpcChannel::Impl* base, WakeCallback fn, void* user_data) noexcept {
    auto* ch = static_cast<WinPipeChannel*>(base);
    {
        LockGuard<Mutex> wg(ch->wake_call_mutex);
        ch->wake_fn = fn;
        ch->wake_user_data = user_data;
    }
    if (fn == nullptr ||
        ch->closed.load(MemoryOrder::Acquire) ||
        ch->reader_active.load(MemoryOrder::Acquire)) {
        return;
    }

    bool notify_now = false;
    {
        LockGuard<Mutex> rg(ch->read_mutex);
        if (ch->closed.load(MemoryOrder::Acquire) || ch->reader_active.load(MemoryOrder::Acquire)) {
            return;
        }
        {
            LockGuard<Mutex> qg(ch->rx_queue_mutex);
            for (;;) {
                auto fr = ch->decoder.next_frame(ch->alloc);
                if (fr.is_err()) {
                    if (ch->rx_sticky_error.is_ok()) {
                        ch->rx_sticky_error = fr.error();
                    }
                    break;
                }
                if (!fr.value().has_value()) {
                    break;
                }
                ch->rx_queue.push_back(keel::move(*fr.value()));
            }
            notify_now = !ch->rx_queue.empty() || ch->rx_sticky_error.is_err() || ch->rx_eof;
        }
        ch->reader_active.store(true, MemoryOrder::Release);
        auto thr = Thread::spawn([ch]() { win_pipe_reader_loop(ch); }, "keel-ipc-rx", ch->alloc);
        if (thr.is_ok()) {
            ch->reader_thread = keel::move(thr.value());
        } else {
            ch->reader_active.store(false, MemoryOrder::Release);
            notify_now = false;
        }
    }

    if (notify_now) {
        win_fire_wake(ch);
    }
}

bool win_pipe_is_open(const IpcChannel::Impl* base) noexcept {
    const auto* ch = static_cast<const WinPipeChannel*>(base);
    return !ch->closed.load(MemoryOrder::Acquire) &&
           !ch->peer_eof.load(MemoryOrder::Acquire) &&
           ch->pipe != INVALID_HANDLE_VALUE;
}

void win_pipe_close(IpcChannel::Impl* base) noexcept {
    auto* ch = static_cast<WinPipeChannel*>(base);
    if (ch->closed.exchange(true, MemoryOrder::AcqRel)) return;
    if (ch->cancel_event) {
        SetEvent(ch->cancel_event);
    }
    if (ch->pipe != INVALID_HANDLE_VALUE) {
        CancelIoEx(ch->pipe, nullptr);
    }
    {
        LockGuard<Mutex> qg(ch->rx_queue_mutex);
        ch->rx_eof = true;
        ch->rx_queue_cv.notify_all();
    }
    if (ch->reader_thread.joinable() && thread_id() != ch->reader_tid.load(MemoryOrder::Acquire)) {
        ch->reader_thread.join();
    }
    LockGuard<Mutex> rg(ch->read_mutex);
    LockGuard<Mutex> wg(ch->write_mutex);
    if (ch->pipe != INVALID_HANDLE_VALUE) {
        CloseHandle(ch->pipe);
        ch->pipe = INVALID_HANDLE_VALUE;
    }
}

void win_pipe_destroy(IpcChannel::Impl* base) noexcept {
    auto* ch = static_cast<WinPipeChannel*>(base);
    win_pipe_close(base);
    Allocator* a = ch->alloc;
    a->destroy(ch);
}

const detail::ChannelOps kWinPipeOps = {
    &win_pipe_send,
    &win_pipe_recv,
    &win_pipe_try_recv,
    &win_pipe_set_wake,
    &win_pipe_is_open,
    &win_pipe_close,
    &win_pipe_destroy,
    nullptr,
    nullptr,
};

[[nodiscard]] Result<IpcChannel> make_win_channel(HANDLE pipe, const ChannelOptions& opts, Allocator* alloc) {
    Allocator* a = alloc ? alloc : default_allocator();
    auto* ch = a->create<WinPipeChannel>(&kWinPipeOps, a, pipe, opts);
    ch->cancel_event = CreateEventW(nullptr, TRUE, FALSE, nullptr);
    ch->read_event = CreateEventW(nullptr, TRUE, FALSE, nullptr);
    ch->write_event = CreateEventW(nullptr, TRUE, FALSE, nullptr);
    if (!ch->cancel_event || !ch->read_event || !ch->write_event) {
        const Error err = map_win32_error(GetLastError());
        a->destroy(ch);
        return err;
    }
    if (opts.on_wake != nullptr) {
        win_pipe_set_wake(ch, opts.on_wake, opts.wake_user_data);
    }
    return IpcChannel::Impl::wrap(ch);
}

struct WinPipeListener : IpcListener::Impl {
    ChannelOptions opts{};
    String endpoint_str{};
    Array<wchar_t> wpath{};
    Atomic<bool> closed{false};
    HANDLE pending_pipe = INVALID_HANDLE_VALUE;
    HANDLE cancel_event = nullptr;
    HANDLE accept_event = nullptr;
    Mutex accept_mutex{};

    WinPipeListener(
        const detail::ListenerOps* o,
        Allocator* a,
        const ChannelOptions& co,
        String ep,
        Array<wchar_t> wp
    ) noexcept
        : IpcListener::Impl(o, a), opts(co), endpoint_str(keel::move(ep)), wpath(keel::move(wp)) {}

    ~WinPipeListener() noexcept {
        if (pending_pipe != INVALID_HANDLE_VALUE) {
            CloseHandle(pending_pipe);
            pending_pipe = INVALID_HANDLE_VALUE;
        }
        if (accept_event) {
            CloseHandle(accept_event);
            accept_event = nullptr;
        }
        if (cancel_event) {
            CloseHandle(cancel_event);
            cancel_event = nullptr;
        }
    }
};

Result<IpcChannel> win_listener_accept(IpcListener::Impl* base, u64 timeout_ms, Allocator* alloc) {
    auto* ln = static_cast<WinPipeListener*>(base);
    LockGuard<Mutex> guard(ln->accept_mutex);
    if (ln->closed.load(MemoryOrder::Acquire)) {
        return Error{ErrorCode::EndOfFile, 0};
    }

    if (ln->pending_pipe == INVALID_HANDLE_VALUE) {
        KEEL_TRY_ASSIGN(ln->pending_pipe, create_pipe_server_instance(ln->wpath.data(), false));
    }

    const u64 deadline_ns = detail::compute_deadline_ns(timeout_ms);

    ResetEvent(ln->accept_event);
    OVERLAPPED ov{};
    ov.hEvent = ln->accept_event;
    const BOOL ok = ConnectNamedPipe(ln->pending_pipe, &ov);
    if (!ok) {
        const DWORD err = GetLastError();
        if (err == ERROR_PIPE_CONNECTED) {
            // Client connected before ConnectNamedPipe ran.
        } else if (err == ERROR_IO_PENDING) {
            DWORD wait_ms = INFINITE;
            if (timeout_ms != detail::kInfiniteTimeout) {
                const u64 rem_ms = detail::remaining_ms_to(deadline_ns);
                wait_ms = as<DWORD>(min<u64>(rem_ms, as<u64>(Limits<DWORD>::kMax - 1u)));
            }
            HANDLE handles[2] = {ln->accept_event, ln->cancel_event};
            const DWORD wr = WaitForMultipleObjects(2u, handles, FALSE, wait_ms);
            if (wr == WAIT_OBJECT_0) {
                DWORD dummy = 0u;
                if (!GetOverlappedResult(ln->pending_pipe, &ov, &dummy, FALSE)) {
                    return map_win32_error(GetLastError());
                }
            } else {
                CancelIoEx(ln->pending_pipe, &ov);
                DWORD dummy = 0u;
                const BOOL gor = GetOverlappedResult(ln->pending_pipe, &ov, &dummy, TRUE);
                if (wr == WAIT_OBJECT_0 + 1u || ln->closed.load(MemoryOrder::Acquire)) {
                    if (gor) DisconnectNamedPipe(ln->pending_pipe);
                    return Error{ErrorCode::EndOfFile, 0};
                }
                if (!gor) {
                    const DWORD gerr = GetLastError();
                    if (gerr == ERROR_OPERATION_ABORTED) {
                        return Error{ErrorCode::TimedOut, 0};
                    }
                    return map_win32_error(gerr);
                }
            }
        } else {
            return map_win32_error(err);
        }
    }

    const HANDLE connected = ln->pending_pipe;
    ln->pending_pipe = INVALID_HANDLE_VALUE;

    auto next_res = create_pipe_server_instance(ln->wpath.data(), false);
    if (next_res.is_ok()) {
        ln->pending_pipe = next_res.value();
    }

    return make_win_channel(connected, ln->opts, alloc ? alloc : ln->alloc);
}

bool win_listener_is_open(const IpcListener::Impl* base) noexcept {
    const auto* ln = static_cast<const WinPipeListener*>(base);
    return !ln->closed.load(MemoryOrder::Acquire);
}

StringRef win_listener_endpoint(const IpcListener::Impl* base) noexcept {
    const auto* ln = static_cast<const WinPipeListener*>(base);
    return ln->endpoint_str.as_ref();
}

void win_listener_close(IpcListener::Impl* base) noexcept {
    auto* ln = static_cast<WinPipeListener*>(base);
    if (ln->closed.exchange(true, MemoryOrder::AcqRel)) return;
    if (ln->cancel_event) {
        SetEvent(ln->cancel_event);
    }
    if (ln->pending_pipe != INVALID_HANDLE_VALUE) {
        CancelIoEx(ln->pending_pipe, nullptr);
    }
    LockGuard<Mutex> guard(ln->accept_mutex);
    if (ln->pending_pipe != INVALID_HANDLE_VALUE) {
        CloseHandle(ln->pending_pipe);
        ln->pending_pipe = INVALID_HANDLE_VALUE;
    }
}

void win_listener_destroy(IpcListener::Impl* base) noexcept {
    auto* ln = static_cast<WinPipeListener*>(base);
    win_listener_close(base);
    Allocator* a = ln->alloc;
    a->destroy(ln);
}

const detail::ListenerOps kWinListenerOps = {
    &win_listener_accept,
    &win_listener_is_open,
    &win_listener_endpoint,
    &win_listener_close,
    &win_listener_destroy,
};

} // namespace

namespace detail {

Result<IpcChannel> connect_os_channel(StringRef endpoint, const ChannelOptions& opts, Allocator* alloc) {
    Allocator* a = alloc ? alloc : default_allocator();
    const String pipe_name = format_win_pipe_name(endpoint, a);
    KEEL_TRY_ASSIGN(const Array<wchar_t> wpath, utf8_to_wide_z(pipe_name.as_ref(), a));
    const u64 deadline_ns = compute_deadline_ns(opts.connect_timeout_ms);

    for (;;) {
        const HANDLE h = CreateFileW(
            wpath.data(),
            GENERIC_READ | GENERIC_WRITE,
            0u,
            nullptr,
            OPEN_EXISTING,
            FILE_FLAG_OVERLAPPED,
            nullptr
        );
        if (h != INVALID_HANDLE_VALUE) {
            DWORD mode = PIPE_READMODE_BYTE;
            keel::discard(SetNamedPipeHandleState(h, &mode, nullptr, nullptr));
            return make_win_channel(h, opts, a);
        }
        const DWORD err = GetLastError();
        if (err == ERROR_PIPE_BUSY || err == ERROR_FILE_NOT_FOUND) {
            const u64 rem = remaining_ms_to(deadline_ns);
            if (rem == 0ULL) {
                return (err == ERROR_FILE_NOT_FOUND)
                    ? Error{ErrorCode::NotFound, as<i32>(err)}
                    : Error{ErrorCode::TimedOut, as<i32>(err)};
            }
            if (err == ERROR_PIPE_BUSY) {
                const DWORD wait_slice = as<DWORD>(min<u64>(rem, 100ULL));
                keel::discard(WaitNamedPipeW(wpath.data(), wait_slice));
            } else {
                sleep_ms(1u);
            }
            continue;
        }
        return map_win32_error(err);
    }
}

Result<IpcListener> bind_os_listener(StringRef endpoint, const ChannelOptions& opts, Allocator* alloc) {
    Allocator* a = alloc ? alloc : default_allocator();
    String pipe_name = format_win_pipe_name(endpoint, a);
    KEEL_TRY_ASSIGN(Array<wchar_t> wpath, utf8_to_wide_z(pipe_name.as_ref(), a));
    KEEL_TRY_ASSIGN(const HANDLE first_pipe, create_pipe_server_instance(wpath.data(), true));

    auto* ln = a->create<WinPipeListener>(&kWinListenerOps, a, opts, keel::move(pipe_name), keel::move(wpath));
    ln->pending_pipe = first_pipe;
    ln->cancel_event = CreateEventW(nullptr, TRUE, FALSE, nullptr);
    ln->accept_event = CreateEventW(nullptr, TRUE, FALSE, nullptr);
    if (!ln->cancel_event || !ln->accept_event) {
        const Error err = map_win32_error(GetLastError());
        a->destroy(ln);
        return err;
    }
    return IpcListener::Impl::wrap(ln);
}

} // namespace detail

} // namespace keel::ipc

#endif // _WIN32
