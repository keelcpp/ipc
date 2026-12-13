#include "ipc_internal.hpp"

#if !defined(_WIN32) && !defined(__EMSCRIPTEN__)

#include "keel/atomic.h"
#include "keel/format.h"
#include "keel/sync.h"

#include <errno.h> // keel-lint: ignore
#include <fcntl.h>
#include <poll.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/un.h>
#include <unistd.h>

namespace keel::ipc {

namespace {

[[nodiscard]] Error map_errno(i32 err) noexcept {
    switch (err) {
    case 0:
        return Error::ok();
    case ENOENT:
        return Error{ErrorCode::NotFound, err};
    case EACCES:
    case EPERM:
        return Error{ErrorCode::PermissionDenied, err};
    case EEXIST:
    case EADDRINUSE:
        return Error{ErrorCode::AlreadyExists, err};
    case EPIPE:
    case ECONNRESET:
    case ECONNABORTED:
    case ENOTCONN:
        return Error{ErrorCode::EndOfFile, err};
    case EAGAIN:
#if defined(EWOULDBLOCK) && EWOULDBLOCK != EAGAIN
    case EWOULDBLOCK:
#endif
        return Error{ErrorCode::WouldBlock, err};
    case ETIMEDOUT:
        return Error{ErrorCode::TimedOut, err};
    case EINVAL:
    case ENAMETOOLONG:
        return Error{ErrorCode::InvalidArgument, err};
    default:
        return Error{ErrorCode::IoError, err};
    }
}

[[nodiscard]] String format_unix_socket_path(StringRef endpoint, Allocator* alloc) {
    if (endpoint.find('/') != StringRef::npos) {
        return String::from(endpoint, alloc);
    }
    String clean = detail::sanitize_name(endpoint, alloc);
    return keel::format_alloc(alloc, "/tmp/keel_ipc_{}.sock", clean);
}

[[nodiscard]] bool set_nonblocking(i32 fd, bool nonblock) noexcept {
    const i32 flags = fcntl(fd, F_GETFL, 0);
    if (flags < 0) return false;
    const i32 next = nonblock ? (flags | O_NONBLOCK) : (flags & ~O_NONBLOCK);
    return fcntl(fd, F_SETFL, next) == 0;
}

[[nodiscard]] bool create_wake_pipe(i32 fds[2]) noexcept {
    if (pipe(fds) != 0) return false;
    keel::discard(set_nonblocking(fds[0], true));
    keel::discard(set_nonblocking(fds[1], true));
    keel::discard(fcntl(fds[0], F_SETFD, FD_CLOEXEC));
    keel::discard(fcntl(fds[1], F_SETFD, FD_CLOEXEC));
    return true;
}

void signal_wake_pipe(i32 write_fd) noexcept {
    if (write_fd < 0) return;
    const u8 b = 1u;
    keel::discard(::write(write_fd, &b, 1u));
}

struct UnixSocketChannel : IpcChannel::Impl {
    static constexpr usize kReadScratchBytes = 32768u;

    ChannelOptions opts{};
    Atomic<bool> closed{false};
    Atomic<bool> peer_eof{false};
    i32 fd = -1;
    i32 wake_fds[2]{-1, -1};
    Mutex read_mutex{};
    Mutex write_mutex{};
    FrameStreamDecoder decoder;
    u8 read_scratch[kReadScratchBytes]{};

    UnixSocketChannel(const detail::ChannelOps* o, Allocator* a, i32 sfd, const ChannelOptions& co) noexcept
        : IpcChannel::Impl(o, a),
          opts(co),
          fd(sfd),
          decoder(co.max_payload_bytes, co.magic, a) {}

    ~UnixSocketChannel() noexcept {
        if (fd >= 0) {
            ::close(fd);
            fd = -1;
        }
        if (wake_fds[0] >= 0) {
            ::close(wake_fds[0]);
            wake_fds[0] = -1;
        }
        if (wake_fds[1] >= 0) {
            ::close(wake_fds[1]);
            wake_fds[1] = -1;
        }
    }
};

[[nodiscard]] Error unix_write_all_locked(UnixSocketChannel* ch, ByteRef bytes) noexcept {
    usize offset = 0u;
    while (offset < bytes.size()) {
        if (ch->closed.load(MemoryOrder::Acquire) || ch->fd < 0) {
            return Error{ErrorCode::EndOfFile, 0};
        }
#if defined(MSG_NOSIGNAL)
        const isize n = ::send(ch->fd, bytes.data() + offset, bytes.size() - offset, MSG_NOSIGNAL);
#else
        const isize n = ::send(ch->fd, bytes.data() + offset, bytes.size() - offset, 0);
#endif
        if (n > 0) {
            offset += as<usize>(n);
            continue;
        }
        if (n == 0) {
            ch->peer_eof.store(true, MemoryOrder::Release);
            return Error{ErrorCode::EndOfFile, 0};
        }
        const i32 err = errno;
        if (err == EINTR) continue;
        if (err == EAGAIN
#if defined(EWOULDBLOCK) && EWOULDBLOCK != EAGAIN
            || err == EWOULDBLOCK
#endif
        ) {
            pollfd pfds[2]{};
            pfds[0].fd = ch->fd;
            pfds[0].events = POLLOUT;
            pfds[1].fd = ch->wake_fds[0];
            pfds[1].events = POLLIN;
            const i32 pr = ::poll(pfds, 2u, -1);
            if (pr < 0) {
                if (errno == EINTR) continue;
                return map_errno(errno);
            }
            if ((pfds[1].revents & POLLIN) != 0 || ch->closed.load(MemoryOrder::Acquire)) {
                return Error{ErrorCode::EndOfFile, 0};
            }
            continue;
        }
        const Error mapped = map_errno(err);
        if (mapped.code == ErrorCode::EndOfFile) {
            ch->peer_eof.store(true, MemoryOrder::Release);
        }
        return mapped;
    }
    return Error::ok();
}

Error unix_send(IpcChannel::Impl* base, u16 msg_type, u32 request_id, ByteRef payload) {
    auto* ch = static_cast<UnixSocketChannel*>(base);
    if (ch->closed.load(MemoryOrder::Acquire)) {
        return Error{ErrorCode::EndOfFile, 0};
    }

    LockGuard<Mutex> guard(ch->write_mutex);
    if (ch->closed.load(MemoryOrder::Acquire) || ch->fd < 0) {
        return Error{ErrorCode::EndOfFile, 0};
    }
    return detail::send_framed_packet(
        ch->opts,
        msg_type,
        request_id,
        payload,
        [ch](ByteRef chunk) { return unix_write_all_locked(ch, chunk); }
    );
}

[[nodiscard]] Result<Optional<Frame>> unix_try_recv_locked(UnixSocketChannel* ch, Allocator* alloc) {
    if (ch->closed.load(MemoryOrder::Acquire) || ch->fd < 0) {
        return Error{ErrorCode::EndOfFile, 0};
    }

    {
        KEEL_TRY_ASSIGN(Optional<Frame> ready, ch->decoder.next_frame(alloc));
        if (ready.has_value()) return ready;
    }

    for (;;) {
        const isize n = ::recv(ch->fd, ch->read_scratch, UnixSocketChannel::kReadScratchBytes, 0);
        if (n > 0) {
            const Error ferr = ch->decoder.feed(ByteRef(ch->read_scratch, as<usize>(n)));
            if (ferr.is_err()) return ferr;
            KEEL_TRY_ASSIGN(Optional<Frame> ready, ch->decoder.next_frame(alloc));
            if (ready.has_value()) return ready;
            continue;
        }
        if (n == 0) {
            ch->peer_eof.store(true, MemoryOrder::Release);
            return Error{ErrorCode::EndOfFile, 0};
        }
        const i32 err = errno;
        if (err == EINTR) continue;
        if (err == EAGAIN
#if defined(EWOULDBLOCK) && EWOULDBLOCK != EAGAIN
            || err == EWOULDBLOCK
#endif
        ) {
            return Optional<Frame>{};
        }
        const Error mapped = map_errno(err);
        if (mapped.code == ErrorCode::EndOfFile) {
            ch->peer_eof.store(true, MemoryOrder::Release);
        }
        return mapped;
    }
}

Result<Optional<Frame>> unix_try_recv(IpcChannel::Impl* base, Allocator* alloc) {
    auto* ch = static_cast<UnixSocketChannel*>(base);
    LockGuard<Mutex> guard(ch->read_mutex);
    return unix_try_recv_locked(ch, alloc);
}

Result<Frame> unix_recv(IpcChannel::Impl* base, u64 timeout_ms, Allocator* alloc) {
    auto* ch = static_cast<UnixSocketChannel*>(base);
    LockGuard<Mutex> guard(ch->read_mutex);

    const u64 deadline_ns = detail::compute_deadline_ns(timeout_ms);

    for (;;) {
        auto try_res = unix_try_recv_locked(ch, alloc);
        if (try_res.is_err()) return try_res.error();
        if (try_res.value().has_value()) return keel::move(*try_res.value());

        if (timeout_ms == 0ULL) {
            return Error{ErrorCode::TimedOut, 0};
        }

        i32 poll_ms = -1;
        if (timeout_ms != detail::kInfiniteTimeout) {
            const u64 rem_ms = detail::remaining_ms_to(deadline_ns);
            if (rem_ms == 0ULL) return Error{ErrorCode::TimedOut, 0};
            poll_ms = as<i32>(min<u64>(rem_ms, as<u64>(Limits<i32>::kMax)));
        }

        pollfd pfds[2]{};
        pfds[0].fd = ch->fd;
        pfds[0].events = POLLIN;
        pfds[1].fd = ch->wake_fds[0];
        pfds[1].events = POLLIN;

        const i32 pr = ::poll(pfds, 2u, poll_ms);
        if (pr < 0) {
            if (errno == EINTR) continue;
            return map_errno(errno);
        }
        if (pr == 0) {
            return Error{ErrorCode::TimedOut, 0};
        }
        if ((pfds[1].revents & POLLIN) != 0 || ch->closed.load(MemoryOrder::Acquire)) {
            return Error{ErrorCode::EndOfFile, 0};
        }
    }
}

void unix_set_wake(IpcChannel::Impl* base, WakeCallback fn, void* user_data) noexcept {
    keel::unused(base, fn, user_data);
}

bool unix_is_open(const IpcChannel::Impl* base) noexcept {
    const auto* ch = static_cast<const UnixSocketChannel*>(base);
    return !ch->closed.load(MemoryOrder::Acquire) &&
           !ch->peer_eof.load(MemoryOrder::Acquire) &&
           ch->fd >= 0;
}

void unix_close(IpcChannel::Impl* base) noexcept {
    auto* ch = static_cast<UnixSocketChannel*>(base);
    if (ch->closed.exchange(true, MemoryOrder::AcqRel)) return;
    signal_wake_pipe(ch->wake_fds[1]);
    if (ch->fd >= 0) {
        ::shutdown(ch->fd, SHUT_RDWR);
    }
    LockGuard<Mutex> rg(ch->read_mutex);
    LockGuard<Mutex> wg(ch->write_mutex);
    if (ch->fd >= 0) {
        ::close(ch->fd);
        ch->fd = -1;
    }
}

void unix_destroy(IpcChannel::Impl* base) noexcept {
    auto* ch = static_cast<UnixSocketChannel*>(base);
    unix_close(base);
    Allocator* a = ch->alloc;
    a->destroy(ch);
}

const detail::ChannelOps kUnixOps = {
    &unix_send,
    &unix_recv,
    &unix_try_recv,
    &unix_set_wake,
    &unix_is_open,
    &unix_close,
    &unix_destroy,
};

[[nodiscard]] Result<IpcChannel> make_unix_channel(i32 fd, const ChannelOptions& opts, Allocator* alloc) {
    Allocator* a = alloc ? alloc : default_allocator();
    keel::discard(set_nonblocking(fd, true));
    keel::discard(fcntl(fd, F_SETFD, FD_CLOEXEC));
#if defined(SO_NOSIGPIPE)
    const i32 one = 1;
    keel::discard(::setsockopt(fd, SOL_SOCKET, SO_NOSIGPIPE, &one, sizeof(one)));
#endif
    auto* ch = a->create<UnixSocketChannel>(&kUnixOps, a, fd, opts);
    if (!create_wake_pipe(ch->wake_fds)) {
        const Error err = map_errno(errno);
        a->destroy(ch);
        return err;
    }
    return IpcChannel::Impl::wrap(ch);
}

struct UnixSocketListener : IpcListener::Impl {
    ChannelOptions opts{};
    String endpoint_str{};
    String socket_path{};
    Atomic<bool> closed{false};
    i32 fd = -1;
    i32 wake_fds[2]{-1, -1};
    Mutex accept_mutex{};

    UnixSocketListener(
        const detail::ListenerOps* o,
        Allocator* a,
        const ChannelOptions& co,
        String ep,
        String sp,
        i32 lfd
    ) noexcept
        : IpcListener::Impl(o, a),
          opts(co),
          endpoint_str(keel::move(ep)),
          socket_path(keel::move(sp)),
          fd(lfd) {}

    ~UnixSocketListener() noexcept {
        if (fd >= 0) {
            ::close(fd);
            fd = -1;
        }
        if (wake_fds[0] >= 0) {
            ::close(wake_fds[0]);
            wake_fds[0] = -1;
        }
        if (wake_fds[1] >= 0) {
            ::close(wake_fds[1]);
            wake_fds[1] = -1;
        }
    }
};

Result<IpcChannel> unix_listener_accept(IpcListener::Impl* base, u64 timeout_ms, Allocator* alloc) {
    auto* ln = static_cast<UnixSocketListener*>(base);
    LockGuard<Mutex> guard(ln->accept_mutex);
    const u64 deadline_ns = detail::compute_deadline_ns(timeout_ms);

    for (;;) {
        if (ln->closed.load(MemoryOrder::Acquire) || ln->fd < 0) {
            return Error{ErrorCode::EndOfFile, 0};
        }
        const i32 client_fd = ::accept(ln->fd, nullptr, nullptr);
        if (client_fd >= 0) {
            return make_unix_channel(client_fd, ln->opts, alloc ? alloc : ln->alloc);
        }
        const i32 err = errno;
        if (err == EINTR) continue;
        if (err != EAGAIN
#if defined(EWOULDBLOCK) && EWOULDBLOCK != EAGAIN
            && err != EWOULDBLOCK
#endif
        ) {
            return map_errno(err);
        }
        if (timeout_ms == 0ULL) {
            return Error{ErrorCode::TimedOut, 0};
        }

        i32 poll_ms = -1;
        if (timeout_ms != detail::kInfiniteTimeout) {
            const u64 rem_ms = detail::remaining_ms_to(deadline_ns);
            if (rem_ms == 0ULL) return Error{ErrorCode::TimedOut, 0};
            poll_ms = as<i32>(min<u64>(rem_ms, as<u64>(Limits<i32>::kMax)));
        }

        pollfd pfds[2]{};
        pfds[0].fd = ln->fd;
        pfds[0].events = POLLIN;
        pfds[1].fd = ln->wake_fds[0];
        pfds[1].events = POLLIN;
        const i32 pr = ::poll(pfds, 2u, poll_ms);
        if (pr < 0) {
            if (errno == EINTR) continue;
            return map_errno(errno);
        }
        if (pr == 0) {
            return Error{ErrorCode::TimedOut, 0};
        }
        if ((pfds[1].revents & POLLIN) != 0 || ln->closed.load(MemoryOrder::Acquire)) {
            return Error{ErrorCode::EndOfFile, 0};
        }
    }
}

bool unix_listener_is_open(const IpcListener::Impl* base) noexcept {
    const auto* ln = static_cast<const UnixSocketListener*>(base);
    return !ln->closed.load(MemoryOrder::Acquire) && ln->fd >= 0;
}

StringRef unix_listener_endpoint(const IpcListener::Impl* base) noexcept {
    const auto* ln = static_cast<const UnixSocketListener*>(base);
    return ln->endpoint_str.as_ref();
}

void unix_listener_close(IpcListener::Impl* base) noexcept {
    auto* ln = static_cast<UnixSocketListener*>(base);
    if (ln->closed.exchange(true, MemoryOrder::AcqRel)) return;
    signal_wake_pipe(ln->wake_fds[1]);
    LockGuard<Mutex> guard(ln->accept_mutex);
    if (ln->fd >= 0) {
        ::close(ln->fd);
        ln->fd = -1;
    }
    if (!ln->socket_path.empty()) {
        ::unlink(ln->socket_path.c_str());
    }
}

void unix_listener_destroy(IpcListener::Impl* base) noexcept {
    auto* ln = static_cast<UnixSocketListener*>(base);
    unix_listener_close(base);
    Allocator* a = ln->alloc;
    a->destroy(ln);
}

const detail::ListenerOps kUnixListenerOps = {
    &unix_listener_accept,
    &unix_listener_is_open,
    &unix_listener_endpoint,
    &unix_listener_close,
    &unix_listener_destroy,
};

[[nodiscard]] bool is_stale_unix_socket(const char* path, const sockaddr_un& addr) noexcept {
    struct stat st{};
    if (::lstat(path, &st) != 0 || !S_ISSOCK(st.st_mode)) {
        return false;
    }
    const i32 probe_fd = ::socket(AF_UNIX, SOCK_STREAM, 0);
    if (probe_fd < 0) return false;
    keel::discard(set_nonblocking(probe_fd, true));
    const i32 cr = ::connect(probe_fd, reinterpret_cast<const sockaddr*>(&addr), sizeof(addr));
    const i32 err = errno;
    ::close(probe_fd);
    if (cr == 0) return false;
    return err == ECONNREFUSED || err == ENOENT;
}

} // namespace

namespace detail {

Result<IpcChannel> connect_os_channel(StringRef endpoint, const ChannelOptions& opts, Allocator* alloc) {
    Allocator* a = alloc ? alloc : default_allocator();
    const String sock_path = format_unix_socket_path(endpoint, a);
    sockaddr_un addr{};
    if (sock_path.size() >= sizeof(addr.sun_path)) {
        return Error{ErrorCode::InvalidArgument, 0};
    }
    addr.sun_family = AF_UNIX;
    mem_copy(addr.sun_path, sock_path.data(), sock_path.size());
    addr.sun_path[sock_path.size()] = '\0';

    const u64 deadline_ns = compute_deadline_ns(opts.connect_timeout_ms);
    for (;;) {
        const i32 fd = ::socket(AF_UNIX, SOCK_STREAM, 0);
        if (fd < 0) return map_errno(errno);

        if (::connect(fd, reinterpret_cast<const sockaddr*>(&addr), sizeof(addr)) == 0) {
            return make_unix_channel(fd, opts, a);
        }
        const i32 err = errno;
        ::close(fd);
        if (err == ENOENT || err == ECONNREFUSED) {
            const u64 rem = remaining_ms_to(deadline_ns);
            if (rem == 0ULL) {
                return map_errno(err);
            }
            sleep_ms(1u);
            continue;
        }
        return map_errno(err);
    }
}

Result<IpcListener> bind_os_listener(StringRef endpoint, const ChannelOptions& opts, Allocator* alloc) {
    Allocator* a = alloc ? alloc : default_allocator();
    String sock_path = format_unix_socket_path(endpoint, a);
    sockaddr_un addr{};
    if (sock_path.size() >= sizeof(addr.sun_path)) {
        return Error{ErrorCode::InvalidArgument, 0};
    }

    const i32 fd = ::socket(AF_UNIX, SOCK_STREAM, 0);
    if (fd < 0) return map_errno(errno);

    keel::discard(set_nonblocking(fd, true));
    keel::discard(fcntl(fd, F_SETFD, FD_CLOEXEC));

    addr.sun_family = AF_UNIX;
    mem_copy(addr.sun_path, sock_path.data(), sock_path.size());
    addr.sun_path[sock_path.size()] = '\0';

    if (::bind(fd, reinterpret_cast<const sockaddr*>(&addr), sizeof(addr)) != 0) {
        const i32 bind_err = errno;
        if (bind_err == EADDRINUSE && is_stale_unix_socket(sock_path.c_str(), addr)) {
            keel::discard(::unlink(sock_path.c_str()));
            if (::bind(fd, reinterpret_cast<const sockaddr*>(&addr), sizeof(addr)) != 0) {
                const Error err = map_errno(errno);
                ::close(fd);
                return err;
            }
        } else {
            const Error err = map_errno(bind_err);
            ::close(fd);
            return err;
        }
    }

    if (::listen(fd, 16) != 0) {
        const Error err = map_errno(errno);
        ::close(fd);
        ::unlink(sock_path.c_str());
        return err;
    }

    String ep_copy = sock_path.clone(a);
    auto* ln = a->create<UnixSocketListener>(
        &kUnixListenerOps,
        a,
        opts,
        keel::move(ep_copy),
        keel::move(sock_path),
        fd
    );
    if (!create_wake_pipe(ln->wake_fds)) {
        const Error err = map_errno(errno);
        ::unlink(ln->socket_path.c_str());
        a->destroy(ln);
        return err;
    }
    return IpcListener::Impl::wrap(ln);
}

} // namespace detail

} // namespace keel::ipc

#endif // !_WIN32 && !__EMSCRIPTEN__
