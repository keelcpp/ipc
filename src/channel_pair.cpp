#include "ipc_internal.hpp"

#include "keel/atomic.h"
#include "keel/ring.h"
#include "keel/sync.h"

namespace keel::ipc {

namespace {

struct PairQueue {
    Mutex mutex{};
    CondVar cv{};
    Ring<Frame> queue{};
    bool closed = false;
    Atomic<bool> interrupt{false};
    WakeCallback on_wake = nullptr;
    void* wake_user_data = nullptr;

    PairQueue(Allocator* a, WakeCallback wake_fn, void* wake_ud) noexcept
        : queue(a), on_wake(wake_fn), wake_user_data(wake_ud) {}
};

struct PairShared {
    Allocator* alloc = nullptr;
    Atomic<u32> ref_count{2u};
    ChannelOptions opts{};
    PairQueue q_ab;
    PairQueue q_ba;

    PairShared(Allocator* a, const ChannelOptions& o) noexcept
        : alloc(a),
          opts(o),
          q_ab(a, o.on_wake, o.wake_user_data),
          q_ba(a, o.on_wake, o.wake_user_data) {}

    void release() noexcept {
        if (ref_count.fetch_sub(1u, MemoryOrder::AcqRel) == 1u) {
            Allocator* a = alloc;
            a->destroy(this);
        }
    }
};

struct PairEnd : IpcChannel::Impl {
    PairShared* shared = nullptr;
    bool is_a = true;
    Atomic<bool> closed{false};
    Atomic<bool> peer_eof{false};

    PairEnd(const detail::ChannelOps* ops, Allocator* a, PairShared* s, bool a_side) noexcept
        : IpcChannel::Impl(ops, a), shared(s), is_a(a_side) {}

    PairQueue& tx_queue() noexcept { return is_a ? shared->q_ab : shared->q_ba; }
    PairQueue& rx_queue() noexcept { return is_a ? shared->q_ba : shared->q_ab; }
};

Error pair_send(IpcChannel::Impl* base, u16 msg_type, u32 request_id, ByteRef payload) {
    auto* end = static_cast<PairEnd*>(base);
    if (end->closed.load(MemoryOrder::Acquire)) {
        return Error{ErrorCode::EndOfFile, 0};
    }
    if (payload.size() > end->shared->opts.max_payload_bytes ||
        payload.size() > as<usize>(Limits<u32>::kMax)) {
        return Error{ErrorCode::Overflow, 0};
    }
    Array<u8> copy(end->shared->alloc);
    if (!payload.empty()) {
        copy.append(payload);
    }
    Frame f(msg_type, request_id, keel::move(copy), kProtocolVersion);

    PairQueue& tx = end->tx_queue();
    WakeCallback wake_fn = nullptr;
    void* wake_ud = nullptr;
    {
        LockGuard<Mutex> guard(tx.mutex);
        if (tx.closed || end->closed.load(MemoryOrder::Acquire)) {
            return Error{ErrorCode::EndOfFile, 0};
        }
        tx.queue.push_back(keel::move(f));
        wake_fn = tx.on_wake;
        wake_ud = tx.wake_user_data;
        tx.cv.notify_one();
    }
    if (wake_fn) {
        wake_fn(wake_ud);
    }
    return Error::ok();
}

Result<Optional<Frame>> pair_try_recv(IpcChannel::Impl* base, Allocator* alloc) {
    auto* end = static_cast<PairEnd*>(base);
    PairQueue& rx = end->rx_queue();
    LockGuard<Mutex> guard(rx.mutex);
    if (!rx.queue.empty()) {
        Frame f = keel::move(rx.queue.front());
        rx.queue.pop_front();
        if (alloc && alloc != end->shared->alloc) {
            return Optional<Frame>(f.clone(alloc));
        }
        return Optional<Frame>(keel::move(f));
    }
    if (rx.closed || end->closed.load(MemoryOrder::Acquire)) {
        end->peer_eof.store(true, MemoryOrder::Release);
        return Error{ErrorCode::EndOfFile, 0};
    }
    return Optional<Frame>{};
}

Result<Frame> pair_recv(IpcChannel::Impl* base, u64 timeout_ms, Allocator* alloc) {
    auto* end = static_cast<PairEnd*>(base);
    PairQueue& rx = end->rx_queue();
    UniqueLock<Mutex> lock(rx.mutex);

    auto ready = [&]() -> bool {
        return !rx.queue.empty() || rx.closed || end->closed.load(MemoryOrder::Acquire);
    };

    if (!ready()) {
        if (timeout_ms == 0ULL) {
            return Error{ErrorCode::TimedOut, 0};
        }
        if (timeout_ms == detail::kInfiniteTimeout) {
            rx.cv.wait(lock, ready);
        } else {
            if (!rx.cv.wait_for_ms(lock, timeout_ms, ready)) {
                return Error{ErrorCode::TimedOut, 0};
            }
        }
    }

    if (!rx.queue.empty()) {
        Frame f = keel::move(rx.queue.front());
        rx.queue.pop_front();
        if (alloc && alloc != end->shared->alloc) {
            return f.clone(alloc);
        }
        return f;
    }
    end->peer_eof.store(true, MemoryOrder::Release);
    return Error{ErrorCode::EndOfFile, 0};
}

void pair_set_wake(IpcChannel::Impl* base, WakeCallback fn, void* user_data) noexcept {
    auto* end = static_cast<PairEnd*>(base);
    PairQueue& rx = end->rx_queue();
    LockGuard<Mutex> guard(rx.mutex);
    rx.on_wake = fn;
    rx.wake_user_data = user_data;
}

bool pair_is_open(const IpcChannel::Impl* base) noexcept {
    const auto* end = static_cast<const PairEnd*>(base);
    return !end->closed.load(MemoryOrder::Acquire) && !end->peer_eof.load(MemoryOrder::Acquire);
}

void pair_close(IpcChannel::Impl* base) noexcept {
    auto* end = static_cast<PairEnd*>(base);
    if (end->closed.exchange(true, MemoryOrder::AcqRel)) return;

    WakeCallback tx_wake = nullptr;
    void* tx_ud = nullptr;
    {
        PairQueue& tx = end->tx_queue();
        LockGuard<Mutex> guard(tx.mutex);
        tx.closed = true;
        tx_wake = tx.on_wake;
        tx_ud = tx.wake_user_data;
        tx.cv.notify_all();
    }

    WakeCallback rx_wake = nullptr;
    void* rx_ud = nullptr;
    {
        PairQueue& rx = end->rx_queue();
        LockGuard<Mutex> guard(rx.mutex);
        rx.closed = true;
        rx_wake = rx.on_wake;
        rx_ud = rx.wake_user_data;
        rx.cv.notify_all();
    }

    if (tx_wake) tx_wake(tx_ud);
    if (rx_wake) rx_wake(rx_ud);
}

void pair_destroy(IpcChannel::Impl* base) noexcept {
    auto* end = static_cast<PairEnd*>(base);
    pair_close(base);
    PairShared* shared = end->shared;
    Allocator* a = end->alloc;
    a->destroy(end);
    shared->release();
}

void pair_signal_interrupt(IpcChannel::Impl* base) noexcept {
    auto* end = static_cast<PairEnd*>(base);
    PairQueue& tx = end->tx_queue();
    WakeCallback wake_fn = nullptr;
    void* wake_ud = nullptr;
    {
        LockGuard<Mutex> guard(tx.mutex);
        tx.interrupt.store(true, MemoryOrder::Release);
        wake_fn = tx.on_wake;
        wake_ud = tx.wake_user_data;
        tx.cv.notify_one();
    }
    if (wake_fn) {
        wake_fn(wake_ud);
    }
}

bool pair_poll_interrupt(IpcChannel::Impl* base) noexcept {
    auto* end = static_cast<PairEnd*>(base);
    return end->rx_queue().interrupt.exchange(false, MemoryOrder::AcqRel);
}

const detail::ChannelOps kPairOps = {
    &pair_send,
    &pair_recv,
    &pair_try_recv,
    &pair_set_wake,
    &pair_is_open,
    &pair_close,
    &pair_destroy,
    &pair_signal_interrupt,
    &pair_poll_interrupt,
};

} // namespace

Result<Pair<IpcChannel, IpcChannel>> IpcChannel::create_pair(const ChannelOptions& opts, Allocator* alloc) {
    Allocator* a = alloc ? alloc : default_allocator();
    auto* shared = a->create<PairShared>(a, opts);
    auto* end_a = a->create<PairEnd>(&kPairOps, a, shared, true);
    auto* end_b = a->create<PairEnd>(&kPairOps, a, shared, false);
    return Pair<IpcChannel, IpcChannel>{IpcChannel::Impl::wrap(end_a), IpcChannel::Impl::wrap(end_b)};
}

#if defined(KEEL_FREESTANDING)
namespace detail {

Result<IpcChannel> connect_os_channel(StringRef endpoint, const ChannelOptions& opts, Allocator* alloc) {
    keel::unused(endpoint, opts, alloc);
    return Error{ErrorCode::NotSupported, 0};
}

Result<IpcListener> bind_os_listener(StringRef endpoint, const ChannelOptions& opts, Allocator* alloc) {
    keel::unused(endpoint, opts, alloc);
    return Error{ErrorCode::NotSupported, 0};
}

} // namespace detail
#endif

} // namespace keel::ipc
