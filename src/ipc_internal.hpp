#pragma once

#include "keel/ipc.h"
#include "keel/time.h"

namespace keel::ipc::detail {

inline constexpr u64 kInfiniteTimeout = Limits<u64>::kMax;
inline constexpr u64 kShmMagic = 0x314D48534C45454BULL; // "KEELSHM1" in little-endian
inline constexpr usize kShmHeaderBytes = kSimdAlign;     // 64-byte SIMD-aligned user data()

struct ChannelOps {
    Error (*send_frame)(IpcChannel::Impl* self, u16 msg_type, u32 request_id, ByteRef payload);
    Result<Frame> (*recv_frame)(IpcChannel::Impl* self, u64 timeout_ms, Allocator* alloc);
    Result<Optional<Frame>> (*try_recv_frame)(IpcChannel::Impl* self, Allocator* alloc);
    void (*set_wake)(IpcChannel::Impl* self, WakeCallback fn, void* user_data) noexcept;
    bool (*is_open)(const IpcChannel::Impl* self) noexcept;
    void (*close)(IpcChannel::Impl* self) noexcept;
    void (*destroy)(IpcChannel::Impl* self) noexcept;
    void (*signal_interrupt)(IpcChannel::Impl* self) noexcept;
    bool (*poll_interrupt)(IpcChannel::Impl* self) noexcept;
};

struct ListenerOps {
    Result<IpcChannel> (*accept_conn)(IpcListener::Impl* self, u64 timeout_ms, Allocator* alloc);
    bool (*is_open)(const IpcListener::Impl* self) noexcept;
    StringRef (*endpoint)(const IpcListener::Impl* self) noexcept;
    void (*close)(IpcListener::Impl* self) noexcept;
    void (*destroy)(IpcListener::Impl* self) noexcept;
};

} // namespace keel::ipc::detail

namespace keel::ipc {

struct IpcChannel::Impl {
    const detail::ChannelOps* ops = nullptr;
    Allocator* alloc = nullptr;

    constexpr Impl(const detail::ChannelOps* o, Allocator* a) noexcept : ops(o), alloc(a) {}

    [[nodiscard]] static IpcChannel wrap(Impl* impl) noexcept { return IpcChannel(impl); }
};

struct IpcListener::Impl {
    const detail::ListenerOps* ops = nullptr;
    Allocator* alloc = nullptr;

    constexpr Impl(const detail::ListenerOps* o, Allocator* a) noexcept : ops(o), alloc(a) {}

    [[nodiscard]] static IpcListener wrap(Impl* impl) noexcept { return IpcListener(impl); }
};

} // namespace keel::ipc

namespace keel::ipc::detail {

[[nodiscard]] inline u64 compute_deadline_ns(u64 timeout_ms) noexcept {
    if (timeout_ms == kInfiniteTimeout) return Limits<u64>::kMax;
    const u64 now = monotonic_ns();
    const u64 max_add_ms = (Limits<u64>::kMax - now) / 1000000ULL;
    if (timeout_ms >= max_add_ms) return Limits<u64>::kMax;
    return now + timeout_ms * 1000000ULL;
}

[[nodiscard]] inline u64 remaining_ms_to(u64 deadline_ns) noexcept {
    if (deadline_ns == Limits<u64>::kMax) return kInfiniteTimeout;
    const u64 now = monotonic_ns();
    if (now >= deadline_ns) return 0ULL;
    const u64 diff = deadline_ns - now;
    if (diff > Limits<u64>::kMax - 999999ULL) return diff / 1000000ULL;
    return (diff + 999999ULL) / 1000000ULL;
}

[[nodiscard]] String sanitize_name(StringRef raw, Allocator* alloc);

template <typename WriteFn>
[[nodiscard]] Error send_framed_packet(
    const ChannelOptions& opts,
    u16 msg_type,
    u32 request_id,
    ByteRef payload,
    WriteFn&& write_all
) {
    if (payload.size() > opts.max_payload_bytes ||
        payload.size() > as<usize>(Limits<u32>::kMax)) {
        return Error{ErrorCode::Overflow, 0};
    }

    FrameHeader hdr{};
    hdr.magic = opts.magic;
    hdr.version = kProtocolVersion;
    hdr.msg_type = msg_type;
    hdr.request_id = request_id;
    hdr.payload_size = as<u32>(payload.size());

    u8 hdr_bytes[kFrameHeaderBytes]{};
    encode_frame_header(hdr, hdr_bytes);

    if (payload.size() <= 4096u) {
        u8 combined[kFrameHeaderBytes + 4096u]{};
        mem_copy(combined, hdr_bytes, kFrameHeaderBytes);
        if (!payload.empty()) {
            mem_copy(combined + kFrameHeaderBytes, payload.data(), payload.size());
        }
        return write_all(ByteRef(combined, kFrameHeaderBytes + payload.size()));
    }

    const Error h_err = write_all(ByteRef(hdr_bytes, kFrameHeaderBytes));
    if (h_err.is_err()) return h_err;
    return write_all(payload);
}

[[nodiscard]] Result<IpcChannel> connect_os_channel(
    StringRef endpoint,
    const ChannelOptions& opts,
    Allocator* alloc
);

[[nodiscard]] Result<IpcListener> bind_os_listener(
    StringRef endpoint,
    const ChannelOptions& opts,
    Allocator* alloc
);

[[nodiscard]] Result<IpcChannel> spawn_wasm_worker_channel(
    StringRef worker_script_url,
    const ChannelOptions& opts,
    Allocator* alloc
);

[[nodiscard]] Result<IpcChannel> bind_wasm_worker_channel(
    const ChannelOptions& opts,
    Allocator* alloc
);

} // namespace keel::ipc::detail
