#pragma once

#include "keel/array.h"
#include "keel/bits.h"
#include "keel/core.h"
#include "keel/error.h"
#include "keel/memory.h"
#include "keel/optional.h"
#include "keel/ref.h"
#include "keel/result.h"
#include "keel/smart_ptr.h"
#include "keel/string.h"

namespace keel {
template <typename T>
    requires IsFloatingPoint<T>
struct Complex;
} // namespace keel

namespace keel::ipc {

// ============================================================================
// 1. Binary Framing Protocol (16-byte Little-Endian Header + Stream Decoder)
// ============================================================================

inline constexpr u32 kDefaultMagic = 0x4350494Bu; // 'KIPC' in little-endian
inline constexpr u16 kProtocolVersion = 1u;
inline constexpr usize kFrameHeaderBytes = 16u;
inline constexpr usize kDefaultMaxPayloadBytes = 64u * 1024u * 1024u;

struct FrameHeader {
    u32 magic = kDefaultMagic;
    u16 version = kProtocolVersion;
    u16 msg_type = 0;
    u32 request_id = 0;
    u32 payload_size = 0;

    [[nodiscard]] constexpr bool operator==(const FrameHeader& other) const noexcept = default;
};

constexpr void encode_frame_header(const FrameHeader& hdr, u8 out[kFrameHeaderBytes]) noexcept {
    write_le32(out + 0u, hdr.magic);
    write_le16(out + 4u, hdr.version);
    write_le16(out + 6u, hdr.msg_type);
    write_le32(out + 8u, hdr.request_id);
    write_le32(out + 12u, hdr.payload_size);
}

[[nodiscard]] constexpr FrameHeader decode_frame_header(const u8 in[kFrameHeaderBytes]) noexcept {
    FrameHeader hdr{};
    hdr.magic = read_le32(in + 0u);
    hdr.version = read_le16(in + 4u);
    hdr.msg_type = read_le16(in + 6u);
    hdr.request_id = read_le32(in + 8u);
    hdr.payload_size = read_le32(in + 12u);
    return hdr;
}

struct Frame {
    u16 msg_type = 0;
    u16 version = kProtocolVersion;
    u32 request_id = 0;
    Array<u8> payload{};

    Frame() noexcept = default;
    explicit Frame(Allocator* alloc) noexcept : payload(alloc) {}
    Frame(u16 type, u32 req_id, Array<u8> data, u16 ver = kProtocolVersion) noexcept
        : msg_type(type), version(ver), request_id(req_id), payload(keel::move(data)) {}

    Frame(const Frame&) = delete;
    Frame& operator=(const Frame&) = delete;
    Frame(Frame&&) noexcept = default;
    Frame& operator=(Frame&&) noexcept = default;

    [[nodiscard]] Frame clone(Allocator* alloc = nullptr) const {
        return Frame(msg_type, request_id, payload.clone(alloc), version);
    }

    [[nodiscard]] ByteRef bytes() const noexcept KEEL_LIFETIMEBOUND { return payload.as_ref(); }
};

class FrameStreamDecoder {
public:
    explicit FrameStreamDecoder(
        usize max_payload_bytes = kDefaultMaxPayloadBytes,
        u32 expected_magic = kDefaultMagic,
        Allocator* alloc = nullptr
    ) noexcept
        : m_alloc(alloc ? alloc : default_allocator()),
          m_max_payload_bytes(max_payload_bytes),
          m_expected_magic(expected_magic),
          m_buf(m_alloc) {}

    [[nodiscard]] Error feed(ByteRef chunk);
    [[nodiscard]] Result<Optional<Frame>> next_frame(Allocator* alloc = nullptr);
    void reset() noexcept;

    [[nodiscard]] Error error() const noexcept { return m_sticky_error; }
    [[nodiscard]] usize buffered_bytes() const noexcept {
        return (m_buf.size() >= m_read_offset) ? (m_buf.size() - m_read_offset) : 0u;
    }

private:
    void compact_if_needed() noexcept;

    Allocator* m_alloc = nullptr;
    usize m_max_payload_bytes = kDefaultMaxPayloadBytes;
    u32 m_expected_magic = kDefaultMagic;
    Array<u8> m_buf{};
    usize m_read_offset = 0;
    Error m_sticky_error = Error::ok();
};

// ============================================================================
// 2. Binary Wire Packing (WireWriter / WireReader)
// ============================================================================

template <typename T>
inline constexpr bool IsWireSafe =
    IsTriviallyCopyable<T> && !IsPointer<T> && !IsSame<RemoveCv<T>, bool> &&
    (__has_unique_object_representations(RemoveCv<T>) ||
     IsSame<RemoveCv<T>, f32> || IsSame<RemoveCv<T>, f64> ||
     IsSame<RemoveCv<T>, Complex<f32>> || IsSame<RemoveCv<T>, Complex<f64>>);

class WireWriter {
public:
    WireWriter() noexcept = default;
    explicit WireWriter(Allocator* alloc) noexcept : m_buf(alloc) {}

    void reserve(usize bytes) { m_buf.reserve(bytes); }
    void clear() noexcept {
        m_buf.clear();
        m_error = Error::ok();
    }

    [[nodiscard]] bool has_error() const noexcept { return m_error.is_err(); }
    [[nodiscard]] Error error() const noexcept { return m_error; }
    [[nodiscard]] usize size() const noexcept { return m_buf.size(); }
    [[nodiscard]] ByteRef bytes() const noexcept KEEL_LIFETIMEBOUND { return m_buf.as_ref(); }

    void write_u8(u8 v) {
        if (m_error.is_err()) return;
        m_buf.push_back(v);
    }

    void write_i8(i8 v) { write_u8(as<u8>(v)); }
    void write_bool(bool v) { write_u8(v ? u8{1} : u8{0}); }

    void write_u16(u16 v) {
        u8 raw[2]{};
        write_le16(raw, v);
        write_bytes(ByteRef(raw, 2u));
    }

    void write_i16(i16 v) { write_u16(as<u16>(v)); }

    void write_u32(u32 v) {
        u8 raw[4]{};
        write_le32(raw, v);
        write_bytes(ByteRef(raw, 4u));
    }

    void write_i32(i32 v) { write_u32(as<u32>(v)); }

    void write_u64(u64 v) {
        u8 raw[8]{};
        write_le64(raw, v);
        write_bytes(ByteRef(raw, 8u));
    }

    void write_i64(i64 v) { write_u64(as<u64>(v)); }
    void write_f32(f32 v) { write_u32(keel::bit_cast<u32>(v)); }
    void write_f64(f64 v) { write_u64(keel::bit_cast<u64>(v)); }

    void write_bytes(ByteRef data) {
        if (m_error.is_err() || data.empty()) return;
        m_buf.append(data);
    }

    void write_blob(ByteRef data) {
        if (m_error.is_err()) return;
        if (data.size() > as<usize>(Limits<u32>::kMax)) {
            m_error = Error{ErrorCode::Overflow, 0};
            return;
        }
        write_u32(as<u32>(data.size()));
        write_bytes(data);
    }

    void write_str(StringRef s) {
        write_blob(ByteRef(reinterpret_cast<const u8*>(s.data()), s.size()));
    }

    template <typename T>
        requires IsWireSafe<T>
    void write_pod(const T& value) {
        write_bytes(ByteRef(reinterpret_cast<const u8*>(addressof(value)), sizeof(T)));
    }

    template <typename T>
        requires IsWireSafe<T>
    void write_slice(ArrayRef<T> items) {
        if (m_error.is_err()) return;
        if (items.size() > as<usize>(Limits<u32>::kMax)) {
            m_error = Error{ErrorCode::Overflow, 0};
            return;
        }
        const Optional<usize> byte_count = checked_mul<usize>(items.size(), sizeof(T));
        if (!byte_count.has_value()) {
            m_error = Error{ErrorCode::Overflow, 0};
            return;
        }
        write_u32(as<u32>(items.size()));
        write_bytes(items.as_bytes());
    }

    template <typename R>
        requires(!IsSame<RemoveCvRef<R>, ByteRef> && !IsSame<RemoveCvRef<R>, StringRef> &&
                 requires(const R& r) {
                     r.data();
                     r.size();
                 })
    void write_slice(const R& range) {
        using Elem = RemoveCv<RemovePointer<Decay<decltype(range.data())>>>;
        static_assert(IsWireSafe<Elem>, "write_slice requires wire-safe elements without uninitialized padding");
        write_slice(ArrayRef<Elem>(range.data(), as<usize>(range.size())));
    }

    [[nodiscard]] Result<Array<u8>> finish() noexcept {
        if (m_error.is_err()) return m_error;
        Array<u8> out = keel::move(m_buf);
        m_error = Error::ok();
        return out;
    }

    [[nodiscard]] Result<Frame> finish_frame(u16 msg_type, u32 request_id = 0) noexcept {
        if (m_error.is_err()) return m_error;
        if (m_buf.size() > as<usize>(Limits<u32>::kMax)) {
            return Error{ErrorCode::Overflow, 0};
        }
        Frame frame(msg_type, request_id, keel::move(m_buf), kProtocolVersion);
        m_error = Error::ok();
        return frame;
    }

private:
    Array<u8> m_buf{};
    Error m_error = Error::ok();
};

class WireReader {
public:
    constexpr WireReader() noexcept = default;
    constexpr explicit WireReader(ByteRef data) noexcept : m_data(data), m_pos(0) {}

    [[nodiscard]] constexpr usize offset() const noexcept { return m_pos; }
    [[nodiscard]] constexpr usize remaining() const noexcept {
        return (m_data.size() >= m_pos) ? (m_data.size() - m_pos) : 0u;
    }
    [[nodiscard]] constexpr bool eof() const noexcept { return remaining() == 0u; }

    [[nodiscard]] constexpr Error skip(usize count) noexcept {
        if (remaining() < count) return Error{ErrorCode::EndOfFile, 0};
        m_pos += count;
        return Error::ok();
    }

    [[nodiscard]] Result<ByteRef> read_bytes(usize count) noexcept {
        if (remaining() < count) return Error{ErrorCode::EndOfFile, 0};
        const ByteRef slice = m_data.slice(m_pos, count);
        m_pos += count;
        return slice;
    }

    [[nodiscard]] Result<u8> read_u8() noexcept {
        const Result<ByteRef> b = read_bytes(1u);
        if (!b.is_ok()) [[unlikely]] return b.error();
        return (*b)[0];
    }

    [[nodiscard]] Result<i8> read_i8() noexcept {
        const Result<u8> v = read_u8();
        if (!v.is_ok()) [[unlikely]] return v.error();
        return as<i8>(*v);
    }

    [[nodiscard]] Result<bool> read_bool() noexcept {
        const Result<u8> v = read_u8();
        if (!v.is_ok()) [[unlikely]] return v.error();
        if (*v > u8{1}) return Error{ErrorCode::InvalidData, 0};
        return *v != u8{0};
    }

    [[nodiscard]] Result<u16> read_u16() noexcept {
        const Result<ByteRef> b = read_bytes(2u);
        if (!b.is_ok()) [[unlikely]] return b.error();
        return read_le16(b->data());
    }

    [[nodiscard]] Result<i16> read_i16() noexcept {
        const Result<u16> v = read_u16();
        if (!v.is_ok()) [[unlikely]] return v.error();
        return as<i16>(*v);
    }

    [[nodiscard]] Result<u32> read_u32() noexcept {
        const Result<ByteRef> b = read_bytes(4u);
        if (!b.is_ok()) [[unlikely]] return b.error();
        return read_le32(b->data());
    }

    [[nodiscard]] Result<i32> read_i32() noexcept {
        const Result<u32> v = read_u32();
        if (!v.is_ok()) [[unlikely]] return v.error();
        return as<i32>(*v);
    }

    [[nodiscard]] Result<u64> read_u64() noexcept {
        const Result<ByteRef> b = read_bytes(8u);
        if (!b.is_ok()) [[unlikely]] return b.error();
        return read_le64(b->data());
    }

    [[nodiscard]] Result<i64> read_i64() noexcept {
        const Result<u64> v = read_u64();
        if (!v.is_ok()) [[unlikely]] return v.error();
        return as<i64>(*v);
    }

    [[nodiscard]] Result<f32> read_f32() noexcept {
        const Result<u32> bits = read_u32();
        if (!bits.is_ok()) [[unlikely]] return bits.error();
        return keel::bit_cast<f32>(*bits);
    }

    [[nodiscard]] Result<f64> read_f64() noexcept {
        const Result<u64> bits = read_u64();
        if (!bits.is_ok()) [[unlikely]] return bits.error();
        return keel::bit_cast<f64>(*bits);
    }

    [[nodiscard]] Result<ByteRef> read_blob() noexcept {
        const Result<u32> len = read_u32();
        if (!len.is_ok()) [[unlikely]] return len.error();
        return read_bytes(as<usize>(*len));
    }

    [[nodiscard]] Result<StringRef> read_str() noexcept {
        const Result<ByteRef> b = read_blob();
        if (!b.is_ok()) [[unlikely]] return b.error();
        return StringRef(reinterpret_cast<const char*>(b->data()), b->size());
    }

    [[nodiscard]] Result<ByteRef> read_raw_slice_bytes(usize elem_size, u32& out_count) noexcept {
        const Result<u32> count = read_u32();
        if (!count.is_ok()) [[unlikely]] return count.error();
        const Optional<usize> total = checked_mul<usize>(as<usize>(*count), elem_size);
        if (!total.has_value()) return Error{ErrorCode::Overflow, 0};
        const Result<ByteRef> raw = read_bytes(*total);
        if (!raw.is_ok()) [[unlikely]] return raw.error();
        out_count = *count;
        return *raw;
    }

    template <typename T>
        requires IsWireSafe<T>
    [[nodiscard]] Result<T> read_pod() noexcept {
        const Result<ByteRef> raw = read_bytes(sizeof(T));
        if (!raw.is_ok()) [[unlikely]] return raw.error();
        T out{};
        if constexpr (sizeof(T) > 0u) {
            mem_copy(addressof(out), raw->data(), sizeof(T));
        }
        return out;
    }

    template <typename T>
        requires IsWireSafe<T>
    [[nodiscard]] Result<Array<T>> read_array(Allocator* alloc = nullptr) {
        u32 count = 0;
        const Result<ByteRef> raw = read_raw_slice_bytes(sizeof(T), count);
        if (!raw.is_ok()) [[unlikely]] return raw.error();
        Array<T> out(alloc);
        if (count > 0u) {
            out.resize(as<usize>(count));
            mem_copy(out.data(), raw->data(), raw->size());
        }
        return out;
    }

private:
    ByteRef m_data{};
    usize m_pos = 0;
};

// ============================================================================
// 3. Full-Duplex Framed Channels (Named Pipes / UNIX Sockets / WebWorker / Pair)
// ============================================================================

using WakeCallback = void (*)(void* user_data);

struct ChannelOptions {
    usize max_payload_bytes = kDefaultMaxPayloadBytes;
    u32 magic = kDefaultMagic;
    u32 connect_timeout_ms = 5000u;
    WakeCallback on_wake = nullptr;
    void* wake_user_data = nullptr;
};

[[nodiscard]] String make_unique_endpoint(StringRef prefix = "keel-ipc", Allocator* alloc = nullptr);

class IpcChannel {
public:
    struct Impl;

    IpcChannel() noexcept = default;
    ~IpcChannel() noexcept;

    IpcChannel(const IpcChannel&) = delete;
    IpcChannel& operator=(const IpcChannel&) = delete;
    IpcChannel(IpcChannel&& other) noexcept : m_impl(other.m_impl) { other.m_impl = nullptr; }
    IpcChannel& operator=(IpcChannel&& other) noexcept;

    [[nodiscard]] static Result<Pair<IpcChannel, IpcChannel>> create_pair(
        const ChannelOptions& opts = {},
        Allocator* alloc = nullptr
    );

    [[nodiscard]] static Result<IpcChannel> connect(
        StringRef endpoint,
        const ChannelOptions& opts = {},
        Allocator* alloc = nullptr
    );

    [[nodiscard]] static Result<IpcChannel> spawn_web_worker(
        StringRef worker_script_url,
        const ChannelOptions& opts = {},
        Allocator* alloc = nullptr
    );

    [[nodiscard]] static Result<IpcChannel> bind_web_worker_scope(
        const ChannelOptions& opts = {},
        Allocator* alloc = nullptr
    );

    [[nodiscard]] bool is_open() const noexcept;
    [[nodiscard]] explicit operator bool() const noexcept { return is_open(); }

    [[nodiscard]] Error send(u16 msg_type, u32 request_id = 0, ByteRef payload = {});
    [[nodiscard]] Error send(const Frame& frame);

    [[nodiscard]] Result<Frame> recv(Allocator* alloc = nullptr);
    [[nodiscard]] Result<Frame> recv_timeout(u64 timeout_ms, Allocator* alloc = nullptr);
    [[nodiscard]] Result<Optional<Frame>> try_recv(Allocator* alloc = nullptr);

    void set_wake_callback(WakeCallback fn, void* user_data = nullptr) noexcept;
    void signal_interrupt() noexcept;
    [[nodiscard]] bool poll_interrupt() noexcept;
    void close() noexcept;

private:
    friend struct Impl;
    friend class IpcListener;
    explicit IpcChannel(Impl* impl) noexcept : m_impl(impl) {}

    Impl* m_impl = nullptr;
};

class IpcListener {
public:
    struct Impl;

    IpcListener() noexcept = default;
    ~IpcListener() noexcept;

    IpcListener(const IpcListener&) = delete;
    IpcListener& operator=(const IpcListener&) = delete;
    IpcListener(IpcListener&& other) noexcept : m_impl(other.m_impl) { other.m_impl = nullptr; }
    IpcListener& operator=(IpcListener&& other) noexcept;

    [[nodiscard]] static Result<IpcListener> bind(
        StringRef endpoint,
        const ChannelOptions& opts = {},
        Allocator* alloc = nullptr
    );

    [[nodiscard]] bool is_open() const noexcept;
    [[nodiscard]] explicit operator bool() const noexcept { return is_open(); }
    [[nodiscard]] StringRef endpoint() const noexcept KEEL_LIFETIMEBOUND;

    [[nodiscard]] Result<IpcChannel> accept(Allocator* alloc = nullptr);
    [[nodiscard]] Result<IpcChannel> accept_timeout(u64 timeout_ms, Allocator* alloc = nullptr);

    void close() noexcept;

private:
    friend struct Impl;
    explicit IpcListener(Impl* impl) noexcept : m_impl(impl) {}

    Impl* m_impl = nullptr;
};

// ============================================================================
// 4. Named Shared Memory Regions (RAM-backed, 64-byte SIMD aligned)
// ============================================================================

enum class ShmAccess : u8 {
    ReadOnly = 0,
    ReadWrite
};

class ShmRegion {
public:
    struct Impl;

    ShmRegion() noexcept;
    ~ShmRegion() noexcept;

    ShmRegion(const ShmRegion&) = delete;
    ShmRegion& operator=(const ShmRegion&) = delete;
    ShmRegion(ShmRegion&& other) noexcept;
    ShmRegion& operator=(ShmRegion&& other) noexcept;

    [[nodiscard]] static Result<ShmRegion> create(
        StringRef name,
        usize size,
        Allocator* alloc = nullptr
    );

    [[nodiscard]] static Result<ShmRegion> open(
        StringRef name,
        ShmAccess access = ShmAccess::ReadOnly,
        Allocator* alloc = nullptr
    );

    [[nodiscard]] bool is_open() const noexcept;
    [[nodiscard]] explicit operator bool() const noexcept { return is_open(); }
    [[nodiscard]] ShmAccess access() const noexcept;
    [[nodiscard]] StringRef name() const noexcept KEEL_LIFETIMEBOUND;
    [[nodiscard]] usize size() const noexcept;

    [[nodiscard]] const u8* data() const noexcept KEEL_LIFETIMEBOUND;
    [[nodiscard]] u8* mutable_data() noexcept KEEL_LIFETIMEBOUND;
    [[nodiscard]] ByteRef bytes() const noexcept KEEL_LIFETIMEBOUND { return ByteRef(data(), size()); }
    [[nodiscard]] MutByteRef mutable_bytes() noexcept KEEL_LIFETIMEBOUND {
        u8* p = mutable_data();
        return p ? MutByteRef(p, size()) : MutByteRef{};
    }

    void close() noexcept;

private:
    explicit ShmRegion(FixedPtr<Impl, 128> impl) noexcept;

    FixedPtr<Impl, 128> m_impl;
};

} // namespace keel::ipc
