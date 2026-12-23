#include "ipc_internal.hpp"

#include "keel/format.h"
#include "keel/os_random.h"
#include "keel/process.h"

namespace keel::ipc {

namespace {

constexpr char kHexLower[16] = {
    '0', '1', '2', '3', '4', '5', '6', '7',
    '8', '9', 'a', 'b', 'c', 'd', 'e', 'f'
};

constexpr usize kDecoderShrinkCapacityThreshold = 65536u;
constexpr usize kDecoderCompactThreshold = 4096u;

} // namespace

namespace detail {

String sanitize_name(StringRef raw, Allocator* alloc) {
    String out(alloc);
    out.reserve(raw.size());
    for (usize i = 0; i < raw.size(); ++i) {
        const char c = raw[i];
        const bool ok =
            (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') ||
            (c >= '0' && c <= '9') || c == '-' || c == '_' || c == '.';
        out.push_back(ok ? c : '_');
    }
    if (out.empty()) {
        out.assign("default");
    }
    return out;
}

} // namespace detail

// ============================================================================
// FrameStreamDecoder
// ============================================================================

void FrameStreamDecoder::compact_if_needed() noexcept {
    if (m_read_offset == m_buf.size()) {
        m_buf.clear();
        m_read_offset = 0u;
        if (m_buf.capacity() > kDecoderShrinkCapacityThreshold) {
            m_buf.shrink_to_fit();
        }
    } else if (m_read_offset >= kDecoderCompactThreshold && m_read_offset * 2u >= m_buf.size()) {
        const usize rem = m_buf.size() - m_read_offset;
        mem_move(m_buf.data(), m_buf.data() + m_read_offset, rem);
        m_buf.resize(rem);
        m_read_offset = 0u;
        if (m_buf.capacity() > kDecoderShrinkCapacityThreshold && rem <= kDecoderShrinkCapacityThreshold / 2u) {
            m_buf.shrink_to_fit();
        }
    }
}

Error FrameStreamDecoder::feed(ByteRef chunk) {
    if (m_sticky_error.is_err()) {
        return m_sticky_error;
    }
    if (chunk.empty()) return Error::ok();
    const Optional<usize> next_size = checked_add<usize>(m_buf.size(), chunk.size());
    if (!next_size.has_value()) {
        m_sticky_error = Error{ErrorCode::Overflow, 0};
        m_buf.clear();
        m_buf.shrink_to_fit();
        m_read_offset = 0u;
        return m_sticky_error;
    }
    m_buf.append(chunk);
    return Error::ok();
}

Result<Optional<Frame>> FrameStreamDecoder::next_frame(Allocator* alloc) {
    if (m_sticky_error.is_err()) {
        return m_sticky_error;
    }
    if (buffered_bytes() < kFrameHeaderBytes) {
        return Optional<Frame>{};
    }

    const FrameHeader hdr = decode_frame_header(m_buf.data() + m_read_offset);
    if (hdr.magic != m_expected_magic || hdr.version != kProtocolVersion) {
        m_sticky_error = Error{ErrorCode::InvalidData, 0};
        m_buf.clear();
        m_buf.shrink_to_fit();
        m_read_offset = 0u;
        return m_sticky_error;
    }
    if (as<usize>(hdr.payload_size) > m_max_payload_bytes) {
        m_sticky_error = Error{ErrorCode::Overflow, 0};
        m_buf.clear();
        m_buf.shrink_to_fit();
        m_read_offset = 0u;
        return m_sticky_error;
    }

    const Optional<usize> total_opt = checked_add<usize>(kFrameHeaderBytes, as<usize>(hdr.payload_size));
    if (!total_opt.has_value()) {
        m_sticky_error = Error{ErrorCode::Overflow, 0};
        m_buf.clear();
        m_buf.shrink_to_fit();
        m_read_offset = 0u;
        return m_sticky_error;
    }
    const usize total_bytes = *total_opt;
    if (buffered_bytes() < total_bytes) {
        return Optional<Frame>{};
    }

    Allocator* frame_alloc = alloc ? alloc : m_alloc;
    Frame frame(frame_alloc);
    frame.msg_type = hdr.msg_type;
    frame.version = hdr.version;
    frame.request_id = hdr.request_id;
    if (hdr.payload_size > 0u) {
        frame.payload.resize(as<usize>(hdr.payload_size));
        mem_copy(
            frame.payload.data(),
            m_buf.data() + m_read_offset + kFrameHeaderBytes,
            as<usize>(hdr.payload_size)
        );
    }

    m_read_offset += total_bytes;
    compact_if_needed();
    return Optional<Frame>(keel::move(frame));
}

void FrameStreamDecoder::reset() noexcept {
    m_buf.clear();
    if (m_buf.capacity() > kDecoderShrinkCapacityThreshold) {
        m_buf.shrink_to_fit();
    }
    m_read_offset = 0u;
    m_sticky_error = Error::ok();
}

// ============================================================================
// Endpoint Naming Helper
// ============================================================================

String make_unique_endpoint(StringRef prefix, Allocator* alloc) {
    Allocator* a = alloc ? alloc : default_allocator();
    u8 rnd[8]{};
    if (!os_random_bytes(MutByteRef(rnd, 8u)).is_ok()) {
        const u64 t = monotonic_ns();
        write_le64(rnd, t);
    }
    char hex[17]{};
    for (usize i = 0; i < 8u; ++i) {
        hex[i * 2u] = kHexLower[(rnd[i] >> 4u) & 0x0Fu];
        hex[i * 2u + 1u] = kHexLower[rnd[i] & 0x0Fu];
    }
    hex[16] = '\0';

    const String clean_prefix = detail::sanitize_name(prefix, a);
    return keel::format_alloc(a, "{}-{}-{}", clean_prefix, process_id(), StringRef(hex, 16u));
}

// ============================================================================
// IpcChannel
// ============================================================================

IpcChannel::~IpcChannel() noexcept {
    if (m_impl) {
        if (m_impl->ops && m_impl->ops->destroy) {
            m_impl->ops->destroy(m_impl);
        }
        m_impl = nullptr;
    }
}

IpcChannel& IpcChannel::operator=(IpcChannel&& other) noexcept {
    if (this != &other) {
        if (m_impl && m_impl->ops && m_impl->ops->destroy) {
            m_impl->ops->destroy(m_impl);
        }
        m_impl = other.m_impl;
        other.m_impl = nullptr;
    }
    return *this;
}

Result<IpcChannel> IpcChannel::connect(StringRef endpoint, const ChannelOptions& opts, Allocator* alloc) {
    if (endpoint.empty()) {
        return Error{ErrorCode::InvalidArgument, 0};
    }
    return detail::connect_os_channel(endpoint, opts, alloc);
}

Result<IpcChannel> IpcChannel::spawn_web_worker(
    StringRef worker_script_url,
    const ChannelOptions& opts,
    Allocator* alloc
) {
    return detail::spawn_wasm_worker_channel(worker_script_url, opts, alloc);
}

Result<IpcChannel> IpcChannel::bind_web_worker_scope(const ChannelOptions& opts, Allocator* alloc) {
    return detail::bind_wasm_worker_channel(opts, alloc);
}

bool IpcChannel::is_open() const noexcept {
    return m_impl && m_impl->ops && m_impl->ops->is_open(m_impl);
}

Error IpcChannel::send(u16 msg_type, u32 request_id, ByteRef payload) {
    if (!m_impl || !m_impl->ops) {
        return Error{ErrorCode::EndOfFile, 0};
    }
    return m_impl->ops->send_frame(m_impl, msg_type, request_id, payload);
}

Error IpcChannel::send(const Frame& frame) {
    return send(frame.msg_type, frame.request_id, frame.bytes());
}

Result<Frame> IpcChannel::recv(Allocator* alloc) {
    if (!m_impl || !m_impl->ops) {
        return Error{ErrorCode::EndOfFile, 0};
    }
    return m_impl->ops->recv_frame(m_impl, detail::kInfiniteTimeout, alloc);
}

Result<Frame> IpcChannel::recv_timeout(u64 timeout_ms, Allocator* alloc) {
    if (!m_impl || !m_impl->ops) {
        return Error{ErrorCode::EndOfFile, 0};
    }
    return m_impl->ops->recv_frame(m_impl, timeout_ms, alloc);
}

Result<Optional<Frame>> IpcChannel::try_recv(Allocator* alloc) {
    if (!m_impl || !m_impl->ops) {
        return Error{ErrorCode::EndOfFile, 0};
    }
    return m_impl->ops->try_recv_frame(m_impl, alloc);
}

void IpcChannel::set_wake_callback(WakeCallback fn, void* user_data) noexcept {
    if (m_impl && m_impl->ops && m_impl->ops->set_wake) {
        m_impl->ops->set_wake(m_impl, fn, user_data);
    }
}

void IpcChannel::signal_interrupt() noexcept {
    if (m_impl && m_impl->ops && m_impl->ops->signal_interrupt) {
        m_impl->ops->signal_interrupt(m_impl);
    }
}

bool IpcChannel::poll_interrupt() noexcept {
    if (m_impl && m_impl->ops && m_impl->ops->poll_interrupt) {
        return m_impl->ops->poll_interrupt(m_impl);
    }
    return false;
}

void IpcChannel::close() noexcept {
    if (m_impl && m_impl->ops) {
        m_impl->ops->close(m_impl);
    }
}

// ============================================================================
// IpcListener
// ============================================================================

IpcListener::~IpcListener() noexcept {
    if (m_impl) {
        if (m_impl->ops && m_impl->ops->destroy) {
            m_impl->ops->destroy(m_impl);
        }
        m_impl = nullptr;
    }
}

IpcListener& IpcListener::operator=(IpcListener&& other) noexcept {
    if (this != &other) {
        if (m_impl && m_impl->ops && m_impl->ops->destroy) {
            m_impl->ops->destroy(m_impl);
        }
        m_impl = other.m_impl;
        other.m_impl = nullptr;
    }
    return *this;
}

Result<IpcListener> IpcListener::bind(StringRef endpoint, const ChannelOptions& opts, Allocator* alloc) {
    if (endpoint.empty()) {
        return Error{ErrorCode::InvalidArgument, 0};
    }
    return detail::bind_os_listener(endpoint, opts, alloc);
}

bool IpcListener::is_open() const noexcept {
    return m_impl && m_impl->ops && m_impl->ops->is_open(m_impl);
}

StringRef IpcListener::endpoint() const noexcept {
    if (!m_impl || !m_impl->ops) return StringRef{};
    return m_impl->ops->endpoint(m_impl);
}

Result<IpcChannel> IpcListener::accept(Allocator* alloc) {
    if (!m_impl || !m_impl->ops) {
        return Error{ErrorCode::EndOfFile, 0};
    }
    return m_impl->ops->accept_conn(m_impl, detail::kInfiniteTimeout, alloc);
}

Result<IpcChannel> IpcListener::accept_timeout(u64 timeout_ms, Allocator* alloc) {
    if (!m_impl || !m_impl->ops) {
        return Error{ErrorCode::EndOfFile, 0};
    }
    return m_impl->ops->accept_conn(m_impl, timeout_ms, alloc);
}

void IpcListener::close() noexcept {
    if (m_impl && m_impl->ops) {
        m_impl->ops->close(m_impl);
    }
}

} // namespace keel::ipc
