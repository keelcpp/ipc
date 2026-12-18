#include "keel/ipc.h"

#include "keel/arena.h"
#include "keel/atomic.h"
#include "keel/complex.h"
#include "keel/format.h"
#include "keel/math.h"
#include "keel/sync.h"
#include "keel/thread.h"
#include "keel/time.h"

namespace {

using namespace keel::ipc;

keel::i32 g_failures = 0;

void check_impl(bool cond, const char* expr, const char* file, keel::i32 line) {
    if (!cond) {
        keel::eprintln("[FAIL] {}:{}: {}", file, line, expr);
        ++g_failures;
    }
}

#define CHECK(expr) check_impl((expr), #expr, __FILE__, __LINE__)

struct PaddedPod {
    keel::u32 a;
    keel::i64 b;
};
static_assert(!IsWireSafe<PaddedPod>, "Padded struct must be rejected by IsWireSafe");

struct DenseIntPod {
    keel::i64 timestamp_ns;
    keel::u32 id;
    keel::u32 flags;
};
static_assert(IsWireSafe<DenseIntPod>, "Dense struct without padding must satisfy IsWireSafe");
static_assert(IsWireSafe<keel::f64> && IsWireSafe<keel::Complex<keel::f64>>, "Floats and Complex must satisfy IsWireSafe");

void on_wake_counter(void* user_data) {
    auto* counter = static_cast<keel::Atomic<keel::u32>*>(user_data);
    counter->fetch_add(1u, keel::MemoryOrder::Relaxed);
}

void test_frame_header_and_stream_decoder() {
    FrameHeader hdr{};
    hdr.magic = kDefaultMagic;
    hdr.version = kProtocolVersion;
    hdr.msg_type = 0x1234u;
    hdr.request_id = 0x89ABCDEFu;
    hdr.payload_size = 5u;

    keel::u8 raw_hdr[kFrameHeaderBytes]{};
    encode_frame_header(hdr, raw_hdr);
    const FrameHeader decoded = decode_frame_header(raw_hdr);
    CHECK(decoded == hdr);

    // Build two coalesced frames and feed byte-by-byte
    keel::Array<keel::u8> stream;
    stream.append(keel::ByteRef(raw_hdr, kFrameHeaderBytes));
    const char p1[] = "hello";
    stream.append(keel::ByteRef(reinterpret_cast<const keel::u8*>(p1), 5u));

    FrameHeader hdr2{};
    hdr2.msg_type = 77u;
    hdr2.request_id = 99u;
    hdr2.payload_size = 0u;
    keel::u8 raw_hdr2[kFrameHeaderBytes]{};
    encode_frame_header(hdr2, raw_hdr2);
    stream.append(keel::ByteRef(raw_hdr2, kFrameHeaderBytes));

    FrameStreamDecoder dec(512u * 1024u);
    for (keel::usize i = 0; i < stream.size(); ++i) {
        CHECK(dec.feed(keel::ByteRef(&stream[i], 1u)).is_ok());
    }

    auto f1 = dec.next_frame();
    CHECK(f1.is_ok() && f1.value().has_value());
    if (f1.is_ok() && f1.value().has_value()) {
        CHECK(f1.value()->msg_type == 0x1234u);
        CHECK(f1.value()->request_id == 0x89ABCDEFu);
        CHECK(f1.value()->payload.size() == 5u);
        CHECK(keel::mem_eq(f1.value()->payload.data(), p1, 5u));
    }

    auto f2 = dec.next_frame();
    CHECK(f2.is_ok() && f2.value().has_value());
    if (f2.is_ok() && f2.value().has_value()) {
        CHECK(f2.value()->msg_type == 77u);
        CHECK(f2.value()->request_id == 99u);
        CHECK(f2.value()->payload.empty());
    }

    auto f3 = dec.next_frame();
    CHECK(f3.is_ok() && !f3.value().has_value());
    CHECK(dec.buffered_bytes() == 0u);

    // Large 256 KB valid frame -> drain & compact cleanly
    {
        constexpr keel::u32 kLargeSize = 256u * 1024u;
        FrameHeader big_hdr{};
        big_hdr.msg_type = 88u;
        big_hdr.payload_size = kLargeSize;
        keel::u8 raw_big[kFrameHeaderBytes]{};
        encode_frame_header(big_hdr, raw_big);

        keel::Array<keel::u8> big_payload;
        big_payload.resize(kLargeSize, 0x3Cu);
        CHECK(dec.feed(keel::ByteRef(raw_big, kFrameHeaderBytes)).is_ok());
        CHECK(dec.feed(big_payload.as_ref()).is_ok());
        auto f_big = dec.next_frame();
        CHECK(f_big.is_ok() && f_big.value().has_value());
        if (f_big.is_ok() && f_big.value().has_value()) {
            CHECK(f_big.value()->payload.size() == kLargeSize);
        }
        CHECK(dec.buffered_bytes() == 0u);
    }

    // Corrupt magic sets sticky error: subsequent feed() also fails until reset()
    dec.reset();
    FrameHeader bad_magic{};
    bad_magic.magic = 0xDEADBEEFu;
    bad_magic.payload_size = 4u;
    keel::u8 bad_hdr[kFrameHeaderBytes]{};
    encode_frame_header(bad_magic, bad_hdr);
    CHECK(dec.feed(keel::ByteRef(bad_hdr, kFrameHeaderBytes)).is_ok());
    auto r_bad = dec.next_frame();
    CHECK(r_bad.is_err() && r_bad.error().code == keel::ErrorCode::InvalidData);
    CHECK(dec.error().code == keel::ErrorCode::InvalidData);
    CHECK(dec.feed(keel::ByteRef(raw_hdr2, kFrameHeaderBytes)).code == keel::ErrorCode::InvalidData);

    // reset() clears sticky error and restores decoding
    dec.reset();
    CHECK(dec.error().is_ok());
    CHECK(dec.feed(keel::ByteRef(raw_hdr2, kFrameHeaderBytes)).is_ok());
    auto r_recovered = dec.next_frame();
    CHECK(r_recovered.is_ok() && r_recovered.value().has_value());

    // Reject oversized payload before allocating
    FrameStreamDecoder small_dec(1024u);
    FrameHeader huge{};
    huge.payload_size = 2048u;
    encode_frame_header(huge, bad_hdr);
    CHECK(small_dec.feed(keel::ByteRef(bad_hdr, kFrameHeaderBytes)).is_ok());
    auto r_huge = small_dec.next_frame();
    CHECK(r_huge.is_err() && r_huge.error().code == keel::ErrorCode::Overflow);
    CHECK(small_dec.error().code == keel::ErrorCode::Overflow);
}

void test_wire_writer_reader() {
    WireWriter w;
    w.write_u8(0xABu);
    w.write_i8(-42);
    w.write_bool(true);
    w.write_bool(false);
    w.write_u16(0xCAFEu);
    w.write_i16(-12345);
    w.write_u32(0x12345678u);
    w.write_i32(-1000000000);
    w.write_u64(0xFEDCBA9876543210ULL);
    w.write_i64(keel::Limits<keel::i64>::kMin);
    w.write_f32(-3.25f);
    w.write_f64(-0.0);
    w.write_f64(3.141592653589793);
    w.write_str("numkit::workspace");

    const keel::u8 raw_blob[4] = {1u, 2u, 3u, 4u};
    w.write_blob(keel::ByteRef(raw_blob, 4u));

    const DenseIntPod pod_in{-777777777777LL, 99u, 0x0F0F0F0Fu};
    w.write_pod(pod_in);

    // Complex<f64> slice
    keel::Array<keel::Complex<keel::f64>> z_in;
    z_in.push_back(keel::Complex<keel::f64>(1.5, -2.5));
    z_in.push_back(keel::Complex<keel::f64>(-3.0, 4.25));
    w.write_slice(z_in);

    // 64x64 f64 matrix tile = 4096 values
    keel::Array<keel::f64> tile;
    tile.resize(4096u);
    for (keel::usize i = 0; i < tile.size(); ++i) {
        tile[i] = keel::as<keel::f64>(i) * 0.5 - 1024.0;
    }
    w.write_slice(tile);

    auto frame_res = w.finish_frame(42u, 7u);
    CHECK(frame_res.is_ok());
    const Frame frame = keel::move(frame_res.value());
    CHECK(frame.msg_type == 42u);
    CHECK(frame.request_id == 7u);

    WireReader r(frame.bytes());
    CHECK(r.read_u8().value() == 0xABu);
    CHECK(r.read_i8().value() == -42);
    CHECK(r.read_bool().value() == true);
    CHECK(r.read_bool().value() == false);
    CHECK(r.read_u16().value() == 0xCAFEu);
    CHECK(r.read_i16().value() == -12345);
    CHECK(r.read_u32().value() == 0x12345678u);
    CHECK(r.read_i32().value() == -1000000000);
    CHECK(r.read_u64().value() == 0xFEDCBA9876543210ULL);
    CHECK(r.read_i64().value() == keel::Limits<keel::i64>::kMin);
    CHECK(r.read_f32().value() == -3.25f);
    const keel::f64 neg_zero = r.read_f64().value();
    CHECK(keel::bit_cast<keel::u64>(neg_zero) == 0x8000000000000000ULL);
    CHECK(r.read_f64().value() == 3.141592653589793);
    CHECK(r.read_str().value() == "numkit::workspace");

    auto blob_res = r.read_blob();
    CHECK(blob_res.is_ok() && blob_res.value().size() == 4u);
    CHECK(keel::mem_eq(blob_res.value().data(), raw_blob, 4u));

    auto pod_out = r.read_pod<DenseIntPod>();
    CHECK(pod_out.is_ok());
    CHECK(pod_out.value().timestamp_ns == pod_in.timestamp_ns);
    CHECK(pod_out.value().id == pod_in.id);
    CHECK(pod_out.value().flags == pod_in.flags);

    auto z_out = r.read_array<keel::Complex<keel::f64>>();
    CHECK(z_out.is_ok());
    CHECK(z_out.value() == z_in);

    auto tile_out = r.read_array<keel::f64>();
    CHECK(tile_out.is_ok());
    CHECK(tile_out.value() == tile);
    CHECK(r.eof());

    auto eof_res = r.read_u8();
    CHECK(eof_res.is_err() && eof_res.error().code == keel::ErrorCode::EndOfFile);
}

void test_in_memory_pair_and_wake_callback() {
    // Wake callback verification
    {
        auto p = IpcChannel::create_pair();
        CHECK(p.is_ok());
        IpcChannel tx = keel::move(p.value().first);
        IpcChannel rx = keel::move(p.value().second);

        keel::Atomic<keel::u32> wake_count{0u};
        rx.set_wake_callback(&on_wake_counter, &wake_count);
        CHECK(tx.send(1u, 1u, keel::ByteRef{}).is_ok());
        CHECK(tx.send(1u, 2u, keel::ByteRef{}).is_ok());
        CHECK(tx.send(1u, 3u, keel::ByteRef{}).is_ok());
        CHECK(wake_count.load(keel::MemoryOrder::Acquire) == 3u);
        tx.close();
        CHECK(wake_count.load(keel::MemoryOrder::Acquire) == 4u);
    }

    ChannelOptions opts{};
    opts.max_payload_bytes = 1024u;
    auto pair_res = IpcChannel::create_pair(opts);
    CHECK(pair_res.is_ok());
    IpcChannel a = keel::move(pair_res.value().first);
    IpcChannel b = keel::move(pair_res.value().second);
    CHECK(a.is_open() && b.is_open());

    // Empty try_recv & timeout
    auto tr_empty = a.try_recv();
    CHECK(tr_empty.is_ok() && !tr_empty.value().has_value());
    auto tout = a.recv_timeout(15ULL);
    CHECK(tout.is_err() && tout.error().code == keel::ErrorCode::TimedOut);

    // Oversized send rejected
    keel::Array<keel::u8> big;
    big.resize(2048u, 0x5Au);
    const keel::Error big_err = a.send(1u, 1u, big.as_ref());
    CHECK(big_err.is_err() && big_err.code == keel::ErrorCode::Overflow);

    // Concurrent ping-pong + cross-thread close wakeup
    auto worker = keel::Thread::spawn([&b]() {
        for (keel::u32 i = 0; i < 100u; ++i) {
            auto rx = b.recv();
            if (rx.is_err()) break;
            WireWriter w;
            w.write_u32(i * 2u);
            auto fr = w.finish_frame(rx.value().msg_type, rx.value().request_id);
            if (fr.is_ok()) {
                keel::discard(b.send(fr.value()));
            }
        }
        auto closed_rx = b.recv();
        CHECK(closed_rx.is_err() && closed_rx.error().code == keel::ErrorCode::EndOfFile);
        CHECK(!b.is_open());
    });
    CHECK(worker.is_ok());

    for (keel::u32 i = 0; i < 100u; ++i) {
        WireWriter w;
        w.write_u32(i);
        CHECK(a.send(w.finish_frame(10u, i).value()).is_ok());
        auto resp = a.recv();
        CHECK(resp.is_ok());
        if (resp.is_ok()) {
            WireReader rd(resp.value().bytes());
            CHECK(resp.value().request_id == i);
            CHECK(rd.read_u32().value() == i * 2u);
        }
    }

    keel::sleep_ms(10u);
    a.close();
    worker.value().join();
}

void test_os_channel_and_listener() {
    const keel::String ep = make_unique_endpoint("keel-ipc-test");
    auto listener_res = IpcListener::bind(ep.as_ref());
    CHECK(listener_res.is_ok());
    IpcListener listener = keel::move(listener_res.value());
    CHECK(listener.is_open());

    // Duplicate bind on active endpoint must fail with AlreadyExists without breaking original listener
    {
        auto dup_listener = IpcListener::bind(ep.as_ref());
        CHECK(dup_listener.is_err() && dup_listener.error().code == keel::ErrorCode::AlreadyExists);
    }

    // Client connects BEFORE server calls accept() -> verifies zero bind-to-accept race
    auto client_res = IpcChannel::connect(listener.endpoint());
    CHECK(client_res.is_ok());
    IpcChannel client = keel::move(client_res.value());
    CHECK(client.is_open());

    auto server_res = listener.accept_timeout(2000ULL);
    CHECK(server_res.is_ok());
    IpcChannel server = keel::move(server_res.value());
    CHECK(server.is_open());

    // Timed recv returning TimedOut must leave channel intact for subsequent I/O
    auto tmo = client.recv_timeout(25ULL);
    CHECK(tmo.is_err() && tmo.error().code == keel::ErrorCode::TimedOut);

    // Multi-megabyte payload transfer (4 MB)
    {
        keel::Array<keel::u8> payload;
        payload.resize(4u * 1024u * 1024u);
        for (keel::usize i = 0; i < payload.size(); ++i) {
            payload[i] = keel::as<keel::u8>((i * 131u + 17u) & 0xFFu);
        }
        auto sender_thr = keel::Thread::spawn([&]() {
            CHECK(server.send(55u, 123u, payload.as_ref()).is_ok());
        });
        CHECK(sender_thr.is_ok());

        auto rx = client.recv_timeout(5000ULL);
        CHECK(rx.is_ok());
        if (rx.is_ok()) {
            CHECK(rx.value().msg_type == 55u);
            CHECK(rx.value().request_id == 123u);
            CHECK(rx.value().payload.size() == payload.size());
            CHECK(keel::mem_eq(rx.value().payload.data(), payload.data(), payload.size()));
        }
        sender_thr.value().join();
    }

    // Simultaneous full-duplex stress: 300 frames each way concurrently
    {
        constexpr keel::u32 kCount = 300u;
        keel::Atomic<keel::u32> client_ok{0u};
        keel::Atomic<keel::u32> server_ok{0u};

        auto c_send = keel::Thread::spawn([&]() {
            for (keel::u32 i = 0; i < kCount; ++i) {
                WireWriter w;
                w.write_u32(i);
                if (client.send(1u, i, w.bytes()).is_ok()) {
                    client_ok.fetch_add(1u, keel::MemoryOrder::Relaxed);
                }
            }
        });
        auto s_send = keel::Thread::spawn([&]() {
            for (keel::u32 i = 0; i < kCount; ++i) {
                WireWriter w;
                w.write_u32(i + 10000u);
                if (server.send(2u, i, w.bytes()).is_ok()) {
                    server_ok.fetch_add(1u, keel::MemoryOrder::Relaxed);
                }
            }
        });
        auto s_recv = keel::Thread::spawn([&]() {
            for (keel::u32 i = 0; i < kCount; ++i) {
                auto rx = server.recv_timeout(5000ULL);
                if (rx.is_ok() && rx.value().msg_type == 1u) {
                    WireReader rd(rx.value().bytes());
                    auto v = rd.read_u32();
                    if (v.is_ok() && v.value() == i) {
                        server_ok.fetch_add(1u, keel::MemoryOrder::Relaxed);
                    }
                }
            }
        });
        auto c_recv = keel::Thread::spawn([&]() {
            for (keel::u32 i = 0; i < kCount; ++i) {
                auto rx = client.recv_timeout(5000ULL);
                if (rx.is_ok() && rx.value().msg_type == 2u) {
                    WireReader rd(rx.value().bytes());
                    auto v = rd.read_u32();
                    if (v.is_ok() && v.value() == i + 10000u) {
                        client_ok.fetch_add(1u, keel::MemoryOrder::Relaxed);
                    }
                }
            }
        });

        c_send.value().join();
        s_send.value().join();
        s_recv.value().join();
        c_recv.value().join();
        CHECK(client_ok.load(keel::MemoryOrder::Acquire) == kCount * 2u);
        CHECK(server_ok.load(keel::MemoryOrder::Acquire) == kCount * 2u);
    }

    // Second sequential client on same listener
    {
        auto c2 = IpcChannel::connect(listener.endpoint());
        CHECK(c2.is_ok());
        auto s2 = listener.accept_timeout(2000ULL);
        CHECK(s2.is_ok());
        CHECK(c2.value().send(9u, 1u, keel::ByteRef{}).is_ok());
        auto rx2 = s2.value().recv_timeout(2000ULL);
        CHECK(rx2.is_ok() && rx2.value().msg_type == 9u);
    }

    // Cross-thread close() wakes blocked recv() and accept() quickly
    {
        auto blocked_recv = keel::Thread::spawn([&]() {
            auto r = server.recv();
            CHECK(r.is_err() && r.error().code == keel::ErrorCode::EndOfFile);
        });
        keel::sleep_ms(20u);
        const keel::u64 t0 = keel::monotonic_ns();
        server.close();
        blocked_recv.value().join();
        const keel::u64 elapsed_ms = (keel::monotonic_ns() - t0) / 1000000ULL;
        CHECK(elapsed_ms < 500ULL);
    }

    // Real OS pipe/socket wake callback delivers frames immediately and preserves queued frames across peer close
    {
        struct WakeState {
            keel::Mutex mutex{};
            keel::CondVar cv{};
            keel::Atomic<keel::u32> count{0u};
        } wake_state;

        auto on_os_wake = [](void* ud) {
            auto* st = static_cast<WakeState*>(ud);
            {
                keel::LockGuard<keel::Mutex> g(st->mutex);
                st->count.fetch_add(1u, keel::MemoryOrder::AcqRel);
            }
            st->cv.notify_all();
        };

        auto wc_res = IpcChannel::connect(listener.endpoint());
        CHECK(wc_res.is_ok());
        IpcChannel wc = keel::move(wc_res.value());
        auto ws_res = listener.accept_timeout(2000ULL);
        CHECK(ws_res.is_ok());
        IpcChannel ws = keel::move(ws_res.value());

        wc.set_wake_callback(on_os_wake, &wake_state);

        const keel::u64 t_start = keel::monotonic_ns();
        auto sender = keel::Thread::spawn([&ws]() {
            keel::sleep_ms(15u);
            for (keel::u32 i = 1u; i <= 3u; ++i) {
                keel::discard(ws.send(77u, i, keel::ByteRef{}));
            }
            keel::sleep_ms(10u);
            ws.close();
        });
        CHECK(sender.is_ok());

        {
            keel::UniqueLock<keel::Mutex> lock(wake_state.mutex);
            const bool woke = wake_state.cv.wait_for_ms(lock, 250ULL, [&]() {
                return wake_state.count.load(keel::MemoryOrder::Acquire) >= 1u;
            });
            CHECK(woke);
        }
        const keel::u64 first_wake_ms = (keel::monotonic_ns() - t_start) / 1000000ULL;
        CHECK(first_wake_ms < 100ULL);

        sender.value().join();

        // A failed write (peer EOF) while queued frames remain in rx_queue must NOT drop them or mark closed early.
        keel::discard(wc.send(88u, 1u, keel::ByteRef{}));

        keel::u32 got = 0u;
        const keel::u64 drain_deadline = keel::monotonic_ns() + 1000ULL * 1000000ULL;
        while (got < 3u && keel::monotonic_ns() < drain_deadline) {
            auto tr = wc.try_recv();
            CHECK(tr.is_ok());
            if (tr.is_ok() && tr.value().has_value()) {
                ++got;
                CHECK(tr.value()->msg_type == 77u);
                CHECK(tr.value()->request_id == got);
                CHECK(wc.is_open());
            } else {
                keel::sleep_ms(1u);
            }
        }
        CHECK(got == 3u);

        bool saw_eof = false;
        const keel::u64 eof_deadline = keel::monotonic_ns() + 1000ULL * 1000000ULL;
        while (!saw_eof && keel::monotonic_ns() < eof_deadline) {
            auto tr = wc.try_recv();
            if (tr.is_err() && tr.error().code == keel::ErrorCode::EndOfFile) {
                saw_eof = true;
                break;
            }
            keel::sleep_ms(1u);
        }
        CHECK(saw_eof);
        CHECK(!wc.is_open());
        wc.set_wake_callback(nullptr, nullptr);
        wc.close();
    }

    {
        auto blocked_accept = keel::Thread::spawn([&]() {
            auto r = listener.accept();
            CHECK(r.is_err() && r.error().code == keel::ErrorCode::EndOfFile);
        });
        keel::sleep_ms(20u);
        const keel::u64 t0 = keel::monotonic_ns();
        listener.close();
        blocked_accept.value().join();
        const keel::u64 elapsed_ms = (keel::monotonic_ns() - t0) / 1000000ULL;
        CHECK(elapsed_ms < 500ULL);
    }
}

void test_shared_memory() {
    const keel::String shm_name = make_unique_endpoint("keel-shm-test");
    constexpr keel::usize kBytes = 12345u;

    auto creator_res = ShmRegion::create(shm_name.as_ref(), kBytes);
    CHECK(creator_res.is_ok());
    ShmRegion creator = keel::move(creator_res.value());
    CHECK(creator.is_open());
    CHECK(creator.access() == ShmAccess::ReadWrite);
    CHECK(creator.size() == kBytes);
    CHECK((reinterpret_cast<keel::usize>(creator.data()) % keel::kSimdAlign) == 0u);
    CHECK(creator.mutable_data() != nullptr);

    // Duplicate create must fail with AlreadyExists
    auto dup_res = ShmRegion::create(shm_name.as_ref(), kBytes);
    CHECK(dup_res.is_err() && dup_res.error().code == keel::ErrorCode::AlreadyExists);

    keel::u8* wptr = creator.mutable_data();
    for (keel::usize i = 0; i < kBytes; ++i) {
        wptr[i] = keel::as<keel::u8>((i * 7u + 3u) & 0xFFu);
    }

    auto reader_res = ShmRegion::open(shm_name.as_ref(), ShmAccess::ReadOnly);
    CHECK(reader_res.is_ok());
    ShmRegion reader = keel::move(reader_res.value());
    CHECK(reader.is_open());
    CHECK(reader.access() == ShmAccess::ReadOnly);
    CHECK(reader.size() == kBytes);
    CHECK(reader.mutable_data() == nullptr);
    CHECK((reinterpret_cast<keel::usize>(reader.data()) % keel::kSimdAlign) == 0u);
    CHECK(keel::mem_eq(reader.data(), creator.data(), kBytes));

    // Verify move-assignment on live inline FixedPtr<Impl, 128> (replacing an already-open ShmRegion cleanly)
    auto reader2_res = ShmRegion::open(shm_name.as_ref(), ShmAccess::ReadOnly);
    CHECK(reader2_res.is_ok());
    ShmRegion assigned = keel::move(reader2_res.value());
    CHECK(assigned.is_open());
    assigned = keel::move(reader);
    CHECK(!reader.is_open());
    CHECK(assigned.is_open() && assigned.size() == kBytes && keel::mem_eq(assigned.data(), creator.data(), kBytes));

    assigned.close();
    CHECK(!assigned.is_open());
    creator.close();
    CHECK(!creator.is_open());
}

} // namespace

int main(int argc, char** argv) {
    keel::unused(argc, argv);

    test_frame_header_and_stream_decoder();
    test_wire_writer_reader();
    test_in_memory_pair_and_wake_callback();
    test_os_channel_and_listener();
    test_shared_memory();

    if (g_failures == 0) {
        keel::println("All keel_ipc tests passed.");
        return 0;
    }
    keel::eprintln("{} test(s) failed.", g_failures);
    return 1;
}
