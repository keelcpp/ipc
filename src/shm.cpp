#include "ipc_internal.hpp"

#include "keel/arena.h"
#include "keel/format.h"

#if defined(_WIN32) && !defined(KEEL_FREESTANDING)
#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <windows.h>
#elif !defined(__EMSCRIPTEN__) && !defined(KEEL_FREESTANDING)
#include <errno.h> // keel-lint: ignore
#include <fcntl.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>
#endif

namespace keel::ipc {

namespace {

#if defined(_WIN32) && !defined(KEEL_FREESTANDING)

[[nodiscard]] Error shm_map_win32_error(DWORD err) noexcept {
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
    case ERROR_INVALID_PARAMETER:
        return Error{ErrorCode::InvalidArgument, as<i32>(err)};
    default:
        return Error{ErrorCode::IoError, as<i32>(err)};
    }
}

[[nodiscard]] Result<Array<wchar_t>> shm_utf8_to_wide_z(StringRef s, Allocator* alloc) {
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
        return shm_map_win32_error(GetLastError());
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
        return shm_map_win32_error(GetLastError());
    }
    out[as<usize>(written)] = L'\0';
    return out;
}

#elif !defined(__EMSCRIPTEN__) && !defined(KEEL_FREESTANDING)

[[nodiscard]] Error shm_map_errno(i32 err) noexcept {
    switch (err) {
    case 0:
        return Error::ok();
    case ENOENT:
        return Error{ErrorCode::NotFound, err};
    case EACCES:
    case EPERM:
        return Error{ErrorCode::PermissionDenied, err};
    case EEXIST:
        return Error{ErrorCode::AlreadyExists, err};
    case EINVAL:
    case ENAMETOOLONG:
        return Error{ErrorCode::InvalidArgument, err};
    default:
        return Error{ErrorCode::IoError, err};
    }
}

#endif

} // namespace

struct ShmRegion::Impl {
    String name_str{};
    ShmAccess access_mode = ShmAccess::ReadOnly;
    usize user_size = 0u;
    usize total_size = 0u;
    u8* base = nullptr;
#if defined(_WIN32) && !defined(KEEL_FREESTANDING)
    HANDLE map_handle = nullptr;
#elif !defined(__EMSCRIPTEN__) && !defined(KEEL_FREESTANDING)
    String os_name{};
    i32 fd = -1;
    bool is_creator = false;
#endif

    Impl(String n, ShmAccess acc) noexcept
        : name_str(keel::move(n)), access_mode(acc) {}

    Impl(Impl&& other) noexcept
        : name_str(keel::move(other.name_str)),
          access_mode(other.access_mode),
          user_size(other.user_size),
          total_size(other.total_size),
          base(other.base)
#if defined(_WIN32) && !defined(KEEL_FREESTANDING)
          ,
          map_handle(other.map_handle)
#elif !defined(__EMSCRIPTEN__) && !defined(KEEL_FREESTANDING)
          ,
          os_name(keel::move(other.os_name)),
          fd(other.fd),
          is_creator(other.is_creator)
#endif
    {
        other.user_size = 0u;
        other.total_size = 0u;
        other.base = nullptr;
#if defined(_WIN32) && !defined(KEEL_FREESTANDING)
        other.map_handle = nullptr;
#elif !defined(__EMSCRIPTEN__) && !defined(KEEL_FREESTANDING)
        other.fd = -1;
        other.is_creator = false;
#endif
    }

    Impl(const Impl&) = delete;
    Impl& operator=(const Impl&) = delete;
    Impl& operator=(Impl&&) = delete;

    ~Impl() noexcept { close_handles(); }

    void close_handles() noexcept {
#if defined(_WIN32) && !defined(KEEL_FREESTANDING)
        if (base) {
            UnmapViewOfFile(base);
            base = nullptr;
        }
        if (map_handle) {
            CloseHandle(map_handle);
            map_handle = nullptr;
        }
#elif !defined(__EMSCRIPTEN__) && !defined(KEEL_FREESTANDING)
        if (base) {
            ::munmap(base, total_size);
            base = nullptr;
        }
        if (fd >= 0) {
            ::close(fd);
            fd = -1;
        }
        if (is_creator && !os_name.empty()) {
            ::shm_unlink(os_name.c_str());
            is_creator = false;
        }
#endif
        user_size = 0u;
        total_size = 0u;
    }
};

Result<ShmRegion> ShmRegion::create(StringRef name, usize size, Allocator* alloc) {
    if (name.empty() || size == 0u) {
        return Error{ErrorCode::InvalidArgument, 0};
    }
    const Optional<usize> total_opt = checked_add<usize>(size, detail::kShmHeaderBytes);
    if (!total_opt.has_value()) {
        return Error{ErrorCode::Overflow, 0};
    }
    const usize total_size = *total_opt;
    Allocator* a = alloc ? alloc : default_allocator();

#if defined(_WIN32) && !defined(KEEL_FREESTANDING)
    ArenaTemp scratch = get_scratch(a);
    const String clean = detail::sanitize_name(name, scratch.allocator());
    const String os_name = keel::format_alloc(scratch.allocator(), "Local\\keel_shm_{}", clean);
    KEEL_TRY_ASSIGN(const Array<wchar_t> wname, shm_utf8_to_wide_z(os_name.as_ref(), scratch.allocator()));

    const u64 total_u64 = as<u64>(total_size);
    const DWORD size_high = as<DWORD>(total_u64 >> 32u);
    const DWORD size_low = as<DWORD>(total_u64 & 0xFFFFFFFFULL);

    const HANDLE mh = CreateFileMappingW(
        INVALID_HANDLE_VALUE,
        nullptr,
        PAGE_READWRITE,
        size_high,
        size_low,
        wname.data()
    );
    if (!mh) {
        return shm_map_win32_error(GetLastError());
    }
    if (GetLastError() == ERROR_ALREADY_EXISTS) {
        CloseHandle(mh);
        return Error{ErrorCode::AlreadyExists, as<i32>(ERROR_ALREADY_EXISTS)};
    }

    void* view = MapViewOfFile(mh, FILE_MAP_ALL_ACCESS, 0u, 0u, total_size);
    if (!view) {
        const Error err = shm_map_win32_error(GetLastError());
        CloseHandle(mh);
        return err;
    }

    u8* raw = static_cast<u8*>(view);
    mem_zero(raw, detail::kShmHeaderBytes);
    write_le64(raw + 0u, detail::kShmMagic);
    write_le64(raw + 8u, as<u64>(size));

    auto impl = FixedPtr<Impl, 128>::make<Impl>(String::from(name, a), ShmAccess::ReadWrite);
    impl->user_size = size;
    impl->total_size = total_size;
    impl->base = raw;
    impl->map_handle = mh;
    return ShmRegion(keel::move(impl));
#elif defined(__EMSCRIPTEN__) || defined(KEEL_FREESTANDING)
    keel::unused(total_size, a);
    return Error{ErrorCode::NotSupported, 0};
#else
    ArenaTemp scratch = get_scratch(a);
    const String clean = detail::sanitize_name(name, scratch.allocator());
    String os_name = keel::format_alloc(a, "/keel_shm_{}", clean);

    const i32 fd = ::shm_open(os_name.c_str(), O_CREAT | O_EXCL | O_RDWR, 0600);
    if (fd < 0) {
        return shm_map_errno(errno);
    }
    if (::ftruncate(fd, as<off_t>(total_size)) != 0) {
        const Error err = shm_map_errno(errno);
        ::close(fd);
        ::shm_unlink(os_name.c_str());
        return err;
    }
    void* view = ::mmap(nullptr, total_size, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    if (view == MAP_FAILED) {
        const Error err = shm_map_errno(errno);
        ::close(fd);
        ::shm_unlink(os_name.c_str());
        return err;
    }

    u8* raw = static_cast<u8*>(view);
    mem_zero(raw, detail::kShmHeaderBytes);
    write_le64(raw + 0u, detail::kShmMagic);
    write_le64(raw + 8u, as<u64>(size));

    auto impl = FixedPtr<Impl, 128>::make<Impl>(String::from(name, a), ShmAccess::ReadWrite);
    impl->user_size = size;
    impl->total_size = total_size;
    impl->base = raw;
    impl->os_name = keel::move(os_name);
    impl->fd = fd;
    impl->is_creator = true;
    return ShmRegion(keel::move(impl));
#endif
}

Result<ShmRegion> ShmRegion::open(StringRef name, ShmAccess access, Allocator* alloc) {
    if (name.empty()) {
        return Error{ErrorCode::InvalidArgument, 0};
    }
    Allocator* a = alloc ? alloc : default_allocator();

#if defined(_WIN32) && !defined(KEEL_FREESTANDING)
    ArenaTemp scratch = get_scratch(a);
    const String clean = detail::sanitize_name(name, scratch.allocator());
    const String os_name = keel::format_alloc(scratch.allocator(), "Local\\keel_shm_{}", clean);
    KEEL_TRY_ASSIGN(const Array<wchar_t> wname, shm_utf8_to_wide_z(os_name.as_ref(), scratch.allocator()));

    const DWORD desired_access = (access == ShmAccess::ReadWrite) ? FILE_MAP_ALL_ACCESS : FILE_MAP_READ;
    const HANDLE mh = OpenFileMappingW(desired_access, FALSE, wname.data());
    if (!mh) {
        return shm_map_win32_error(GetLastError());
    }

    void* hdr_view = MapViewOfFile(mh, desired_access, 0u, 0u, detail::kShmHeaderBytes);
    if (!hdr_view) {
        const Error err = shm_map_win32_error(GetLastError());
        CloseHandle(mh);
        return err;
    }

    const u8* hdr_raw = static_cast<const u8*>(hdr_view);
    const u64 magic = read_le64(hdr_raw + 0u);
    const u64 user_size_u64 = read_le64(hdr_raw + 8u);
    UnmapViewOfFile(hdr_view);

    if (magic != detail::kShmMagic || user_size_u64 == 0ULL) {
        CloseHandle(mh);
        return Error{ErrorCode::InvalidData, 0};
    }
    if (user_size_u64 > as<u64>(Limits<usize>::kMax - detail::kShmHeaderBytes)) {
        CloseHandle(mh);
        return Error{ErrorCode::Overflow, 0};
    }

    const usize user_size = as<usize>(user_size_u64);
    const usize total_size = user_size + detail::kShmHeaderBytes;
    void* full_view = MapViewOfFile(mh, desired_access, 0u, 0u, total_size);
    if (!full_view) {
        const Error err = shm_map_win32_error(GetLastError());
        CloseHandle(mh);
        return err;
    }

    auto impl = FixedPtr<Impl, 128>::make<Impl>(String::from(name, a), access);
    impl->user_size = user_size;
    impl->total_size = total_size;
    impl->base = static_cast<u8*>(full_view);
    impl->map_handle = mh;
    return ShmRegion(keel::move(impl));
#elif defined(__EMSCRIPTEN__) || defined(KEEL_FREESTANDING)
    keel::unused(access, a);
    return Error{ErrorCode::NotSupported, 0};
#else
    ArenaTemp scratch = get_scratch(a);
    const String clean = detail::sanitize_name(name, scratch.allocator());
    const String os_name = keel::format_alloc(scratch.allocator(), "/keel_shm_{}", clean);

    const i32 oflag = (access == ShmAccess::ReadWrite) ? O_RDWR : O_RDONLY;
    const i32 fd = ::shm_open(os_name.c_str(), oflag, 0600);
    if (fd < 0) {
        return shm_map_errno(errno);
    }

    struct stat st{};
    if (::fstat(fd, &st) != 0) {
        const Error err = shm_map_errno(errno);
        ::close(fd);
        return err;
    }
    if (as<usize>(st.st_size) <= detail::kShmHeaderBytes) {
        ::close(fd);
        return Error{ErrorCode::InvalidData, 0};
    }

    const i32 prot = (access == ShmAccess::ReadWrite) ? (PROT_READ | PROT_WRITE) : PROT_READ;
    void* hdr_view = ::mmap(nullptr, detail::kShmHeaderBytes, PROT_READ, MAP_SHARED, fd, 0);
    if (hdr_view == MAP_FAILED) {
        const Error err = shm_map_errno(errno);
        ::close(fd);
        return err;
    }
    const u8* hdr_raw = static_cast<const u8*>(hdr_view);
    const u64 magic = read_le64(hdr_raw + 0u);
    const u64 user_size_u64 = read_le64(hdr_raw + 8u);
    ::munmap(hdr_view, detail::kShmHeaderBytes);

    if (magic != detail::kShmMagic || user_size_u64 == 0ULL) {
        ::close(fd);
        return Error{ErrorCode::InvalidData, 0};
    }
    if (user_size_u64 > as<u64>(Limits<usize>::kMax - detail::kShmHeaderBytes)) {
        ::close(fd);
        return Error{ErrorCode::Overflow, 0};
    }
    const usize user_size = as<usize>(user_size_u64);
    const usize total_size = user_size + detail::kShmHeaderBytes;
    if (as<usize>(st.st_size) < total_size) {
        ::close(fd);
        return Error{ErrorCode::InvalidData, 0};
    }

    void* full_view = ::mmap(nullptr, total_size, prot, MAP_SHARED, fd, 0);
    if (full_view == MAP_FAILED) {
        const Error err = shm_map_errno(errno);
        ::close(fd);
        return err;
    }

    auto impl = FixedPtr<Impl, 128>::make<Impl>(String::from(name, a), access);
    impl->user_size = user_size;
    impl->total_size = total_size;
    impl->base = static_cast<u8*>(full_view);
    impl->fd = fd;
    impl->is_creator = false;
    return ShmRegion(keel::move(impl));
#endif
}

ShmRegion::ShmRegion() noexcept = default;
ShmRegion::~ShmRegion() noexcept = default;
ShmRegion::ShmRegion(ShmRegion&& other) noexcept = default;
ShmRegion& ShmRegion::operator=(ShmRegion&& other) noexcept = default;
ShmRegion::ShmRegion(FixedPtr<Impl, 128> impl) noexcept : m_impl(keel::move(impl)) {}

bool ShmRegion::is_open() const noexcept {
    return m_impl && m_impl->base != nullptr;
}

ShmAccess ShmRegion::access() const noexcept {
    return m_impl ? m_impl->access_mode : ShmAccess::ReadOnly;
}

StringRef ShmRegion::name() const noexcept {
    return m_impl ? m_impl->name_str.as_ref() : StringRef{};
}

usize ShmRegion::size() const noexcept {
    return (m_impl && m_impl->base) ? m_impl->user_size : 0u;
}

const u8* ShmRegion::data() const noexcept {
    return (m_impl && m_impl->base) ? (m_impl->base + detail::kShmHeaderBytes) : nullptr;
}

u8* ShmRegion::mutable_data() noexcept {
    if (!m_impl || !m_impl->base || m_impl->access_mode != ShmAccess::ReadWrite) {
        return nullptr;
    }
    return m_impl->base + detail::kShmHeaderBytes;
}

void ShmRegion::close() noexcept {
    if (m_impl) {
        m_impl->close_handles();
    }
}

} // namespace keel::ipc
