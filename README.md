# keel::ipc

**keel::ipc** is a lightweight, zero-STL, exception/RTTI-neutral C++20 binary inter-process communication library licensed under **0BSD**.

## Features

- **Binary Framing (`FrameHeader`, `Frame`, `FrameStreamDecoder`)**: 16-byte little-endian header with magic/version validation and bounded streaming reassembly.
- **Zero-JSON Wire Packing (`WireWriter`, `WireReader`)**: Compact little-endian packing for scalars, UTF-8 `StringRef`, raw `ByteRef` blobs, trivially copyable POD structs, and bulk typed slices (`ArrayRef<f64>`, `ArrayRef<i64>`, etc.).
- **Full-Duplex Framed Channels (`IpcListener`, `IpcChannel`)**:
  - **Windows**: Overlapped Named Pipes (`\\.\pipe\...`).
  - **Linux / macOS**: UNIX Domain Sockets (`AF_UNIX`).
  - **WebAssembly (Emscripten)**: Web Worker `postMessage` bridge with `Transferable` `ArrayBuffer`.
  - **In-Memory (`IpcChannel::create_pair`)**: Lock/condition-variable pair for fast deterministic tests.
- **Named Shared Memory (`ShmRegion`)**: RAM-backed (`CreateFileMappingW` / `shm_open`) regions with exact byte sizing and 64-byte SIMD-aligned `data()`.

## CMake Integration

```cmake
find_package(keel_ipc REQUIRED) # or add_subdirectory(ipc)
target_link_libraries(my_app PRIVATE keel::ipc)
```

## Quick Example

```cpp
#include "keel/ipc.h"

using namespace keel::ipc;

auto listener_res = IpcListener::bind(make_unique_endpoint("worker"));
auto client_res = IpcChannel::connect(listener_res.value().endpoint());
auto server_res = listener_res.value().accept();

WireWriter writer;
writer.write_str("eval");
writer.write_u32(42u);
auto frame = writer.finish_frame(1u).value();
(void)client_res.value().send(frame);

auto rx = server_res.value().recv();
WireReader reader(rx.value().bytes());
auto cmd = reader.read_str();
auto arg = reader.read_u32();
```

## Building & Testing

```bash
cmake -S . -B build
cmake --build build --config Release --parallel
ctest --test-dir build -C Release --output-on-failure
```
