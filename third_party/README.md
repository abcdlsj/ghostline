# libghostty-vt artifacts

ghostline statically links prebuilt `libghostty-vt` archives. Static linking
keeps the Go binary relocatable and avoids a runtime dependency on a repository
path, `.dylib`, or `.so` file.

## Source and toolchain

- Ghostty commit: `02ead464c53b23ddb4818f0848a23cc11b510c29`
- Zig: `0.17.0`
- Optimization: `ReleaseFast`
- License: MIT; see [LICENSE.ghostty](LICENSE.ghostty)

The following commands run from a clean checkout of that Ghostty commit. Each
`PREFIX` must name a fresh output directory.

### macOS 13 universal archive

```sh
zig build \
  -Demit-lib-vt \
  -Dtarget=x86_64-macos.13.0 \
  -Doptimize=ReleaseFast \
  -p "$PREFIX"
strip -S \
  "$PREFIX/lib/ghostty-vt.xcframework/macos-arm64_x86_64/libghostty-vt.a"
```

Copy the resulting archive to `third_party/lib/libghostty-vt.a`. It contains
both `x86_64` and `arm64` slices, each with a macOS 13.0 deployment target.

### Linux glibc 2.31 archives

```sh
zig build \
  -Demit-lib-vt \
  -Dtarget=x86_64-linux-gnu.2.31 \
  -Doptimize=ReleaseFast \
  -p "$PREFIX"

zig build \
  -Demit-lib-vt \
  -Dtarget=aarch64-linux-gnu.2.31 \
  -Doptimize=ReleaseFast \
  -p "$PREFIX"
```

Copy `$PREFIX/lib/libghostty-vt.a` from the x86_64 build to
`third_party/lib/linux_amd64/libghostty-vt.a`, and copy the same output path
from the aarch64 build to `third_party/lib/linux_arm64/libghostty-vt.a`.

## Artifact manifest

| Path | Target | SHA-256 |
| --- | --- | --- |
| `third_party/lib/libghostty-vt.a` | macOS 13+, universal x86_64/arm64 | `e3f813413ec16308d1ac5198958ca9b7b57ccde4d494a9d44772f54eca78f219` |
| `third_party/lib/linux_amd64/libghostty-vt.a` | Linux x86_64, glibc 2.31+ | `7561862943ec542b8fcd3122ce7e2495ad87f3f9d183e9d6f93631e369579bbf` |
| `third_party/lib/linux_arm64/libghostty-vt.a` | Linux aarch64, glibc 2.31+ | `50b5a65d596b672b26eb009070868cf9738bebcc12789e40c6a90724c4c8f29a` |

Run `shasum -a 256 -c third_party/SHA256SUMS` from the ghostline repository
root to verify all three files. CI performs the same check before tests.
