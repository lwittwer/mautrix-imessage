# mautrix-imessage
A Matrix-iMessage puppeting bridge. The bridge can run on a Mac to bridge
iMessage or an Android phone to bridge SMS. All features are available when
using a Mac with SIP disabled, while a normal Mac can be used for basic
bridging. A [websocket proxy](https://github.com/mautrix/wsproxy)
is required to receive appservice events from the homeserver.

## Documentation
All setup and usage instructions are located on
[docs.mau.fi](https://docs.mau.fi/bridges/go/imessage/index.html):

* Bridge setup:
  [macOS](https://docs.mau.fi/bridges/go/imessage/mac/setup.html),
  [macOS (without SIP)](https://docs.mau.fi/bridges/go/imessage/mac-nosip/setup.html),
  [Android SMS](https://docs.mau.fi/bridges/go/imessage/android/setup.html)

### Features & Roadmap
[ROADMAP.md](https://github.com/mautrix/imessage/blob/master/ROADMAP.md)
contains a general overview of what is supported by the bridge.

## Development
Use `./build.sh` to build and `./test.sh` (which defaults to `go test ./...` and
forwards any arguments, e.g. `./test.sh -race ./...`) to run tests.

On Apple Silicon macOS with Homebrew, `libolm` is installed under `/opt/homebrew`,
which the linker does not search by default. `./build.sh` and `./test.sh` set
these paths automatically; if you invoke `go build` or `go test` directly, first
export:

```sh
export LIBRARY_PATH=/opt/homebrew/lib CPATH=/opt/homebrew/include
```

`./build.sh` enables HEIF support when Homebrew's `libheif` is installed. Set
`NO_HEIF=1` to build without it.

### Building for another Mac
To build on one Mac and run the bridge on another (for example an Intel Mac
running an older macOS), build a static `libolm` for the target once, then pass
the target to `./build.sh`:

```sh
./build-olm.sh x86_64 15.0
GOARCH=amd64 MACOSX_DEPLOYMENT_TARGET=15.0 \
	OLM_PREFIX=$PWD/build/olm-3.2.16-x86_64-macos15.0 ./build.sh
```

The resulting binary only links system libraries, so the target Mac does not
need Homebrew. HEIF support is disabled for these portable builds (any build
that cross-compiles or sets `OLM_PREFIX` or `MACOSX_DEPLOYMENT_TARGET`),
because Homebrew's `libheif` is built for the building Mac's macOS and would
have to be installed on the target. Use `GOARCH=arm64` and
`./build-olm.sh arm64 <version>` for an Apple Silicon target running an older
macOS.

The Go toolchain sets a lower bound on `MACOSX_DEPLOYMENT_TARGET`: Go 1.26,
which this module requires, supports macOS 12 Monterey and later, so binaries
cannot target anything older.

## Discussion
Matrix room: [#imessage:maunium.net](https://matrix.to/#/#imessage:maunium.net)
