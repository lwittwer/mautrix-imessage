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

## Discussion
Matrix room: [#imessage:maunium.net](https://matrix.to/#/#imessage:maunium.net)
