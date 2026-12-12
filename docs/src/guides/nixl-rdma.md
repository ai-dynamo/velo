# Run rendezvous with NIXL

Use the Linux `nixl` feature for host-memory reads through NIXL's UCX plugin. A messenger transport such as TCP carries the attach, fill, done and chunk requests. Each Velo instance creates one NIXL agent for its arena. Direct reads and [bounce buffers](../concepts/rendezvous.md#bounce-buffers) share the registration.

## Select one provider

Build the process with `nixl` and leave `ucx` off. The [direct UCX transport](ucx-rdma.md) links its own UCX. If Cargo unifies both features, Velo compiles out the NIXL loader and `build()` rejects `nixl_rdma()` before starting transports. This applies even if another Velo instance in the process uses only TCP. Check `cargo tree -e features -i velo` in your application if a dependency enables `ucx`.

```toml
[dependencies]
velo = { version = "...", features = ["nixl"] }
```

```rust,ignore
use std::sync::Arc;
use velo::Velo;
use velo::transports::tcp::TcpTransportBuilder;

let tcp = TcpTransportBuilder::new()
    .from_listener(std::net::TcpListener::bind("0.0.0.0:0")?)?
    .build()?;
let node = Velo::builder()
    .add_transport(Arc::new(tcp))
    .nixl_rdma()
    .build()
    .await?;
assert!(node.rdma_registered_bytes() > 0);
```

Use the same provider on both ends for RDMA. A reader and owner with different providers can still read by chunks over a common messenger transport. A send that names a transport keeps its bytes on that transport. NIXL serves only unnamed reads.

## Pin devices per instance

To use port 1 on two RDMA devices, add `.nixl_net_devices("mlx5_0:1,mlx5_1:1")` to the builder above. You can omit `:1` on either name. Omit the setting or pass `"all"` to let UCX choose.

As with [direct UCX](ucx-rdma.md#set-the-runtime-environment), `UCX_NET_DEVICES` takes precedence. Unset it to give each instance its own list. Without `nixl_rdma()`, Velo ignores the setting.

NIXL 1.6.0 [adds `:1` to each name](https://github.com/ai-dynamo/nixl/blob/v1.6.0/src/plugins/ucx/ucx_utils.cpp#L557-L566) in `device_list`. Velo rejects other ports and empty names before it starts transports. For a different port or a TCP interface such as `lo`, set `UCX_NET_DEVICES` for the process.

## Use an existing installation

Cargo needs neither NIXL headers nor a native NIXL build. The first arena registration selects `libnixl_capi.so` once for the process. Velo checks the following locations in order.

1. An explicit `NIXL_PREFIX`. Set it to an installation prefix, a library directory, a virtual environment or its `site-packages`. A bad explicit prefix stops the search.
2. A wheel on an absolute `PYTHONPATH` entry, then an active `VIRTUAL_ENV` or `CONDA_PREFIX`. Velo looks for the library directories from `nixl-cu13`, `nixl-cu12` and `nixl`. It never starts Python.
3. The system dynamic loader's search path.

Velo uses the [NIXL 1.6.0 C API](https://github.com/ai-dynamo/nixl/blob/v1.6.0/src/bindings/rust/wrapper.h). The [1.6.0 wheels](https://pypi.org/project/nixl/1.6.0/) include the shared libraries and plugins without the C header. Keep the whole wheel layout together. A wheel may ship CUDA and storage plugins. Velo asks NIXL for UCX and registers only DRAM.

Keep the C API, core and UCX plugin from one installation. Unset a stale `NIXL_PLUGIN_DIR` so NIXL can find the adjacent `plugins` directory. Check `LD_LIBRARY_PATH` for older libraries too. Velo refuses a conflicting plugin directory when it finds a UCX plugin next to the selected library. Restart after changing the environment.

If a library or a symbol is missing, the C API is a stub, or the plugin cannot register the arena, Velo warns and serves chunks. Check `rdma_registered_bytes()` after startup. An arena size of zero skips native loading altogether.

## Set `UCX_TLS` on a GPU host

NIXL 1.6.0 [checks `UCX_TLS`](https://github.com/ai-dynamo/nixl/blob/v1.6.0/src/plugins/ucx/config.cpp) when it creates its UCX backend. On a host with an NVIDIA GPU, an allowlist must include `cuda_copy`, `\cuda_copy`, `cuda` or `all`. NIXL looks for the GPU on the PCI bus, so an empty `CUDA_VISIBLE_DEVICES` does not help.

If backend creation fails and `UCX_TLS` blocks CUDA, Velo includes a fix in the warning and serves chunks. The status code alone cannot tell Velo why the backend failed. Check the NIXL log for the cause.

- Add `cuda_copy` to a list from the [UCX guide](ucx-rdma.md#set-the-runtime-environment), for example `rc_mlx5,ud_mlx5,self,cuda_copy`.
- Or exclude transports with a list that starts with `^`, such as `^sm,self`. Keep all four names above out of that list.

## Build a host-only runtime when needed

From the Velo checkout, use the following command on a host without a suitable runtime. It needs a C++20 compiler, Python 3, Meson, Ninja, curl and the [UCX build prerequisites](ucx-rdma.md#what-you-need).

```bash
NIXL_PREFIX=$(scripts/build-nixl.sh)
export NIXL_PREFIX
unset NIXL_PLUGIN_DIR
```

The script verifies the NIXL 1.6.0 source archive and downloads the dependencies pinned by its Meson wraps. It builds the C API and UCX plugin without CUDA, GDS, Python bindings, tests or examples. It stages the result under `$CARGO_TARGET_DIR/nixl` (by default `target/nixl`). The libraries refer to this location. Keep it in place while using this runtime.

Set `UCX_DIR` before the command to reuse a shared UCX installation with headers and libraries in `lib` or `lib64`. Otherwise the script builds a shared copy from Velo's verified UCX source using the `ucx-rs` build script in a separate target directory. Only the plugin uses this copy. Repeating the command reuses the build.

## Verify a transfer

Run the two-process example from the checkout. It checks the data and exits with an error if the reader used chunks.

```bash
cargo run --locked --manifest-path examples/Cargo.toml --features nixl --example rendezvous_rdma_two_proc
```

Look for `rdma/ok=1` on both sides. The counters show which provider path ran. To check that the NIC carried it, inspect the UCX protocol selection as in [the UCX guide](ucx-rdma.md), with `UCX_TLS` [set for NIXL](#set-ucx_tls-on-a-gpu-host). A peer that UCX reaches only over TCP gets no RDMA, and with NIXL every read from it tries a GET first. See [Limitations](../appendix/limitations.md#no-rdma-rendezvous-over-a-tcp-only-lane).

For a local test without a NIC, run the following commands in a subshell. They select loopback and exclude shared memory and self transfers. Software GET emulation is for tests only. [A disappearing reader can abort the owner](../development/rdma-design.md#a-puller-that-goes-away-can-abort-the-owner-over-tcp).

```bash
(
  export UCX_NET_DEVICES=lo UCX_TLS='^sm,self' UCX_PROTO_EMULATION_ENABLE=y
  cargo test --locked -p velo --no-default-features --features nixl,test-helpers --lib --test rendezvous_nixl --no-run
  timeout 120 cargo test --locked -p velo --no-default-features --features nixl,test-helpers --lib rendezvous::rdma:: -- --include-ignored
  timeout 120 cargo test --locked -p velo --no-default-features --features nixl,test-helpers --test rendezvous_nixl -- --include-ignored
)
```
