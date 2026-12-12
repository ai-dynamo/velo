// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! NIXL 1.6.0, src/bindings/rust/wrapper.h. The wheel ships the shared
//! library without its header. Only this module names the C ABI.

use std::ffi::{c_char, c_int, c_uint, c_void};
use std::path::{Path, PathBuf};
use std::sync::LazyLock;

use libloading::os::unix::{Library, RTLD_LOCAL, RTLD_NOW};

use super::RdmaError;

pub(super) type Raw = *mut c_void;
pub(super) type Destroy = unsafe extern "C" fn(Raw) -> c_int;
pub(super) const SUCCESS: c_int = 0;
pub(super) const IN_PROGRESS: c_int = 1;
pub(super) const DRAM: c_int = 0;
pub(super) const READ: c_int = 0;

#[repr(C)]
pub(super) struct Config {
    pub enable_prog_thread: bool,
    pub enable_listen_thread: bool,
    pub listen_port: c_int,
    pub thread_sync: c_int,
    pub num_workers: c_uint,
    pub pthr_delay_us: u64,
    pub lthr_delay_us: u64,
    pub capture_telemetry: bool,
}

macro_rules! api {
    ($($name:ident($($arg:ty),*) -> $ret:ty;)+) => {
        pub(super) struct Api {
            $(pub $name: unsafe extern "C" fn($($arg),*) -> $ret,)+
            _library: Library,
        }

        impl Api {
            fn load(path: &Path) -> Result<Self, libloading::Error> {
                // SAFETY: As for UCX, the deployment supplies trusted native
                // code. Resolve every function before constructing an agent.
                // The process-wide Api holds the library for all workers.
                unsafe {
                    let library = Library::open(Some(path), RTLD_NOW | RTLD_LOCAL)?;
                    Ok(Self {
                        $($name: *library.get(concat!("nixl_capi_", stringify!($name), "\0").as_bytes())?,)+
                        _library: library,
                    })
                }
            }
        }
    }
}

api! {
    is_stub() -> bool;
    create_configured_agent(*const c_char, *const Config, *mut Raw) -> c_int;
    destroy_agent(Raw) -> c_int;
    create_params(*mut Raw) -> c_int;
    params_add(Raw, *const c_char, *const c_char) -> c_int;
    destroy_params(Raw) -> c_int;
    create_backend(Raw, *const c_char, Raw, *mut Raw) -> c_int;
    destroy_backend(Raw) -> c_int;
    create_reg_dlist(c_int, *mut Raw) -> c_int;
    reg_dlist_add_desc(Raw, usize, usize, u64, *const c_void, usize) -> c_int;
    destroy_reg_dlist(Raw) -> c_int;
    register_mem(Raw, Raw, Raw) -> c_int;
    deregister_mem(Raw, Raw, Raw) -> c_int;
    get_local_md(Raw, *mut Raw, *mut usize) -> c_int;
    load_remote_md(Raw, *const c_void, usize, *mut *mut c_char) -> c_int;
    invalidate_remote_md(Raw, *const c_char) -> c_int;
    create_xfer_dlist(c_int, *mut Raw) -> c_int;
    xfer_dlist_add_desc(Raw, usize, usize, u64) -> c_int;
    destroy_xfer_dlist(Raw) -> c_int;
    create_xfer_req(Raw, c_int, Raw, Raw, *const c_char, *mut Raw, Raw) -> c_int;
    post_xfer_req(Raw, Raw, Raw) -> c_int;
    get_xfer_status(Raw, Raw) -> c_int;
    release_xfer_req(Raw, Raw) -> c_int;
    destroy_xfer_req(Raw) -> c_int;
}

const SONAME: &str = "libnixl_capi.so";

/// Prefer an active wheel to an older system installation. A caller can
/// select a specific wheel by pointing NIXL_PREFIX at its library directory.
fn wheel(site: &Path) -> Option<PathBuf> {
    ["nixl_cu13", "nixl_cu12", "nixl"]
        .iter()
        .map(|name| site.join(format!(".{name}.mesonpy.libs")).join(SONAME))
        .find(|path| path.is_file())
}

fn prefix(root: &Path) -> Option<PathBuf> {
    let multiarch = format!("lib/{}-linux-gnu", std::env::consts::ARCH);
    ["", "lib", "lib64", &multiarch]
        .iter()
        .map(|dir| root.join(dir).join(SONAME))
        .find(|path| path.is_file())
        .or_else(|| wheel(root))
        .or_else(|| {
            let mut dirs: Vec<_> = std::fs::read_dir(root.join("lib"))
                .ok()?
                .flatten()
                .filter(|e| e.file_name().as_encoded_bytes().starts_with(b"python3."))
                .map(|e| e.path().join("site-packages"))
                .collect();
            dirs.sort();
            dirs.iter().find_map(|site| wheel(site))
        })
}

fn path() -> Result<PathBuf, String> {
    if let Some(root) = std::env::var_os("NIXL_PREFIX") {
        return prefix(Path::new(&root))
            .ok_or_else(|| format!("no {SONAME} under NIXL_PREFIX={root:?}"));
    }
    if let Some(paths) = std::env::var_os("PYTHONPATH")
        && let Some(path) = std::env::split_paths(&paths)
            .filter(|p| p.is_absolute())
            .find_map(|p| wheel(&p))
    {
        return Ok(path);
    }
    for name in ["VIRTUAL_ENV", "CONDA_PREFIX"] {
        if let Some(root) = std::env::var_os(name)
            && let Some(path) = prefix(Path::new(&root))
        {
            return Ok(path);
        }
    }
    Ok(PathBuf::from(SONAME))
}

/// NIXL consults this override before the plugin next to libnixl.so.
/// A stale setting from a system installation can redirect a wheel to
/// a different C++ ABI. Leave split installs and system lookup alone.
fn check_plugin_dir(api: &Path, dir: &Path) -> Result<(), String> {
    let Some(lib) = api.parent().filter(|p| !p.as_os_str().is_empty()) else {
        return Ok(());
    };
    let relative = lib.join("plugins/libplugin_UCX.so");
    if let Ok(expected) = relative.canonicalize()
        && dir.join("libplugin_UCX.so").canonicalize().ok().as_ref() != Some(&expected)
    {
        return Err(format!(
            "NIXL_PLUGIN_DIR={} overrides {}. Unset it to use the plugin matching {}",
            dir.display(),
            relative.display(),
            api.display()
        ));
    }
    Ok(())
}

pub(super) fn api() -> Result<&'static Api, RdmaError> {
    static API: LazyLock<Result<Api, String>> = LazyLock::new(|| {
        let path = path()?;
        if let Some(dir) = std::env::var_os("NIXL_PLUGIN_DIR") {
            check_plugin_dir(&path, Path::new(&dir))?;
        }
        let api = Api::load(&path).map_err(|e| format!(
            "cannot load {}: {e}. Set NIXL_PREFIX to a NIXL installation or wheel library directory",
            path.display()
        ))?;
        // SAFETY: This symbol takes no arguments and returns a C bool.
        if unsafe { (api.is_stub)() } {
            return Err(format!("{} is a NIXL stub", path.display()));
        }
        Ok(api)
    });
    API.as_ref()
        .map_err(|e| RdmaError::Backend(format!("nixl: {e}")))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn finds_the_c_api_without_headers_in_a_prefix_or_wheel() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        assert_eq!(prefix(root), None);
        for dir in [
            "lib/python3.12/site-packages/.nixl_cu12.mesonpy.libs".to_string(),
            "lib/python3.12/site-packages/.nixl_cu13.mesonpy.libs".to_string(),
            format!("lib/{}-linux-gnu", std::env::consts::ARCH),
            "lib64".to_string(),
            "lib".to_string(),
            String::new(),
        ] {
            let dir = root.join(dir);
            std::fs::create_dir_all(&dir).unwrap();
            let file = dir.join(SONAME);
            std::fs::write(&file, b"").unwrap();
            assert_eq!(prefix(root), Some(file));
        }
    }

    #[test]
    fn a_stale_plugin_override_cannot_mix_two_installs() {
        let tmp = tempfile::tempdir().unwrap();
        let lib = tmp.path().join("lib");
        let plugins = lib.join("plugins");
        std::fs::create_dir_all(&plugins).unwrap();
        std::fs::write(plugins.join("libplugin_UCX.so"), b"").unwrap();
        let api = lib.join(SONAME);
        assert!(check_plugin_dir(&api, &plugins).is_ok());
        let other = tmp.path().join("old-plugins");
        std::fs::create_dir(&other).unwrap();
        std::fs::write(other.join("libplugin_UCX.so"), b"").unwrap();
        assert!(
            check_plugin_dir(&api, &other)
                .unwrap_err()
                .contains("NIXL_PLUGIN_DIR")
        );
    }
}
