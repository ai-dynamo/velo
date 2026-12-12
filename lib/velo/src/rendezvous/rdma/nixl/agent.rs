// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! The worker creates, calls and destroys every C handle on its thread.

use std::ffi::{CStr, CString, c_int};
use std::ptr::{null, null_mut};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use bytes::Bytes;

use super::ffi::{self, Api, Raw, SUCCESS};
use super::{Keepalive, RdmaError};

/// The progress thread of the agent runs every millisecond.
const DRAIN_POLL: std::time::Duration = std::time::Duration::from_millis(1);

fn check(operation: &str, status: c_int) -> Result<(), RdmaError> {
    match status {
        SUCCESS => Ok(()),
        _ => Err(RdmaError::Backend(format!(
            "nixl: {operation} returned {status}"
        ))),
    }
}

fn with_tls_hint(mut error: RdmaError, tls: Option<&str>) -> RdmaError {
    let (RdmaError::Backend(message), Some(tls)) = (&mut error, tls) else {
        return error;
    };
    // Match NIXL 1.6.0's tlsEnablesCudaSupport. The status alone cannot
    // tell us whether this host has a GPU or why the plugin failed.
    let excluded = tls.strip_prefix('^');
    let names_cuda = excluded
        .unwrap_or(tls)
        .split(',')
        .any(|name| matches!(name, "cuda" | "cuda_copy" | r"\cuda_copy" | "all"));
    match (excluded.is_some(), names_cuda) {
        (false, false) => {
            message.push_str(". On NVIDIA GPU hosts, add cuda_copy to UCX_TLS or unset UCX_TLS")
        }
        (true, true) => message.push_str(
            ". On NVIDIA GPU hosts, remove CUDA exclusions from UCX_TLS or unset UCX_TLS",
        ),
        _ => {}
    }
    error
}

/// A descriptor list, parameter list or backend wrapper. The agent owns
/// the backend itself.
struct Handle {
    raw: Raw,
    destroy: ffi::Destroy,
}

impl Handle {
    fn new(
        operation: &str,
        destroy: ffi::Destroy,
        create: impl FnOnce(*mut Raw) -> c_int,
    ) -> Result<Self, RdmaError> {
        let mut raw = null_mut();
        check(operation, create(&mut raw))?;
        if raw.is_null() {
            return Err(RdmaError::Backend(format!(
                "nixl: {operation} returned a null handle"
            )));
        }
        Ok(Self { raw, destroy })
    }
}

impl Drop for Handle {
    fn drop(&mut self) {
        // SAFETY: Each successful constructor below supplies its matching
        // destructor. The handle never leaves the worker.
        unsafe { (self.destroy)(self.raw) };
    }
}

struct Registration {
    descriptors: Handle,
    pages: Keepalive,
    live: Arc<AtomicUsize>,
}

pub(super) struct Agent {
    api: &'static Api,
    raw: Raw,
    registration: Option<Registration>,
    #[cfg(test)]
    pub(super) teardown: Arc<parking_lot::Mutex<Vec<TeardownStep>>>,
}

#[cfg(test)]
#[derive(Debug, Eq, PartialEq)]
pub(super) enum TeardownStep {
    Release(c_int),
    Invalidate,
    Deregister,
    Destroy,
}

/// The agent name in NIXL 1.6.0 metadata, read without NIXL. The metadata
/// starts with `nixlSerDes|`, the tag `Agent`, the name's length as a native
/// `size_t`, the name and `|` (`nixlSerDes::addStr`).
pub(super) fn agent_name(metadata: &[u8]) -> Option<&[u8]> {
    let rest = metadata.strip_prefix(b"nixlSerDes|Agent")?;
    let (len, rest) = rest.split_first_chunk::<{ size_of::<usize>() }>()?;
    let (name, rest) = rest.split_at_checked(usize::from_ne_bytes(*len))?;
    (rest.first() == Some(&b'|')).then_some(name)
}

/// The C wrapper and the inner request have separate destructors.
pub(super) struct Request {
    raw: Raw,
    status: c_int,
}

impl Agent {
    pub(super) fn new(name: &CStr, device_list: Option<&CStr>) -> Result<Self, RdmaError> {
        let api = ffi::api()?;
        let config = ffi::Config {
            // An idle owner must still progress a reader's connection.
            enable_prog_thread: true,
            enable_listen_thread: false,
            listen_port: 0,
            thread_sync: 1, // NIXL_CAPI_THREAD_SYNC_STRICT
            num_workers: 1,
            pthr_delay_us: 1000,
            lthr_delay_us: 0,
            capture_telemetry: false,
        };
        let mut raw = null_mut();
        // SAFETY: Both inputs live through the call. Success transfers a
        // fresh agent to us, even if creating the plugin later fails.
        check("create_configured_agent", unsafe {
            (api.create_configured_agent)(name.as_ptr(), &config, &mut raw)
        })?;
        if raw.is_null() {
            return Err(RdmaError::Backend("nixl: null agent".into()));
        }
        let agent = Self {
            api,
            raw,
            registration: None,
            #[cfg(test)]
            teardown: Arc::default(),
        };

        // SAFETY: The C API copies the strings and borrows the parameter
        // list for create_backend. Only the UCX backend is created.
        unsafe {
            let params = Handle::new("create_params", api.destroy_params, |out| {
                (api.create_params)(out)
            })?;
            check(
                "params_add",
                (api.params_add)(
                    params.raw,
                    c"engine_config".as_ptr(),
                    c"PROTO_EMULATION_ENABLE=n,RCACHE_ENABLE=n,MEM_EVENTS=n".as_ptr(),
                ),
            )?;
            if let Some(devices) = device_list {
                check(
                    "params_add(device_list)",
                    (api.params_add)(params.raw, c"device_list".as_ptr(), devices.as_ptr()),
                )?;
            }
            Handle::new("create_backend(UCX)", api.destroy_backend, |out| {
                (api.create_backend)(raw, c"UCX".as_ptr(), params.raw, out)
            })
            .map_err(|error| with_tls_hint(error, std::env::var("UCX_TLS").ok().as_deref()))?;
        }
        Ok(agent)
    }

    /// Register the one arena. A metadata failure still goes through Drop.
    pub(super) fn register(
        &mut self,
        base: usize,
        len: usize,
        pages: Keepalive,
        live: Arc<AtomicUsize>,
    ) -> Result<Bytes, RdmaError> {
        let api = self.api;
        // SAFETY: The arena's keepalive owns [base, base + len). NIXL
        // borrows it until deregistration. A null options handle selects
        // the agent's only backend.
        let descriptors = unsafe {
            let list = Handle::new("create_reg_dlist", api.destroy_reg_dlist, |out| {
                (api.create_reg_dlist)(ffi::DRAM, out)
            })?;
            check(
                "reg_dlist_add_desc",
                (api.reg_dlist_add_desc)(list.raw, base, len, 0, null(), 0),
            )?;
            check(
                "register_mem",
                (api.register_mem)(self.raw, list.raw, null_mut()),
            )?;
            list
        };
        live.fetch_add(1, Ordering::Release);
        self.registration = Some(Registration {
            descriptors,
            pages,
            live,
        });
        let mut data = null_mut();
        let mut len = 0;
        // SAFETY: get_local_md returns a malloc allocation of exactly len
        // bytes. Copy it before returning ownership to libc.
        unsafe {
            check(
                "get_local_md",
                (api.get_local_md)(self.raw, &mut data, &mut len),
            )?;
            if data.is_null() || len == 0 || len > isize::MAX as usize {
                nix::libc::free(data);
                return Err(RdmaError::InvalidKey);
            }
            let key = Bytes::copy_from_slice(std::slice::from_raw_parts(data.cast(), len));
            nix::libc::free(data);
            Ok(key)
        }
    }

    pub(super) fn load(&self, key: &[u8]) -> Result<CString, RdmaError> {
        let mut name = null_mut();
        // SAFETY: The call copies the complete metadata blob and returns
        // a strdup allocation. The C string is ours to free on success.
        unsafe {
            check(
                "load_remote_md",
                (self.api.load_remote_md)(self.raw, key.as_ptr().cast(), key.len(), &mut name),
            )?;
            if name.is_null() {
                return Err(RdmaError::InvalidKey);
            }
            let remote = CStr::from_ptr(name).to_owned();
            nix::libc::free(name.cast());
            Ok(remote)
        }
    }

    pub(super) fn invalidate(&self, name: &CStr) -> Result<(), RdmaError> {
        #[cfg(test)]
        self.teardown.lock().push(TeardownStep::Invalidate);
        // SAFETY: The worker retires metadata only after its last request.
        check("invalidate_remote_md", unsafe {
            (self.api.invalidate_remote_md)(self.raw, name.as_ptr())
        })
    }

    fn range(&self, addr: usize, len: usize) -> Result<Handle, RdmaError> {
        let api = self.api;
        // SAFETY: Descriptors only record addresses. The worker checks the
        // destination range before post and the reader checks the source.
        unsafe {
            let list = Handle::new("create_xfer_dlist", api.destroy_xfer_dlist, |out| {
                (api.create_xfer_dlist)(ffi::DRAM, out)
            })?;
            check(
                "xfer_dlist_add_desc",
                (api.xfer_dlist_add_desc)(list.raw, addr, len, 0),
            )?;
            Ok(list)
        }
    }

    /// The worker keeps the destination hold and the agent until release.
    pub(super) fn post(
        &self,
        peer: &CStr,
        local: usize,
        remote: usize,
        len: usize,
    ) -> Result<Request, RdmaError> {
        let src = self.range(remote, len)?;
        let dst = self.range(local, len)?;
        let mut raw = null_mut();
        // SAFETY: The agent has registered the arena and loaded the peer.
        // create_xfer_req copies both lists. One READ uses exactly one
        // descriptor on each side, with no completion notification.
        unsafe {
            check(
                "create_xfer_req",
                (self.api.create_xfer_req)(
                    self.raw,
                    ffi::READ,
                    dst.raw,
                    src.raw,
                    peer.as_ptr(),
                    &mut raw,
                    null_mut(),
                ),
            )?;
            if raw.is_null() {
                return Err(RdmaError::Backend("nixl: null READ request".into()));
            }
            let status = (self.api.post_xfer_req)(self.raw, raw, null_mut());
            Ok(Request { raw, status })
        }
    }

    pub(super) fn poll(&self, request: &mut Request) -> Option<Result<(), RdmaError>> {
        if request.status == ffi::IN_PROGRESS {
            // SAFETY: This worker alone owns the unreleased request.
            request.status = unsafe { (self.api.get_xfer_status)(self.raw, request.raw) };
        }
        match request.status {
            ffi::IN_PROGRESS => None,
            status => Some(check("READ", status)),
        }
    }

    /// Wait for the READ to end, then release it. NIXL 1.6.0 cannot abort
    /// a READ: its release cancels the UCX request and reports success
    /// while the NIC can still write the destination. A deregistration
    /// after that could meet the write. The worker's loop releases only
    /// ended READs, so only teardown waits here.
    pub(super) fn release(&self, request: &mut Request) -> Result<(), RdmaError> {
        while self.poll(request).is_none() {
            // The agent's progress thread moves the READ.
            std::thread::sleep(DRAIN_POLL);
        }
        #[cfg(test)]
        self.teardown
            .lock()
            .push(TeardownStep::Release(request.status));
        // SAFETY: release_xfer_req deletes the inner request and clears
        // the pointer in the wrapper. Only then can we free the wrapper.
        let status = unsafe { (self.api.release_xfer_req)(self.raw, request.raw) };
        check("release_xfer_req", status)?;
        // SAFETY: Only the wrapper remains after successful release.
        unsafe { check("destroy_xfer_req", (self.api.destroy_xfer_req)(request.raw)) }
    }
}

impl Drop for Agent {
    fn drop(&mut self) {
        let registration = self.registration.take();
        #[cfg(test)]
        if registration.is_some() {
            self.teardown.lock().push(TeardownStep::Deregister);
        }
        // SAFETY: The worker has released every request after it ended,
        // and closed every connection. Both the descriptor list and the
        // pages survive deregistration and agent destruction.
        let clean = registration.as_ref().is_none_or(|reg| unsafe {
            (self.api.deregister_mem)(self.raw, reg.descriptors.raw, null_mut()) == SUCCESS
        });
        // SAFETY: No other thread holds a handle to this agent.
        let destroyed = unsafe { (self.api.destroy_agent)(self.raw) == SUCCESS };
        #[cfg(test)]
        self.teardown.lock().push(TeardownStep::Destroy);
        if let Some(reg) = registration {
            if clean && destroyed {
                reg.live.fetch_sub(1, Ordering::Release);
            } else {
                std::mem::forget(reg.pages);
                tracing::error!("nixl: teardown failed, keeping the registered arena mapped");
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_cuda_hint_follows_nixls_ucx_tls_check() {
        let error = RdmaError::Backend("nixl: create_backend(UCX) returned -2".into());
        for tls in [
            None,
            Some("all"),
            Some("tcp,cuda"),
            Some("rc,cuda_copy,self"),
            Some(r"\cuda_copy,tcp"),
            Some("^sm,self"),
            Some("^cuda_ipc"),
        ] {
            assert_eq!(with_tls_hint(error.clone(), tls), error, "{tls:?}");
        }
        for tls in ["tcp", "rc_mlx5,ud_mlx5,self", "cuda_ipc", "cuda_copy_extra"] {
            let hint = with_tls_hint(error.clone(), Some(tls)).to_string();
            assert!(hint.contains("add cuda_copy to UCX_TLS"), "{tls}: {hint}");
        }
        for tls in ["^cuda", "^sm,cuda_copy", "^all"] {
            let hint = with_tls_hint(error.clone(), Some(tls)).to_string();
            assert!(
                hint.contains("remove") && hint.contains("UCX_TLS"),
                "{tls}: {hint}"
            );
        }
    }
}
