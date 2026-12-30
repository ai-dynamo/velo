// SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! How a test checks that a listening socket was closed.
//!
//! A connect to the freed port, or a bind of it, cannot tell: another test or
//! another process can take the port the moment it is free.

use std::net::SocketAddrV4;
use std::os::fd::RawFd;
use std::path::{Path, PathBuf};

/// The `/proc/self/fd` link text of a socket, `socket:[<inode>]`, or `None`
/// on a host without procfs (macOS, or `/proc` hidden).
pub(crate) fn socket_link(fd: RawFd) -> Option<PathBuf> {
    if !Path::new("/proc/self/fd").exists() {
        eprintln!("no /proc/self/fd here: the closed tests skip their socket check");
        return None;
    }
    Some(std::fs::read_link(format!("/proc/self/fd/{fd}")).unwrap())
}

/// As [`socket_link`], for the socket that listens on `addr`, when the test
/// does not have its descriptor. `None` means only that there is no procfs.
///
/// # Panics
///
/// If nothing listens on `addr`. A `None` there would skip the caller's check.
pub(crate) fn listener_link(addr: SocketAddrV4) -> Option<PathBuf> {
    const LISTEN: &str = "0A";
    let ip = u32::from_ne_bytes(addr.ip().octets());
    let local = format!("{ip:08X}:{:04X}", addr.port());
    // The kernel writes the table in pieces, so a read can miss a row while
    // other tests open and close sockets.
    for _ in 0..10 {
        let table = std::fs::read_to_string("/proc/net/tcp").ok()?;
        let link = table.lines().skip(1).find_map(|line| {
            let fields: Vec<&str> = line.split_whitespace().collect();
            (fields[1] == local && fields[3] == LISTEN)
                .then(|| PathBuf::from(format!("socket:[{}]", fields[9])))
        });
        if link.is_some() {
            return link;
        }
    }
    panic!("no listener on {addr} in /proc/net/tcp");
}

/// Whether any file descriptor of this process still refers to the socket
/// whose link text is `link`.
pub(crate) fn socket_is_open(link: &Path) -> bool {
    std::fs::read_dir("/proc/self/fd")
        .unwrap()
        .filter_map(Result::ok)
        .any(|fd| std::fs::read_link(fd.path()).is_ok_and(|l| l == link))
}
