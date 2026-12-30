// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! The wire marker: the velo wire a node speaks, carried in its address.
//!
//! Each node puts one entry, [`MARKER_KEY`], in its `WorkerAddress`. The
//! entry is not a transport. Every transport reads only its own key, so a
//! velo 0.22 node, which has no marker, ignores it.
//!
//! The value is a MessagePack map, not a compact array. A later release can
//! add keys, and this one ignores them. A later release never removes or
//! changes `wire` or `oldest`.
//!
//! Two nodes can talk when each one's wire is at or above the other's
//! `oldest`. The newer node adapts to the older one.
//! `VeloBackend::register_peer` refuses a peer outside that window.

use serde::{Deserialize, Serialize};
use velo_ext::{InstanceId, WorkerAddress};

/// The `WorkerAddress` key of the marker. The `velo.` prefix is for velo's
/// own entries, not for transports.
pub(crate) const MARKER_KEY: &str = "velo.wire";

/// The wire this release speaks. It is the crate minor while velo is 0.x.
pub(crate) const WIRE: u32 = 24;

/// The oldest wire this release talks to.
///
/// Its own constant, never computed from [`WIRE`]: a release can widen its
/// window past the previous line, or narrow it for a deliberate break.
pub(crate) const OLDEST: u32 = 22;

/// The wire of a peer with no marker: velo 0.22 or older, the last line before
/// the marker existed. Stays 22 when [`OLDEST`] moves past it.
pub(crate) const UNMARKED_WIRE: u32 = 22;

/// The oldest wire the next release will talk to. A peer with a marker below
/// it is told, once, that the next release will refuse it.
pub(crate) const NEXT_OLDEST: u32 = 23;

/// The newest wire `velo_wire_peers` names. A later line that keeps this one
/// in its window can share a fleet with it for many releases, so the range
/// reaches 32 lines past this one. It still ends: the peer picks its wire, and
/// a series stays in a registry after its gauge returns to zero, so a wire past
/// this reads `other`.
const NEWEST_LABELED: u32 = WIRE + 32;

// `UNMARKED_WIRE` is fixed at 22; the window must hold `NEXT_OLDEST` and `WIRE`.
const _: () = assert!(UNMARKED_WIRE == 22 && UNMARKED_WIRE <= WIRE);
const _: () = assert!(OLDEST <= NEXT_OLDEST && NEXT_OLDEST <= WIRE);

/// The marker's value.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Marker {
    /// The wire the node speaks.
    pub wire: u32,
    /// The oldest wire the node talks to.
    pub oldest: u32,
    /// The node's crate version. Not used in any decision.
    #[serde(default)]
    pub release: String,
    /// Features that depend on the node's configuration. None yet.
    #[serde(default)]
    pub caps: Vec<String>,
}

impl Marker {
    /// This node's marker.
    pub(crate) fn local() -> Self {
        Self {
            wire: WIRE,
            oldest: OLDEST,
            release: env!("CARGO_PKG_VERSION").to_string(),
            caps: Vec::new(),
        }
    }

    /// The marker as a MessagePack map.
    pub(crate) fn encode(&self) -> Vec<u8> {
        crate::wire::encode_msgpack(self).expect("a marker of plain fields always encodes")
    }

    /// Read a whole marker. A peer's is read as a [`Window`] instead.
    #[cfg(test)]
    pub(crate) fn decode(bytes: &[u8]) -> Result<Self, rmp_serde::decode::Error> {
        rmp_serde::from_slice(bytes)
    }
}

/// The part of a peer's marker that this release reads. It leaves out the rest,
/// so a later release that changes the type of `release` or `caps` is still
/// admitted.
#[derive(Deserialize)]
struct Window {
    wire: u32,
    oldest: u32,
}

/// What this node knows of a peer's wire.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct PeerWire {
    /// The wire the peer speaks.
    pub wire: u32,
    /// The oldest wire the peer talks to. 0 for a peer with no marker,
    /// because it checks nothing.
    pub oldest: u32,
    /// Whether the peer's address had a marker.
    pub marked: bool,
}

impl PeerWire {
    /// A peer with no marker.
    pub(crate) const UNMARKED: Self = Self {
        wire: UNMARKED_WIRE,
        oldest: 0,
        marked: false,
    };

    /// Read a peer's wire from its address.
    ///
    /// An address that does not decode at all reads as unmarked. The
    /// transports then refuse it, as they did before the marker existed.
    pub(crate) fn of(address: &WorkerAddress) -> Result<Self, rmp_serde::decode::Error> {
        match address.get_entry(MARKER_KEY) {
            Ok(Some(bytes)) => {
                let Window { wire, oldest } = rmp_serde::from_slice(&bytes)?;
                Ok(Self {
                    wire,
                    oldest,
                    marked: true,
                })
            }
            Ok(None) | Err(_) => Ok(Self::UNMARKED),
        }
    }

    /// Whether this node and the peer can talk: each one's wire is at or
    /// above the other's oldest.
    pub(crate) fn is_compatible(&self) -> bool {
        self.wire >= OLDEST && WIRE >= self.oldest
    }

    /// The `velo_wire_peers` label: the wire, `none` without a marker, or
    /// `other` for a wire outside `OLDEST` to [`NEWEST_LABELED`].
    pub(crate) fn label(&self) -> String {
        if !self.marked {
            "none".to_string()
        } else if (OLDEST..=NEWEST_LABELED).contains(&self.wire) {
            self.wire.to_string()
        } else {
            "other".to_string()
        }
    }

    /// What to tell an operator about a peer the first time this node
    /// registers it.
    pub(crate) fn notice(&self) -> Option<Notice> {
        if !self.marked {
            Some(Notice::Unmarked)
        } else if self.wire < NEXT_OLDEST {
            Some(Notice::NextReleaseRefuses)
        } else {
            None
        }
    }

    /// Log [`notice`](Self::notice), if there is one.
    pub(crate) fn warn_on_first_sight(&self, peer: InstanceId) {
        match self.notice() {
            Some(Notice::Unmarked) => tracing::warn!(
                %peer,
                "peer has no velo wire marker: it runs velo 0.22 or older. Please consider \
                 upgrading to 0.23 where wire format and back compatibility check will begin"
            ),
            Some(Notice::NextReleaseRefuses) => tracing::warn!(
                %peer,
                wire = self.wire,
                "peer runs velo wire {} (velo 0.{}); velo 0.{} will refuse it. Please \
                 consider upgrading it to velo 0.{} or later",
                self.wire,
                self.wire,
                WIRE + 1,
                NEXT_OLDEST
            ),
            None => {}
        }
    }
}

/// Why a newly registered peer is worth a warning.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Notice {
    /// The peer has no marker: velo 0.22 or older.
    Unmarked,
    /// The peer's wire is below [`NEXT_OLDEST`].
    NextReleaseRefuses,
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The wire version is the crate minor. A version bump that forgets the
    /// wire fails here.
    #[test]
    fn the_wire_version_is_the_crate_minor() {
        assert_eq!(
            env!("CARGO_PKG_VERSION_MAJOR"),
            "0",
            "at 1.0 the wire version moves to the major; revisit this module"
        );
        let minor: u32 = env!("CARGO_PKG_VERSION_MINOR").parse().unwrap();
        assert_eq!(WIRE, minor);
    }

    /// The window from this node's side, at 0.24 (wire 24, oldest 22).
    #[test]
    fn the_window_admits_each_side_only_within_the_others_oldest() {
        let peer = |wire, oldest| PeerWire {
            wire,
            oldest,
            marked: true,
        };
        let cases = [
            (peer(24, 22), true, "the same line"),
            (peer(23, 22), true, "0.23, the line before"),
            (peer(22, 21), true, "0.22, had it a marker"),
            (peer(25, 23), true, "0.25, whose window reaches 23"),
            (
                peer(26, 24),
                true,
                "a newer line that widened its window to 24",
            ),
            (peer(26, 25), false, "0.26: its window starts above 24"),
            (peer(25, 25), false, "a newer line that narrowed its window"),
            (peer(21, 20), false, "below this node's oldest"),
            (PeerWire::UNMARKED, true, "no marker: velo 0.22"),
        ];
        for (peer, expected, what) in cases {
            assert_eq!(peer.is_compatible(), expected, "{what}: {peer:?}");
        }
    }

    #[test]
    fn a_peer_is_noticed_without_a_marker_or_below_next_oldest() {
        let peer = |wire, oldest| PeerWire {
            wire,
            oldest,
            marked: true,
        };
        assert_eq!(PeerWire::UNMARKED.notice(), Some(Notice::Unmarked));
        assert_eq!(PeerWire::UNMARKED.label(), "none");
        assert_eq!(peer(22, 21).notice(), Some(Notice::NextReleaseRefuses));
        assert_eq!(peer(23, 22).notice(), None);
        assert_eq!(peer(24, 23).notice(), None);
        assert_eq!(peer(24, 23).label(), "24");
    }

    /// A later line keeps its own label, so a node can tell apart the lines
    /// it meets. The peer picks its wire, so the range ends: past
    /// `NEWEST_LABELED` a wire reads `other`, or one peer could add a series
    /// for every value it sends.
    #[test]
    fn the_wire_label_names_later_lines_up_to_a_bound() {
        let peer = |wire| PeerWire {
            wire,
            oldest: OLDEST,
            marked: true,
        };
        assert_eq!(PeerWire::UNMARKED.label(), "none");
        assert_eq!(peer(22).label(), "22");
        assert_eq!(peer(23).label(), "23");
        assert_eq!(peer(24).label(), "24");
        assert_eq!(peer(25).label(), "25");
        assert_eq!(peer(56).label(), "56");
        assert_eq!(peer(57).label(), "other");
        assert_eq!(peer(u32::MAX).label(), "other");
    }

    fn address(entries: &[(&str, &[u8])]) -> WorkerAddress {
        let map: std::collections::HashMap<&str, &[u8]> = entries.iter().copied().collect();
        WorkerAddress::from_encoded(rmp_serde::to_vec(&map).unwrap())
    }

    #[test]
    fn a_peers_wire_is_read_from_its_address() {
        let local = Marker::local().encode();
        let marked = address(&[("tcp", b"endpoint"), (MARKER_KEY, &local)]);
        assert_eq!(
            PeerWire::of(&marked).unwrap(),
            PeerWire {
                wire: WIRE,
                oldest: OLDEST,
                marked: true
            }
        );

        let unmarked = address(&[("tcp", b"endpoint")]);
        assert_eq!(PeerWire::of(&unmarked).unwrap(), PeerWire::UNMARKED);
        let undecodable = WorkerAddress::from_encoded(&b"not an address"[..]);
        assert_eq!(PeerWire::of(&undecodable).unwrap(), PeerWire::UNMARKED);

        let garbage = address(&[("tcp", b"endpoint"), (MARKER_KEY, b"\xc1")]);
        assert!(PeerWire::of(&garbage).is_err());
    }

    #[test]
    fn the_marker_round_trips() {
        let marker = Marker::local();
        assert_eq!(Marker::decode(&marker.encode()).unwrap(), marker);
        assert_eq!(marker.release, env!("CARGO_PKG_VERSION"));
    }

    /// A map, not an array, so that a later release can add keys. 0x80 to
    /// 0x8f is a MessagePack fixmap.
    #[test]
    fn the_marker_is_a_map_with_named_keys() {
        let bytes = Marker::local().encode();
        assert_eq!(bytes[0] & 0xf0, 0x80, "not a fixmap: {bytes:02x?}");
        let map: std::collections::BTreeMap<String, serde::de::IgnoredAny> =
            rmp_serde::from_slice(&bytes).unwrap();
        let keys: Vec<&str> = map.keys().map(String::as_str).collect();
        assert_eq!(keys, ["caps", "oldest", "release", "wire"]);
    }

    /// A later release adds keys. This one reads the marker and ignores them.
    #[test]
    fn a_marker_with_keys_from_a_later_release_decodes() {
        #[derive(Serialize)]
        struct Later {
            wire: u32,
            oldest: u32,
            release: &'static str,
            caps: Vec<&'static str>,
            routes: Vec<u32>,
        }
        let bytes = rmp_serde::to_vec_named(&Later {
            wire: 25,
            oldest: 24,
            release: "0.25.0",
            caps: vec!["velo.mux/3"],
            routes: vec![1, 2],
        })
        .unwrap();
        let marker = Marker::decode(&bytes).unwrap();
        assert_eq!((marker.wire, marker.oldest), (25, 24));
        assert_eq!(marker.caps, ["velo.mux/3"]);
    }

    /// A 0.23 node in the field cannot be changed, so the entries it does not
    /// use must never decide whether it admits a peer. A later release can
    /// give `caps` or `release` another type, and its window still decides.
    #[test]
    fn a_later_type_for_release_or_caps_does_not_refuse_the_peer() {
        #[derive(Serialize)]
        struct Later {
            wire: u32,
            oldest: u32,
            release: Option<String>,
            caps: std::collections::BTreeMap<&'static str, u32>,
        }
        let bytes = rmp_serde::to_vec_named(&Later {
            wire: 24,
            oldest: 23,
            release: None,
            caps: [("velo.mux", 3)].into(),
        })
        .unwrap();
        let peer = PeerWire::of(&address(&[("tcp", b"endpoint"), (MARKER_KEY, &bytes)])).unwrap();
        assert_eq!((peer.wire, peer.oldest), (24, 23));
        assert!(peer.is_compatible());
    }

    /// A marker without `release` or `caps` still decodes. Without `wire` or
    /// `oldest`, or with bytes that are not a marker, it does not.
    #[test]
    fn only_wire_and_oldest_are_required() {
        #[derive(Serialize)]
        struct Bare {
            wire: u32,
            oldest: u32,
        }
        let bare = rmp_serde::to_vec_named(&Bare {
            wire: 23,
            oldest: 22,
        })
        .unwrap();
        let marker = Marker::decode(&bare).unwrap();
        assert!(marker.release.is_empty() && marker.caps.is_empty());

        #[derive(Serialize)]
        struct NoOldest {
            wire: u32,
        }
        let no_oldest = rmp_serde::to_vec_named(&NoOldest { wire: 23 }).unwrap();
        assert!(Marker::decode(&no_oldest).is_err());
        assert!(Marker::decode(b"").is_err());
        assert!(Marker::decode(b"not msgpack").is_err());
    }
}
