//! Hash maps for the registry. `FxHashMap` (Fx hash, as in rustc) is much faster than SipHash for
//! short keys, but has no secret: use it only for keys this node generates. `NameMap` is for
//! names a peer chooses, which could otherwise be crafted to collide.

use std::hash::{BuildHasherDefault, Hasher};

const SEED: u64 = 0x51_7c_c1_b7_27_22_0a_95;

/// `HashMap` for keys a peer chooses (action and event names). Foldhash is seeded randomly for
/// each map, so colliding names cannot be planned, and costs about as much as Fx.
pub(crate) type NameMap<K, V> =
    std::collections::HashMap<K, V, foldhash::fast::SeedableRandomState>;

/// `HashMap` with the Fx hasher.
pub(crate) type FxHashMap<K, V> = std::collections::HashMap<K, V, BuildHasherDefault<FxHasher>>;

#[derive(Default, Clone, Copy)]
pub(crate) struct FxHasher(u64);

impl FxHasher {
    fn add(&mut self, word: u64) {
        self.0 = (self.0.rotate_left(5) ^ word).wrapping_mul(SEED);
    }
}

impl Hasher for FxHasher {
    fn write(&mut self, bytes: &[u8]) {
        let (words, rest) = bytes.as_chunks::<8>();
        for word in words {
            self.add(u64::from_le_bytes(*word));
        }
        let mut tail = [0u8; 8];
        tail[..rest.len()].copy_from_slice(rest);
        self.add(u64::from_le_bytes(tail));
    }

    fn write_u8(&mut self, byte: u8) {
        self.add(u64::from(byte));
    }

    fn finish(&self) -> u64 {
        self.0
    }
}
