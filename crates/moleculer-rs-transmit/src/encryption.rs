// Ported from moleculerjs/moleculer src/middlewares/transmit/encryption.js

use aes::{Aes128, Aes192, Aes256};
use cbc::cipher::{BlockModeDecrypt, BlockModeEncrypt, KeyIvInit, block_padding::Pkcs7};

use crate::{Codec, Transmit};

/// AES-CBC with PKCS7 padding, like Node's `createCipheriv("aes-256-cbc", password, iv)`.
/// The password bytes are the key as-is, so no key derivation happens; its length picks
/// AES-128, AES-192 or AES-256 (`aes-128-cbc` ... `aes-256-cbc` of Node).
///
/// Security: the IV is fixed and there is no MAC, as in Moleculer JS (needed for the wire to
/// match). This keeps packets secret from passive readers but does not protect their
/// integrity: an attacker who can write to the broker can tamper with or replay packets.
/// Keep the cluster on a private network and use broker TLS and authentication as well.
#[derive(Clone)]
pub struct EncryptionCodec {
    key: Vec<u8>,
    iv: [u8; 16],
}

/// Encrypts packets like the JS `Encryption` middleware.
pub type Encryption<T> = Transmit<T, EncryptionCodec>;

impl<T> Transmit<T, EncryptionCodec> {
    /// Wraps `inner`. `password` must be 16, 24 or 32 bytes (AES-128, -192 or -256, as Node
    /// requires for the algorithm) and `iv` 16 bytes.
    pub fn new(inner: T, password: impl AsRef<[u8]>, iv: impl AsRef<[u8]>) -> Result<Self, String> {
        let key = password.as_ref().to_vec();
        if !matches!(key.len(), 16 | 24 | 32) {
            return Err("the password must be 16, 24 or 32 bytes (AES-128, -192 or -256)".into());
        }
        let iv = iv
            .as_ref()
            .try_into()
            .map_err(|_| "the aes-cbc iv must be 16 bytes")?;
        Ok(Self::wrap(inner, EncryptionCodec { key, iv }))
    }
}

impl Codec for EncryptionCodec {
    fn encode(&self, data: Vec<u8>) -> Result<Vec<u8>, String> {
        let (key, iv) = (&self.key[..], &self.iv[..]);
        let wrong = |e: cbc::cipher::InvalidLength| e.to_string();
        Ok(match key.len() {
            16 => cbc::Encryptor::<Aes128>::new_from_slices(key, iv)
                .map_err(wrong)?
                .encrypt_padded_vec::<Pkcs7>(&data),
            24 => cbc::Encryptor::<Aes192>::new_from_slices(key, iv)
                .map_err(wrong)?
                .encrypt_padded_vec::<Pkcs7>(&data),
            _ => cbc::Encryptor::<Aes256>::new_from_slices(key, iv)
                .map_err(wrong)?
                .encrypt_padded_vec::<Pkcs7>(&data),
        })
    }

    fn decode(&self, data: &[u8]) -> Result<Vec<u8>, String> {
        let (key, iv) = (&self.key[..], &self.iv[..]);
        let wrong = |e: cbc::cipher::InvalidLength| e.to_string();
        match key.len() {
            16 => cbc::Decryptor::<Aes128>::new_from_slices(key, iv)
                .map_err(wrong)?
                .decrypt_padded_vec::<Pkcs7>(data),
            24 => cbc::Decryptor::<Aes192>::new_from_slices(key, iv)
                .map_err(wrong)?
                .decrypt_padded_vec::<Pkcs7>(data),
            _ => cbc::Decryptor::<Aes256>::new_from_slices(key, iv)
                .map_err(wrong)?
                .decrypt_padded_vec::<Pkcs7>(data),
        }
        .map_err(|e| e.to_string())
    }
}
