// Ported from moleculerjs/moleculer src/middlewares/transmit/encryption.js

use aes::Aes256;
use cbc::cipher::{BlockDecryptMut, BlockEncryptMut, KeyIvInit, block_padding::Pkcs7};

use crate::{Codec, Transmit};

type Enc = cbc::Encryptor<Aes256>;
type Dec = cbc::Decryptor<Aes256>;

/// AES-256-CBC with PKCS7 padding, like Node's `createCipheriv("aes-256-cbc", password, iv)`.
/// The password bytes are the key as-is, so no key derivation happens.
#[derive(Clone)]
pub struct EncryptionCodec {
    key: [u8; 32],
    iv: [u8; 16],
}

/// Encrypts packets like the JS `Encryption` middleware.
pub type Encryption<T> = Transmit<T, EncryptionCodec>;

impl<T> Transmit<T, EncryptionCodec> {
    /// Wraps `inner`. `password` must be 32 bytes and `iv` 16 bytes (as Node requires).
    pub fn new(inner: T, password: impl AsRef<[u8]>, iv: impl AsRef<[u8]>) -> Result<Self, String> {
        let key = password
            .as_ref()
            .try_into()
            .map_err(|_| "aes-256-cbc password must be 32 bytes")?;
        let iv = iv
            .as_ref()
            .try_into()
            .map_err(|_| "aes-256-cbc iv must be 16 bytes")?;
        Ok(Self::wrap(inner, EncryptionCodec { key, iv }))
    }
}

impl Codec for EncryptionCodec {
    fn encode(&self, data: Vec<u8>) -> Result<Vec<u8>, String> {
        Ok(Enc::new(&self.key.into(), &self.iv.into()).encrypt_padded_vec_mut::<Pkcs7>(&data))
    }

    fn decode(&self, data: &[u8]) -> Result<Vec<u8>, String> {
        Dec::new(&self.key.into(), &self.iv.into())
            .decrypt_padded_vec_mut::<Pkcs7>(data)
            .map_err(|e| e.to_string())
    }
}
