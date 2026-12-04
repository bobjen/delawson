use crate::ids::{DiskId, EnId, ExtentId, SnId};
use crate::time::TimeSec;
use crate::{Error, Result};
use aegis::aegis256x2::Aegis256X2;
use hkdf::Hkdf;
use sha2::Sha256;

/// The initial master key, 256 bits. KS assigns master keys effective times;
/// this key is the initial epoch.
pub const MASTER_KEY: [u8; 32] = [
    0xde, 0xad, 0xbe, 0xef, 0xde, 0xad, 0xbe, 0xef, 0xde, 0xad, 0xbe, 0xef, 0xde, 0xad, 0xbe, 0xef,
    0xde, 0xad, 0xbe, 0xef, 0xde, 0xad, 0xbe, 0xef, 0xde, 0xad, 0xbe, 0xef, 0xde, 0xad, 0xbe, 0xef,
];

/// SnMasterKey request AD, for SN keys derived from a master-key epoch.
pub const MASTER_KEY_AD: &[u8] = b"sn-master-key";

pub fn sn_key(master_key: &[u8; 32], sn_id: SnId, day_start: TimeSec) -> [u8; 32] {
    let mut info = [0u8; 16];
    info[..8].copy_from_slice(&sn_id.get().to_le_bytes());
    info[8..].copy_from_slice(&day_start.number().to_le_bytes());
    let hk = Hkdf::<Sha256>::new(None, master_key);
    let mut okm = [0u8; 32];
    hk.expand(&info, &mut okm).expect("32 bytes is valid for HKDF-SHA256");
    okm
}

/// Daily EN key, domain-separated from SN keys and scoped to one EN.
pub fn en_key(master_key: &[u8; 32], en_id: EnId, epoch: TimeSec) -> [u8; 32] {
    let mut info = [0u8; 16];
    info[..8].copy_from_slice(&en_id.get().to_le_bytes());
    info[8..].copy_from_slice(&epoch.number().to_le_bytes());
    let hk = Hkdf::<Sha256>::new(Some(b"en-daily-key"), master_key);
    let mut okm = [0u8; 32];
    hk.expand(&info, &mut okm).expect("32 bytes is valid for HKDF-SHA256");
    okm
}

pub fn extent_key(
    sn_daily_key: &[u8; 32],
    sn_id: SnId,
    extent_id: ExtentId,
    ts: TimeSec,
) -> [u8; 32] {
    let mut info = [0u8; 20];
    info[..8].copy_from_slice(&sn_id.get().to_le_bytes());
    info[8..12].copy_from_slice(&extent_id.get().to_le_bytes());
    info[12..20].copy_from_slice(&ts.number().to_le_bytes());
    let hk = Hkdf::<Sha256>::new(None, sn_daily_key);
    let mut okm = [0u8; 32];
    hk.expand(&info, &mut okm).expect("32 bytes is valid for HKDF-SHA256");
    okm
}

/// Bind both extent-local starting coordinates to the block key and nonce.
/// Fixed-width fields make the context unambiguous; neither coordinate alone is unique.
pub fn derive_block_secrets(
    extent_key: &[u8; 32],
    offset: u64,
    record: u64,
) -> ([u8; 32], [u8; 32]) {
    let mut info = [0u8; 16];
    info[..8].copy_from_slice(&offset.to_le_bytes());
    info[8..].copy_from_slice(&record.to_le_bytes());
    let hk = Hkdf::<Sha256>::new(None, extent_key);
    let mut okm = [0u8; 64];
    hk.expand(&info, &mut okm).expect("64 bytes is valid for HKDF-SHA256");
    let mut key = [0u8; 32];
    let mut nonce = [0u8; 32];
    key.copy_from_slice(&okm[..32]);
    nonce.copy_from_slice(&okm[32..]);
    (key, nonce)
}

/// Derive secrets for one authenticated stage-file batch.
pub fn derive_stage_secrets(
    en_daily_key: &[u8; 32],
    stage_time: TimeSec,
    en_id: EnId,
    disk_id: DiskId,
    stage_id: u16,
    offset: u32,
) -> ([u8; 32], [u8; 32]) {
    let mut info = [0u8; 24];
    info[..8].copy_from_slice(&stage_time.number().to_le_bytes());
    info[8..16].copy_from_slice(&en_id.get().to_le_bytes());
    info[16..18].copy_from_slice(&disk_id.get().to_le_bytes());
    info[18..20].copy_from_slice(&stage_id.to_le_bytes());
    info[20..24].copy_from_slice(&offset.to_le_bytes());
    let hk = Hkdf::<Sha256>::new(Some(b"en-stage-batch"), en_daily_key);
    let mut okm = [0u8; 64];
    hk.expand(&info, &mut okm).expect("64 bytes is valid for HKDF-SHA256");
    let mut key = [0u8; 32];
    let mut nonce = [0u8; 32];
    key.copy_from_slice(&okm[..32]);
    nonce.copy_from_slice(&okm[32..]);
    (key, nonce)
}

pub fn encrypt_block(
    key: &[u8; 32],
    nonce: &[u8; 32],
    ad: &[u8],
    body: &[u8],
) -> (Vec<u8>, [u8; 16]) {
    let cipher = Aegis256X2::<16>::new(key, nonce);
    cipher.encrypt(body, ad)
}

pub fn decrypt_block(
    key: &[u8; 32],
    nonce: &[u8; 32],
    ad: &[u8],
    sealed: &[u8],
    tag: &[u8; 16],
) -> Result<Vec<u8>> {
    let cipher = Aegis256X2::<16>::new(key, nonce);
    cipher.decrypt(sealed, tag, ad).map_err(|e| Error::new(format!("decryption failed: {e}")))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn block_identity_includes_byte_and_record_offsets() {
        let extent = [7; 32];
        let base = derive_block_secrets(&extent, 0, 0);
        assert_ne!(base, derive_block_secrets(&extent, 0, 1));
        assert_ne!(base, derive_block_secrets(&extent, 1, 0));
        assert_ne!(derive_block_secrets(&extent, 0, 1), derive_block_secrets(&extent, 1, 0));
        assert_eq!(base, derive_block_secrets(&extent, 0, 0));
    }

    #[test]
    fn block_encryption_uses_full_key_and_nonce() {
        let (key, nonce) = derive_block_secrets(&[7; 32], 12, 34);
        let (cipher, tag) = encrypt_block(&key, &nonce, b"metadata", b"data");
        assert_eq!(decrypt_block(&key, &nonce, b"metadata", &cipher, &tag).unwrap(), b"data");
        let mut wrong_key = key;
        wrong_key[31] ^= 1;
        assert!(decrypt_block(&wrong_key, &nonce, b"metadata", &cipher, &tag).is_err());
        let mut wrong_nonce = nonce;
        wrong_nonce[31] ^= 1;
        assert!(decrypt_block(&key, &wrong_nonce, b"metadata", &cipher, &tag).is_err());
    }
}
