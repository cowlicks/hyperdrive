//! The manifest of a drive's blobs core, derived from the drive's own so that the drive's key is
//! enough to find both.
use blake2::{Blake2b, Digest, digest::consts::U32};
use hypercore::{Manifest, ManifestSigner};

/// Separates the namespaces derived here from other hashes. `crypto.namespace('hyperdrive', 1)[0]`
/// in JS.
const BLOBS: [u8; 32] = [
    0xF2, 0x17, 0xB7, 0x47, 0x16, 0x17, 0x84, 0xB4, 0x95, 0xCE, 0xEE, 0x3C, 0x42, 0x16, 0x3B, 0x07,
    0xDD, 0x62, 0xCB, 0x06, 0xDF, 0x26, 0xE2, 0x0E, 0x95, 0xBA, 0x4D, 0x43, 0x81, 0x23, 0xAE, 0xEB,
];

/// The manifest of the blobs core of the drive with this manifest and key: the same signers, each
/// in a namespace of its own. `None` if the drive's key is not its manifest's hash, in which case
/// its header names the blobs core. JS `Hyperdrive.getContentManifest`.
pub(crate) fn content_manifest(drive: &Manifest, drive_key: &[u8; 32]) -> Option<Manifest> {
    if drive.version < 1 || drive.is_compat(drive_key) {
        return None;
    }
    let signers = drive
        .signers
        .iter()
        .map(|signer| ManifestSigner {
            namespace: Blake2b::<U32>::new()
                .chain_update(BLOBS)
                .chain_update(drive_key)
                .chain_update(signer.namespace)
                .finalize()
                .into(),
            public_key: signer.public_key,
        })
        .collect();
    Some(Manifest {
        version: drive.version,
        allow_patch: drive.allow_patch,
        quorum: drive.quorum,
        signers,
        prologue: None,
        linked: None,
        user_data: None,
    })
}

#[cfg(test)]
mod test {
    use super::*;
    use data_encoding::HEXLOWER;

    /// The expected keys are from JS hyperdrive 13.3.4's `getContentKey`.
    #[test]
    fn blobs_key_is_the_one_js_derives() {
        let drive = Manifest {
            signers: vec![ManifestSigner {
                namespace: [1; 32],
                public_key: [2; 32],
            }],
            ..Manifest::default_signer([2; 32])
        };
        let drive_key = drive.hash().unwrap();
        assert_eq!(
            HEXLOWER.encode(&drive_key),
            "1068fedaac5649be14a8f43ccbc5fb1310035f2e7ac8141d758c1d8236a12218"
        );
        let blobs = content_manifest(&drive, &drive_key).unwrap();
        assert_eq!(
            HEXLOWER.encode(&blobs.hash().unwrap()),
            "cdd8e6165f19aaa08628c021bd7654427673a89aac8bec9c94ba953186d85949"
        );
    }

    #[test]
    fn a_compat_drive_has_no_derived_blobs_manifest() {
        let key = [2; 32];
        assert_eq!(content_manifest(&Manifest::compat_signer(key), &key), None);
        assert_eq!(content_manifest(&Manifest::default_signer(key), &key), None);
    }
}
