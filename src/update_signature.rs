/* This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/. */

use anyhow::{bail, Context};
use base64::Engine;
use ed25519_dalek::{Signature, Verifier, VerifyingKey};

use crate::config;

// Public keys currently trusted to verify update signatures.
//
// Rotation model:
// - A bridge release temporarily contains both the active and pending public keys, while its
//   manifest remains signed by the old active key. Older binaries can therefore install it.
// - After the pending signer is promoted, the NEXT helper release removes the previous public
//   key. A client that missed the bridge must reinstall through Thunderbird's unsupported-helper
//   prompt; retaining retired verification keys indefinitely would retain their compromise risk.
// - Never make a new key sign the same release that first introduces its public key.
//
// Env override (comma-separated):
//   TM_UPDATE_PUBLIC_KEYS_BASE64="base64key1,base64key2"
pub const UPDATE_PUBLIC_KEYS_BASE64: &[&str] = &["/OXegyjt64MgpTdxla2NvQvUWHf8F8IJoyPyiax5A7k="];

pub fn make_signed_message(version: &str, platform: &str, sha256_hex: &str, url: &str) -> String {
    // Deterministic signing payload.
    //
    // We sign metadata rather than raw bytes so TB can validate “what is being installed”
    // and the host can validate the same without ambiguity.
    format!(
        "tabmail-native-fts|host_version={}|platform={}|sha256={}|url={}",
        version, platform, sha256_hex, url
    )
}

pub fn verify_update_signature(
    version: &str,
    platform: &str,
    sha256_hex: &str,
    url: &str,
    signature_base64: &str,
) -> anyhow::Result<()> {
    let mut keys: Vec<String> = vec![];
    if let Ok(v) = std::env::var("TM_UPDATE_PUBLIC_KEYS_BASE64") {
        keys.extend(
            v.split(',')
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty()),
        );
    }
    if keys.is_empty() {
        // Fallback to compiled-in list for production.
        keys.extend(
            UPDATE_PUBLIC_KEYS_BASE64
                .iter()
                .map(|s| s.to_string())
                .filter(|s| !s.is_empty()),
        );
    }
    if keys.is_empty() {
        bail!(
            "update signature verification not configured (missing UPDATE_PUBLIC_KEYS_BASE64 / TM_UPDATE_PUBLIC_KEYS_BASE64); host version {}",
            config::HOST_VERSION
        );
    }

    let msg = make_signed_message(version, platform, sha256_hex, url);

    let sig_bytes = base64::engine::general_purpose::STANDARD
        .decode(signature_base64)
        .context("invalid signature base64")?;
    let sig = Signature::from_slice(&sig_bytes).context("invalid signature bytes")?;

    for pk_b64 in keys {
        let pk_bytes = match base64::engine::general_purpose::STANDARD.decode(pk_b64) {
            Ok(b) => b,
            Err(_) => continue,
        };
        let pk_arr: [u8; 32] = match pk_bytes.as_slice().try_into() {
            Ok(a) => a,
            Err(_) => continue,
        };
        let vk = match VerifyingKey::from_bytes(&pk_arr) {
            Ok(vk) => vk,
            Err(_) => continue,
        };

        if vk.verify(msg.as_bytes(), &sig).is_ok() {
            return Ok(());
        }
    }

    bail!("update signature verification failed");
}

#[cfg(test)]
mod tests {
    use super::{make_signed_message, UPDATE_PUBLIC_KEYS_BASE64};
    use base64::Engine;
    use ed25519_dalek::{Signature, Verifier, VerifyingKey};

    // RFC 8032 section 7.1, TEST 1: the public key and its signature of the empty message.
    const RFC8032_TEST1_PUBLIC_KEY_BASE64: &str = "11qYAYKxCrfVS/7TyWQHOg7hcvPapiMlrwIaaPcHURo=";
    const RFC8032_TEST1_EMPTY_MESSAGE_SIGNATURE_BASE64: &str =
        "5VZDAMNgrHKQhuLMgG6CioSHfx645dl02HPgZSJJAVVfuIIVkKM7rMYeOXAc+bRr0lv18FlbviRlUUFDjnoQCw==";
    // OpenSSL's signature (`openssl pkeyutl -sign -rawin`) with TEST 1's key of `update_message()`.
    const OPENSSL_UPDATE_MESSAGE_SIGNATURE_BASE64: &str =
        "kJaSvSK0Zyf0dkGajc/khIVqYHl9XehHS5oX8o8KQE54TY5fsN4Pt1MbkEl9em243n6m7GfVQo/SH5qxG88hDA==";

    fn decode(text: &str) -> Vec<u8> {
        base64::engine::general_purpose::STANDARD.decode(text).unwrap()
    }

    // The key read the way `verify_update_signature` reads a trusted key.
    fn test_key() -> VerifyingKey {
        let bytes: [u8; 32] = decode(RFC8032_TEST1_PUBLIC_KEY_BASE64).as_slice().try_into().unwrap();
        VerifyingKey::from_bytes(&bytes).unwrap()
    }

    fn update_message(version: &str) -> String {
        make_signed_message(version, "darwin-arm64", &"0".repeat(64), "https://example.com/fts_helper")
    }

    // A trusted key the crate refused would make every installed helper refuse every update.
    #[test]
    fn every_trusted_key_reads_as_a_verifying_key() {
        assert!(!UPDATE_PUBLIC_KEYS_BASE64.is_empty());
        for key in UPDATE_PUBLIC_KEYS_BASE64 {
            let bytes: [u8; 32] = decode(key).as_slice().try_into().unwrap();
            let verifying_key = VerifyingKey::from_bytes(&bytes).unwrap();
            assert!(!verifying_key.is_weak());
        }
    }

    #[test]
    fn the_verifier_accepts_the_rfc_8032_test_1_signature() {
        let signature = Signature::from_slice(&decode(RFC8032_TEST1_EMPTY_MESSAGE_SIGNATURE_BASE64)).unwrap();
        assert!(test_key().verify(b"", &signature).is_ok());
        assert!(test_key().verify(b"x", &signature).is_err());
    }

    #[test]
    fn the_verifier_accepts_another_implementation_s_update_signature_and_refuses_any_change() {
        let bytes = decode(OPENSSL_UPDATE_MESSAGE_SIGNATURE_BASE64);
        let signature = Signature::from_slice(&bytes).unwrap();
        assert!(test_key().verify(update_message("0.12.7").as_bytes(), &signature).is_ok());
        assert!(test_key().verify(update_message("0.12.8").as_bytes(), &signature).is_err());

        let mut changed = bytes.clone();
        changed[0] ^= 1;
        let changed = Signature::from_slice(&changed).unwrap();
        assert!(test_key().verify(update_message("0.12.7").as_bytes(), &changed).is_err());
        assert!(Signature::from_slice(&bytes[..63]).is_err());
    }

    const RETIRED_BRIDGE_SIGNER_PUBLIC_KEY_BASE64: &str =
        "Uirza74DhxMIoj54D/XkTymObvX/SpZiG1l1g+6BADE=";
    const CURRENT_SIGNER_PUBLIC_KEY_BASE64: &str = "/OXegyjt64MgpTdxla2NvQvUWHf8F8IJoyPyiax5A7k=";

    #[test]
    fn production_trust_pool_excludes_the_retired_bridge_signer() {
        assert_eq!(
            UPDATE_PUBLIC_KEYS_BASE64,
            &[CURRENT_SIGNER_PUBLIC_KEY_BASE64]
        );
        assert!(!UPDATE_PUBLIC_KEYS_BASE64.contains(&RETIRED_BRIDGE_SIGNER_PUBLIC_KEY_BASE64));
    }
}
