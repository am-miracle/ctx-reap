use std::fmt;

use hmac::{Hmac, KeyInit, Mac};
use sha2::Sha256;

use super::{Digest, Owner};

pub const OWNER_KEY_LEN: usize = 32;

/// proxy-local secret that keys owner digests, so the store never sees credentials
#[derive(Clone, PartialEq, Eq)]
pub struct OwnerKey([u8; OWNER_KEY_LEN]);

impl OwnerKey {
    pub fn from_bytes(bytes: [u8; OWNER_KEY_LEN]) -> Self {
        Self(bytes)
    }

    pub fn as_bytes(&self) -> &[u8; OWNER_KEY_LEN] {
        &self.0
    }

    /// Requests without a credential share one anonymous owner. A conversation
    /// value narrows the scope within the credential's owner.
    pub fn owner(&self, authorization: Option<&[u8]>, conversation: Option<&[u8]>) -> Owner {
        let mut mac = Hmac::<Sha256>::new_from_slice(&self.0).expect("HMAC accepts any key length");
        mac.update(b"ctx-reap owner v1\0");
        for field in [authorization, conversation] {
            match field {
                None => mac.update(&[0]),
                Some(value) => {
                    mac.update(&[1]);
                    mac.update(&(value.len() as u64).to_le_bytes());
                    mac.update(value);
                }
            }
        }
        Owner(Digest(mac.finalize().into_bytes().into()))
    }
}

impl fmt::Debug for OwnerKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("OwnerKey(..)")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const KEY: OwnerKey = OwnerKey([7; OWNER_KEY_LEN]);

    #[test]
    fn same_credential_and_conversation_give_the_same_owner() {
        assert_eq!(
            KEY.owner(Some(b"Bearer sk-a"), Some(b"c1")),
            KEY.owner(Some(b"Bearer sk-a"), Some(b"c1"))
        );
        assert_eq!(KEY.owner(None, None), KEY.owner(None, None));
    }

    #[test]
    fn credentials_conversations_and_keys_separate_owners() {
        let base = KEY.owner(Some(b"Bearer sk-a"), None);

        for other in [
            KEY.owner(Some(b"Bearer sk-b"), None),
            KEY.owner(Some(b"Bearer sk-a"), Some(b"c1")),
            KEY.owner(None, None),
            OwnerKey([8; OWNER_KEY_LEN]).owner(Some(b"Bearer sk-a"), None),
        ] {
            assert_ne!(base, other);
        }
        assert_ne!(
            KEY.owner(Some(b"Bearer sk-a"), Some(b"c1")),
            KEY.owner(Some(b"Bearer sk-a"), Some(b"c2"))
        );
    }

    #[test]
    fn fields_cannot_shift_into_each_other() {
        assert_ne!(
            KEY.owner(Some(b"ab"), Some(b"c")),
            KEY.owner(Some(b"a"), Some(b"bc"))
        );
        assert_ne!(KEY.owner(Some(b"x"), None), KEY.owner(None, Some(b"x")));
        assert_ne!(KEY.owner(Some(b""), None), KEY.owner(None, None));
    }

    #[test]
    fn debug_hides_the_key() {
        assert_eq!(format!("{KEY:?}"), "OwnerKey(..)");
    }
}
