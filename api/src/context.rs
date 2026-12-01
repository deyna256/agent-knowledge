use crate::diagnostics::Reason;
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use sha2::{Digest, Sha256};

pub const HEADER: &str = "x-index-context";
pub const MAX_BYTES: usize = 16 * 1024;

#[derive(Clone, Debug, Default)]
pub struct IndexContext(Option<String>);

impl IndexContext {
    pub fn new(value: Option<String>) -> Result<Self, Reason> {
        let text = value
            .unwrap_or_default()
            .replace("\r\n", "\n")
            .replace('\r', "\n");
        let text = text.trim();
        if text.len() > MAX_BYTES {
            return Err(Reason::Input);
        }
        Ok(Self((!text.is_empty()).then(|| text.to_owned())))
    }

    pub fn text(&self) -> Option<&str> {
        self.0.as_deref()
    }

    pub fn hash(&self) -> Option<String> {
        self.text()
            .map(|text| format!("{:x}", Sha256::digest(text.as_bytes())))
    }

    pub fn index_key(&self, source: &str) -> String {
        let Some(text) = self.text() else {
            return source.to_owned();
        };
        let mut digest = Sha256::new();
        digest.update(b"agent-knowledge:context:v1\0");
        for offset in (0..source.len()).step_by(2) {
            digest.update([u8::from_str_radix(&source[offset..offset + 2], 16)
                .expect("validated source digest")]);
        }
        digest.update(text.as_bytes());
        format!("{:x}", digest.finalize())
    }

    pub fn encoded(&self) -> Option<String> {
        self.text()
            .map(|text| URL_SAFE_NO_PAD.encode(text.as_bytes()))
    }

    pub fn decode(encoded: Option<&[u8]>) -> Result<Self, Reason> {
        let Some(encoded) = encoded else {
            return Ok(Self::default());
        };
        if encoded.len() > MAX_BYTES.div_ceil(3) * 4 {
            return Err(Reason::Input);
        }
        let bytes = URL_SAFE_NO_PAD.decode(encoded).map_err(|_| Reason::Input)?;
        Self::new(Some(String::from_utf8(bytes).map_err(|_| Reason::Input)?))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn optional_context_preserves_source_identity_and_canonicalizes_unicode() {
        let source = "a".repeat(64);
        for value in [None, Some("\u{a0}\t\r\n".into())] {
            let context = IndexContext::new(value).unwrap();
            assert_eq!(context.index_key(&source), source);
            assert!(context.hash().is_none());
        }
        let context =
            IndexContext::new(Some("\u{2003}Python\r\nassignment\r\u{3000}".into())).unwrap();
        assert_eq!(context.text(), Some("Python\nassignment"));
        assert_ne!(context.index_key(&source), source);
        assert_eq!(
            IndexContext::decode(context.encoded().as_deref().map(str::as_bytes))
                .unwrap()
                .hash(),
            context.hash()
        );
        assert!(IndexContext::new(Some("x".repeat(MAX_BYTES + 1))).is_err());
        assert!(IndexContext::decode(Some(b"invalid%")).is_err());
    }
}
