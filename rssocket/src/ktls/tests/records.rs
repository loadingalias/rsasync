//! The TLS 1.3 records of a peer with no kernel TLS. It opens each record that the socket under test
//! sends, and seals each record that the socket receives, with the AEAD of rscrypto, by the nonce and
//! the additional data of RFC 8446, section 5. The tests of the streams of rsasync share this file.

use std::io::Read as _;
use std::net::TcpStream;
use std::vec::Vec;

use rscrypto::aead::Nonce96;
use rscrypto::aead::expert::AeadWithNonce as _;
use rscrypto::{Aead as _, Aes128Gcm, Aes128GcmKey, Aes256Gcm, Aes256GcmKey, ChaCha20Poly1305, ChaCha20Poly1305Key};

use super::{ContentType, Keys, Suite};

/// The sequence number of the first record of each direction. It is not 0, so an install that gives
/// the kernel another sequence number fails the first record.
pub(super) const FIRST: u64 = 7;

/// A KeyUpdate handshake message with `update_not_requested` (RFC 8446, section 4.6.3).
const KEY_UPDATE: [u8; 5] = [24, 0, 0, 1, 0];

/// The records of each content type that a test sends in each direction.
pub(super) const RECORDS: [(ContentType, &[u8]); 3] = [
    (ContentType::APPLICATION_DATA, b"hello"),
    (ContentType::ALERT, &[1, 0]),
    (ContentType::HANDSHAKE, &KEY_UPDATE),
];

/// The keys of `suite` whose key bytes are `byte`, with an IV of other bytes.
pub(super) const fn keys(suite: Suite, byte: u8) -> Keys {
    let iv = [byte ^ 0x30; 12];
    match suite {
        Suite::Aes128Gcm => Keys::Aes128Gcm { key: [byte; 16], iv },
        Suite::Aes256Gcm => Keys::Aes256Gcm { key: [byte; 32], iv },
        Suite::ChaCha20Poly1305 => Keys::ChaCha20Poly1305 { key: [byte; 32], iv },
    }
}

/// The AEAD of one suite, from rscrypto.
enum Cipher {
    Aes128Gcm(Aes128Gcm),
    Aes256Gcm(Aes256Gcm),
    ChaCha20Poly1305(ChaCha20Poly1305),
}

/// The records of one direction, which the test seals or opens with rscrypto.
pub(super) struct Traffic {
    cipher: Cipher,
    iv: [u8; 12],
    sequence: u64,
}

impl Traffic {
    /// The records with `keys` from the sequence number `sequence`.
    pub(super) fn new(keys: &Keys, sequence: u64) -> Self {
        let (cipher, iv) = match keys {
            Keys::Aes128Gcm { key, iv } => (Cipher::Aes128Gcm(Aes128Gcm::new(&Aes128GcmKey::from_bytes(*key))), *iv),
            Keys::Aes256Gcm { key, iv } => (Cipher::Aes256Gcm(Aes256Gcm::new(&Aes256GcmKey::from_bytes(*key))), *iv),
            Keys::ChaCha20Poly1305 { key, iv } => (
                Cipher::ChaCha20Poly1305(ChaCha20Poly1305::new(&ChaCha20Poly1305Key::from_bytes(*key))),
                *iv,
            ),
        };
        Self { cipher, iv, sequence }
    }

    /// The nonce of the next record: the IV, with the sequence number in network byte order
    /// combined into its last 8 bytes (RFC 8446, section 5.3). The sequence number then advances.
    fn nonce(&mut self) -> Nonce96 {
        let mut nonce = self.iv;
        for (byte, sequence) in nonce[4..].iter_mut().zip(self.sequence.to_be_bytes()) {
            *byte ^= sequence;
        }
        self.sequence += 1;
        Nonce96::from_bytes(nonce)
    }

    /// One record of `content` and `content_type`, with no padding: the header, then the sealed
    /// content, its type, and the tag (RFC 8446, section 5.2).
    pub(super) fn seal(&mut self, content_type: ContentType, content: &[u8]) -> Vec<u8> {
        let inner = [content, &[content_type.0]].concat();
        let header = header(inner.len() + 16);
        let nonce = self.nonce();
        let body = match &self.cipher {
            Cipher::Aes128Gcm(cipher) => cipher.encrypt_to_vec(&nonce, &header, &inner),
            Cipher::Aes256Gcm(cipher) => cipher.encrypt_to_vec(&nonce, &header, &inner),
            Cipher::ChaCha20Poly1305(cipher) => cipher.encrypt_to_vec(&nonce, &header, &inner),
        }
        .expect("the record has a valid length");
        [&header[..], &body].concat()
    }

    /// The content type and the content of `record`, a header and its body. A record that does
    /// not open fails the test.
    pub(super) fn open(&mut self, record: &[u8]) -> (ContentType, Vec<u8>) {
        let (header, body) = record.split_at(5);
        assert_eq!(
            &header[..3],
            &[23, 3, 3],
            "the record has another outer type or version"
        );
        let nonce = self.nonce();
        let mut inner = match &self.cipher {
            Cipher::Aes128Gcm(cipher) => cipher.decrypt_to_vec(&nonce, header, body),
            Cipher::Aes256Gcm(cipher) => cipher.decrypt_to_vec(&nonce, header, body),
            Cipher::ChaCha20Poly1305(cipher) => cipher.decrypt_to_vec(&nonce, header, body),
        }
        .expect("the record opens with its keys and its sequence number");
        // The content type is the last byte that is not padding.
        let end = inner
            .iter()
            .rposition(|&byte| byte != 0)
            .expect("the record has a content type");
        let content_type = ContentType(inner[end]);
        inner.truncate(end);
        (content_type, inner)
    }
}

/// The header of a record whose body has `len` bytes: the outer type application data and the
/// legacy version 1.2. It is the additional data of the AEAD.
fn header(len: usize) -> [u8; 5] {
    let [high, low] = u16::try_from(len).expect("a test record is short").to_be_bytes();
    [23, 3, 3, high, low]
}

/// Reads one record from `peer`.
pub(super) fn record(peer: &mut TcpStream) -> Vec<u8> {
    let mut header = [0; 5];
    peer.read_exact(&mut header).expect("the peer reads a record header");
    let mut body = std::vec![0; usize::from(u16::from_be_bytes([header[3], header[4]]))];
    peer.read_exact(&mut body).expect("the peer reads a record body");
    [&header[..], &body].concat()
}
