// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! Avro-serialized key metadata format compatible with Java's
//! `org.apache.iceberg.encryption.StandardKeyMetadata`.

use std::fmt;

use rand::rngs::OsRng;
use rand::{RngCore, TryRngCore};

use super::{AesKeySize, SecureKey};
use crate::error::invalid_data;
use crate::{Error, ErrorKind, Result};

/// Standard key metadata for Iceberg table encryption.
///
/// Contains the Data Encryption Key (DEK), AAD prefix, and optional file
/// length. Byte-compatible with Java's `StandardKeyMetadata` via Avro
/// serialization.
///
/// Wire format: `[version byte (0x01)] [Avro binary datum]`
#[derive(Clone, PartialEq, Eq)]
pub struct StandardKeyMetadata {
    encryption_key: SecureKey,
    aad_prefix: Option<Box<[u8]>>,
    file_length: Option<u64>,
}

impl fmt::Debug for StandardKeyMetadata {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StandardKeyMetadata")
            .field("encryption_key", &self.encryption_key)
            .field(
                "aad_prefix",
                &self
                    .aad_prefix
                    .as_ref()
                    .map(|b| format!("[{} bytes]", b.len())),
            )
            .field("file_length", &self.file_length)
            .finish()
    }
}

impl StandardKeyMetadata {
    /// Creates a new `StandardKeyMetadata` from raw key bytes.
    pub fn try_new(encryption_key: &[u8]) -> Result<Self> {
        Ok(Self::from(SecureKey::new(encryption_key)?))
    }

    /// Generates a `StandardKeyMetadata` carrying a fresh random DEK of
    /// `key_size` together with a fresh random AAD prefix.
    pub(crate) fn generate(key_size: AesKeySize) -> Self {
        Self::from(SecureKey::generate(key_size)).with_aad_prefix(&generate_aad_prefix())
    }

    /// Adds an AAD prefix.
    pub fn with_aad_prefix(mut self, aad_prefix: &[u8]) -> Self {
        self.aad_prefix = Some(aad_prefix.into());
        self
    }

    /// Sets the encrypted file length in bytes, required for AGS1 truncation protection.
    pub fn with_file_length(mut self, length: u64) -> Self {
        self.file_length = Some(length);
        self
    }

    /// Returns the plaintext Data Encryption Key.
    pub fn encryption_key(&self) -> &SecureKey {
        &self.encryption_key
    }

    /// Returns the AAD prefix.
    pub fn aad_prefix(&self) -> Option<&[u8]> {
        self.aad_prefix.as_deref()
    }

    /// Returns the optional encrypted file length in bytes; AGS1 readers require it to be set.
    pub fn file_length(&self) -> Option<u64> {
        self.file_length
    }

    /// Encodes to Java-compatible format: `[0x01] [Avro binary datum]`
    pub fn encode(&self) -> Result<Box<[u8]>> {
        _serde::StandardKeyMetadataV1::try_from(self)?.encode()
    }

    /// Decodes from Java-compatible format.
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        _serde::StandardKeyMetadataV1::decode(bytes).and_then(Self::try_from)
    }
}

impl From<SecureKey> for StandardKeyMetadata {
    /// Creates a `StandardKeyMetadata` from an already-validated key.
    fn from(encryption_key: SecureKey) -> Self {
        Self {
            encryption_key,
            aad_prefix: None,
            file_length: None,
        }
    }
}

/// AAD prefix length in bytes.
const AAD_PREFIX_LENGTH: usize = 16;

fn generate_aad_prefix() -> Box<[u8]> {
    let mut prefix = vec![0u8; AAD_PREFIX_LENGTH];
    OsRng.unwrap_err().fill_bytes(&mut prefix);
    prefix.into_boxed_slice()
}

mod _serde {
    use std::io::Cursor;
    use std::sync::{Arc, LazyLock};

    use apache_avro::reader::datum::GenericDatumReader;
    use apache_avro::writer::datum::GenericDatumWriter;
    use apache_avro::{Schema as AvroSchema, from_value};
    use serde::{Deserialize, Serialize};

    use super::*;
    use crate::avro::schema_to_avro_schema;
    use crate::spec::{NestedField, PrimitiveType, Schema, Type};

    pub(super) const V1: u8 = 1;

    /// Avro schema for StandardKeyMetadata V1, derived from Iceberg schema.
    pub(super) static AVRO_SCHEMA_V1: LazyLock<AvroSchema> = LazyLock::new(|| {
        let schema = Schema::builder()
            .with_fields(vec![
                Arc::new(NestedField::required(
                    0,
                    "encryption_key",
                    Type::Primitive(PrimitiveType::Binary),
                )),
                Arc::new(NestedField::optional(
                    1,
                    "aad_prefix",
                    Type::Primitive(PrimitiveType::Binary),
                )),
                Arc::new(NestedField::optional(
                    2,
                    "file_length",
                    Type::Primitive(PrimitiveType::Long),
                )),
            ])
            .build()
            .expect("Failed to build StandardKeyMetadata Iceberg schema");

        schema_to_avro_schema("StandardKeyMetadata", &schema)
            .expect("Failed to convert StandardKeyMetadata to Avro schema")
    });

    /// Serde struct for Avro serialization of [`StandardKeyMetadata`] V1.
    /// Field names must match [`AVRO_SCHEMA_V1`] exactly.
    #[derive(Serialize, Deserialize)]
    pub(super) struct StandardKeyMetadataV1 {
        pub encryption_key: serde_bytes::ByteBuf,
        pub aad_prefix: Option<serde_bytes::ByteBuf>,
        pub file_length: Option<i64>,
    }

    impl StandardKeyMetadataV1 {
        pub(super) fn encode(&self) -> Result<Box<[u8]>> {
            let mut result = vec![V1];
            GenericDatumWriter::builder(&AVRO_SCHEMA_V1)
                .build()
                .and_then(|writer| writer.write_ser(&mut result, self))
                .map_err(|e| {
                    Error::new(ErrorKind::Unexpected, "Failed to encode key metadata")
                        .with_source(e)
                })?;
            Ok(result.into_boxed_slice())
        }

        pub(super) fn decode(bytes: &[u8]) -> Result<Self> {
            if bytes.is_empty() {
                return Err(invalid_data!("Empty key metadata buffer"));
            }

            let version = bytes[0];
            if version != V1 {
                return Err(Error::new(
                    ErrorKind::FeatureUnsupported,
                    format!("Unsupported key metadata version: {version} (supported: {V1})"),
                ));
            }

            // Keep `read_value` rather than `read_deser`: older V1 payloads can omit
            // trailing optional fields such as `file_length`, which `read_deser` rejects.
            let mut reader = Cursor::new(&bytes[1..]);
            let value = GenericDatumReader::builder(&AVRO_SCHEMA_V1)
                .build()
                .and_then(|datum_reader| datum_reader.read_value(&mut reader))
                .map_err(|e| invalid_data!("Failed to decode key metadata").with_source(e))?;

            from_value(&value)
                .map_err(|e| invalid_data!("Failed to decode key metadata fields").with_source(e))
        }
    }

    impl TryFrom<&StandardKeyMetadata> for StandardKeyMetadataV1 {
        type Error = Error;

        fn try_from(metadata: &StandardKeyMetadata) -> Result<Self> {
            let file_length = metadata
                .file_length
                .map(i64::try_from)
                .transpose()
                .map_err(|e| {
                    Error::new(
                        ErrorKind::DataInvalid,
                        "Key metadata file length exceeds the Avro long range",
                    )
                    .with_source(e)
                })?;
            Ok(Self {
                encryption_key: serde_bytes::ByteBuf::from(metadata.encryption_key.as_bytes()),
                aad_prefix: metadata
                    .aad_prefix
                    .as_ref()
                    .map(|b| serde_bytes::ByteBuf::from(b.as_ref())),
                file_length,
            })
        }
    }

    impl TryFrom<StandardKeyMetadataV1> for StandardKeyMetadata {
        type Error = Error;

        fn try_from(v1: StandardKeyMetadataV1) -> Result<Self> {
            let encryption_key = SecureKey::new(&v1.encryption_key).map_err(|e| {
                invalid_data!("Invalid encryption key in key metadata").with_source(e)
            })?;
            Ok(Self {
                encryption_key,
                aad_prefix: v1.aad_prefix.map(|b| b.into_vec().into_boxed_slice()),
                file_length: v1.file_length.map(u64::try_from).transpose().map_err(|e| {
                    invalid_data!("Negative file length in key metadata").with_source(e)
                })?,
            })
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_roundtrip() {
        let key = b"0123456789012345";
        let aad = b"1234567890123456";

        let metadata = StandardKeyMetadata::try_new(key)
            .unwrap()
            .with_aad_prefix(aad);
        let serialized = metadata.encode().unwrap();
        let parsed = StandardKeyMetadata::decode(&serialized).unwrap();

        assert_eq!(parsed.encryption_key().as_bytes(), key);
        assert_eq!(parsed.aad_prefix(), Some(aad.as_slice()));
        assert_eq!(parsed.file_length(), None);
    }

    #[test]
    fn test_roundtrip_with_length() {
        let key = b"0123456789012345";
        let aad = b"1234567890123456";

        let file_length = 100_000;
        let metadata = StandardKeyMetadata::try_new(key)
            .unwrap()
            .with_aad_prefix(aad)
            .with_file_length(file_length);
        let serialized = metadata.encode().unwrap();
        let parsed = StandardKeyMetadata::decode(&serialized).unwrap();

        assert_eq!(parsed.encryption_key().as_bytes(), key);
        assert_eq!(parsed.aad_prefix(), Some(aad.as_slice()));
        assert_eq!(parsed.file_length(), Some(file_length));
    }

    #[test]
    fn test_unsupported_version() {
        let result = StandardKeyMetadata::decode(&[0x02]);
        assert!(result.is_err());
        let err = result.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::FeatureUnsupported);
        assert_eq!(
            err.message(),
            "Unsupported key metadata version: 2 (supported: 1)"
        );
    }

    #[test]
    fn test_empty_buffer() {
        let result = StandardKeyMetadata::decode(&[]);
        assert!(result.is_err());
        assert_eq!(result.unwrap_err().kind(), ErrorKind::DataInvalid);
    }

    #[test]
    fn test_roundtrip_without_aad() {
        let key = b"0123456789012345";
        let metadata = StandardKeyMetadata::try_new(key).unwrap();
        let serialized = metadata.encode().unwrap();
        let parsed = StandardKeyMetadata::decode(&serialized).unwrap();

        assert_eq!(parsed.encryption_key().as_bytes(), key);
        assert_eq!(parsed.aad_prefix(), None);
    }

    #[test]
    fn test_new_rejects_invalid_key_length() {
        // 24-byte (AES-192) and 32-byte (AES-256) keys are accepted.
        for len in [16usize, 24, 32] {
            assert!(StandardKeyMetadata::try_new(&vec![0u8; len]).is_ok());
        }

        // Invalid lengths are rejected at construction, so an invalid
        // `StandardKeyMetadata` can never exist.
        for len in [0usize, 4, 15, 20, 33] {
            assert!(StandardKeyMetadata::try_new(&vec![0u8; len]).is_err());
        }
    }

    #[test]
    fn test_encode_rejects_file_length_above_long_max() {
        let metadata = StandardKeyMetadata::try_new(&[0u8; 16])
            .unwrap()
            .with_file_length(i64::MAX as u64 + 1);

        let err = metadata.encode().unwrap_err();
        assert_eq!(err.kind(), ErrorKind::DataInvalid);
    }

    #[test]
    fn test_decode_rejects_negative_file_length() {
        let serialized = _serde::StandardKeyMetadataV1 {
            encryption_key: serde_bytes::ByteBuf::from(vec![0u8; 16]),
            aad_prefix: None,
            file_length: Some(-1),
        }
        .encode()
        .unwrap();

        let err = StandardKeyMetadata::decode(&serialized).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::DataInvalid);
    }

    #[test]
    fn test_decode_rejects_invalid_key_length() {
        // Craft wire bytes carrying an invalid-length DEK directly via the
        // serde struct (bypassing the validated public constructors) to prove
        // `decode` still rejects malformed key material off the wire.
        for len in [0usize, 4, 15, 20, 33] {
            let serialized = _serde::StandardKeyMetadataV1 {
                encryption_key: serde_bytes::ByteBuf::from(vec![0u8; len]),
                aad_prefix: None,
                file_length: None,
            }
            .encode()
            .unwrap();

            let err = StandardKeyMetadata::decode(&serialized).unwrap_err();
            assert_eq!(err.kind(), ErrorKind::DataInvalid);
            assert!(
                err.to_string()
                    .contains("Invalid encryption key in key metadata")
            );
        }
    }

    #[test]
    fn test_decode_tolerates_trailing_bytes() {
        // Deliberate, not an oversight: Java's RawDecoder reads a single datum without
        // checking for EOF, and Iceberg depends on that leniency — `file_length` was
        // appended to SCHEMA_V1 without bumping the version byte. Requiring EOF here
        // would stop older readers tolerating fields a newer writer appended.
        let key = b"0123456789012345";
        let aad = b"1234567890123456";
        let file_length = 1024;

        let serialized = StandardKeyMetadata::try_new(key)
            .unwrap()
            .with_aad_prefix(aad)
            .with_file_length(file_length)
            .encode()
            .unwrap();

        // Arbitrary junk, then bytes shaped like a further optional field appended by a
        // newer writer (union tag "present", then a 4-byte value).
        for trailing in [b"\xde\xad\xbe\xef".as_slice(), b"\x02\x08more".as_slice()] {
            let mut extended = serialized.to_vec();
            extended.extend_from_slice(trailing);

            let parsed = StandardKeyMetadata::decode(&extended).unwrap();

            assert_eq!(parsed.encryption_key().as_bytes(), key);
            assert_eq!(parsed.aad_prefix(), Some(aad.as_slice()));
            assert_eq!(parsed.file_length(), Some(file_length));
        }
    }

    #[test]
    fn test_decode_omitted_optional_fields() {
        let key = [0x11u8; 16];
        let aad = [0x22u8; 8];
        // Zigzag lengths: 0x20 is 16, 0x10 is 8. 0x02 selects a union's non-null branch.
        let key_only = [&[0x01, 0x20], key.as_slice()].concat();
        let key_and_aad = [&key_only, [0x02, 0x10].as_slice(), &aad].concat();
        let full = [key_and_aad.as_slice(), &[0x02, 0x80, 0x10]].concat();

        let metadata = StandardKeyMetadata::try_new(&key).unwrap();
        assert_eq!(StandardKeyMetadata::decode(&key_only).unwrap(), metadata);

        let metadata = metadata.with_aad_prefix(&aad);
        assert_eq!(StandardKeyMetadata::decode(&key_and_aad).unwrap(), metadata);

        let metadata = metadata.with_file_length(1024);
        assert_eq!(StandardKeyMetadata::decode(&full).unwrap(), metadata);
        assert_eq!(metadata.encode().unwrap().as_ref(), full);
    }
}
