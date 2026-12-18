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

use std::ops::Range;
use std::sync::{Arc, Mutex, PoisonError};

use bytes::Bytes;
use futures::executor::block_on;
use iceberg::encryption::{
    AesGcmCipher, AesGcmFileRead, AesGcmFileWrite, SecureKey, StandardKeyMetadata,
};
use iceberg::io::{FileMetadata, FileRead, FileWrite};
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::pybacked::PyBackedBytes;
use pyo3::types::PyBytes;

use crate::error::to_py_err;

/// The encryption key, AAD prefix and file length needed to decrypt a single file.
#[pyclass(
    frozen,
    name = "StandardKeyMetadata",
    module = "pyiceberg_core.encryption"
)]
pub struct PyStandardKeyMetadata {
    // Python objects, so attribute access increfs rather than copying the key on every read.
    encryption_key: Py<PyBytes>,
    aad_prefix: Option<Py<PyBytes>>,
    file_length: Option<u64>,
}

#[pymethods]
impl PyStandardKeyMetadata {
    #[getter]
    fn encryption_key(&self, py: Python<'_>) -> Py<PyBytes> {
        self.encryption_key.clone_ref(py)
    }

    #[getter]
    fn aad_prefix(&self, py: Python<'_>) -> Option<Py<PyBytes>> {
        self.aad_prefix.as_ref().map(|prefix| prefix.clone_ref(py))
    }

    #[getter]
    fn file_length(&self) -> Option<u64> {
        self.file_length
    }

    /// Redacts the key, so logging an instance cannot leak key material.
    fn __repr__(&self, py: Python<'_>) -> PyResult<String> {
        let key_length = self.encryption_key.bind(py).as_bytes().len();
        let aad_prefix = match &self.aad_prefix {
            Some(prefix) => prefix.bind(py).repr()?.to_string(),
            None => "None".to_string(),
        };
        let file_length = match self.file_length {
            Some(file_length) => file_length.to_string(),
            None => "None".to_string(),
        };

        Ok(format!(
            "StandardKeyMetadata(encryption_key=<redacted, {key_length} bytes>, aad_prefix={aad_prefix}, file_length={file_length})"
        ))
    }
}

/// Decode `StandardKeyMetadata` from its wire format.
#[pyfunction]
pub fn decode_standard_key_metadata(
    py: Python<'_>,
    data: &[u8],
) -> PyResult<PyStandardKeyMetadata> {
    let metadata = StandardKeyMetadata::decode(data).map_err(to_py_err)?;

    Ok(PyStandardKeyMetadata {
        encryption_key: PyBytes::new(py, metadata.encryption_key().as_bytes()).unbind(),
        aad_prefix: metadata
            .aad_prefix()
            .map(|aad_prefix| PyBytes::new(py, aad_prefix).unbind()),
        file_length: metadata.file_length(),
    })
}

/// Encode `StandardKeyMetadata` to its wire format.
#[pyfunction]
#[pyo3(signature = (encryption_key, aad_prefix=None, file_length=None))]
pub fn encode_standard_key_metadata<'py>(
    py: Python<'py>,
    encryption_key: &[u8],
    aad_prefix: Option<&[u8]>,
    file_length: Option<u64>,
) -> PyResult<Bound<'py, PyBytes>> {
    let mut metadata = StandardKeyMetadata::try_new(encryption_key).map_err(to_py_err)?;

    if let Some(aad_prefix) = aad_prefix {
        metadata = metadata.with_aad_prefix(aad_prefix);
    }
    if let Some(file_length) = file_length {
        metadata = metadata.with_file_length(file_length);
    }

    Ok(PyBytes::new(py, &metadata.encode().map_err(to_py_err)?))
}

/// AES-GCM with a 128, 192 or 256-bit key, laid out as `nonce || ciphertext || tag`.
#[pyclass(frozen, name = "AesGcmCipher", module = "pyiceberg_core.encryption")]
pub struct PyAesGcmCipher {
    cipher: AesGcmCipher,
}

#[pymethods]
impl PyAesGcmCipher {
    #[classattr]
    const NONCE_LENGTH: usize = AesGcmCipher::NONCE_LEN;
    #[classattr]
    const TAG_LENGTH: usize = AesGcmCipher::TAG_LEN;

    #[new]
    fn new(key: &[u8]) -> PyResult<Self> {
        Ok(Self {
            cipher: new_cipher(key)?,
        })
    }

    /// Encrypt `plaintext` under a random nonce, authenticating `aad` alongside it.
    #[pyo3(signature = (plaintext, aad=None))]
    fn encrypt<'py>(
        &self,
        py: Python<'py>,
        plaintext: &[u8],
        aad: Option<&[u8]>,
    ) -> PyResult<Bound<'py, PyBytes>> {
        let ciphertext = self.cipher.encrypt(plaintext, aad).map_err(to_py_err)?;
        Ok(PyBytes::new(py, &ciphertext))
    }

    /// Decrypt `ciphertext`, verifying the `aad` it was encrypted with.
    #[pyo3(signature = (ciphertext, aad=None))]
    fn decrypt<'py>(
        &self,
        py: Python<'py>,
        ciphertext: &[u8],
        aad: Option<&[u8]>,
    ) -> PyResult<Bound<'py, PyBytes>> {
        let plaintext = self.cipher.decrypt(ciphertext, aad).map_err(to_py_err)?;
        Ok(PyBytes::new(py, &plaintext))
    }
}

/// Encrypt a whole file into an AGS1 stream.
///
/// The length of the returned stream is the `file_length` to record in the file's key metadata.
#[pyfunction]
#[pyo3(signature = (plaintext, encryption_key, *, aad_prefix=None))]
pub fn encrypt_ags1<'py>(
    py: Python<'py>,
    plaintext: PyBackedBytes,
    encryption_key: &[u8],
    aad_prefix: Option<&[u8]>,
) -> PyResult<Bound<'py, PyBytes>> {
    let cipher = Arc::new(new_cipher(encryption_key)?);
    let stream = BufferWrite::default();
    let mut writer = AesGcmFileWrite::new(
        Box::new(stream.clone()),
        cipher,
        aad_prefix.unwrap_or_default(),
    );
    let plaintext = Bytes::from_owner(plaintext);
    // One AGS1 block per write: AesGcmFileWrite drains each block from the front of its
    // buffer, so a single write of the whole file would move the rest of it once per block.
    const PLAIN_BLOCK_SIZE: usize = 1 << 20;
    py.detach(|| {
        block_on(async {
            for chunk in plaintext.chunks(PLAIN_BLOCK_SIZE) {
                writer.write(plaintext.slice_ref(chunk)).await?;
            }
            writer.close().await
        })
    })
    .map_err(to_py_err)?;

    Ok(PyBytes::new(py, &stream.take()))
}

/// Decrypt a whole AGS1 stream, authenticating every block.
///
/// `file_length` must come from the file's key metadata: a stream truncated at a block boundary
/// still authenticates, so only the trusted length exposes it.
///
/// # Errors
///
/// Raises `ValueError` if `data` is not `file_length` bytes, is not a valid AGS1 stream, or
/// fails authentication under `encryption_key` and `aad_prefix`.
#[pyfunction]
#[pyo3(signature = (data, encryption_key, *, file_length, aad_prefix=None))]
pub fn decrypt_ags1<'py>(
    py: Python<'py>,
    data: PyBackedBytes,
    encryption_key: &[u8],
    file_length: u64,
    aad_prefix: Option<&[u8]>,
) -> PyResult<Bound<'py, PyBytes>> {
    if data.len() as u64 != file_length {
        return Err(PyValueError::new_err(format!(
            "Invalid AGS1 stream: key metadata expects {file_length} bytes, got {}",
            data.len()
        )));
    }

    let cipher = Arc::new(new_cipher(encryption_key)?);
    let reader = AesGcmFileRead::new(
        Box::new(BufferRead(Bytes::from_owner(data))),
        cipher,
        aad_prefix.unwrap_or_default().into(),
        file_length,
    )
    .map_err(to_py_err)?;

    let plaintext = py
        .detach(|| block_on(reader.read(0..reader.plaintext_length())))
        .map_err(to_py_err)?;

    Ok(PyBytes::new(py, &plaintext))
}

/// Reads plaintext ranges of an AGS1 stream, authenticating only the blocks each read covers.
#[pyclass(
    frozen,
    name = "AesGcmFileReader",
    module = "pyiceberg_core.encryption"
)]
pub struct PyAesGcmFileReader {
    reader: AesGcmFileRead,
}

#[pymethods]
impl PyAesGcmFileReader {
    /// Reader over `stream`, a seekable binary stream of the encrypted file.
    ///
    /// `file_length` must come from the file's key metadata, so a truncated file fails on read.
    #[new]
    #[pyo3(signature = (stream, encryption_key, *, file_length, aad_prefix=None))]
    fn new(
        stream: Py<PyAny>,
        encryption_key: &[u8],
        file_length: u64,
        aad_prefix: Option<&[u8]>,
    ) -> PyResult<Self> {
        let reader = AesGcmFileRead::new(
            Box::new(StreamRead(Mutex::new(stream))),
            Arc::new(new_cipher(encryption_key)?),
            aad_prefix.unwrap_or_default().into(),
            file_length,
        )
        .map_err(to_py_err)?;
        Ok(Self { reader })
    }

    #[getter]
    fn plaintext_length(&self) -> u64 {
        self.reader.plaintext_length()
    }

    /// Read and decrypt plaintext bytes `start..end`.
    ///
    /// # Errors
    ///
    /// Re-raises any exception from `stream`, and raises `ValueError` if the covered blocks are
    /// missing or fail authentication.
    fn read<'py>(&self, py: Python<'py>, start: u64, end: u64) -> PyResult<Bound<'py, PyBytes>> {
        let plaintext = py
            .detach(|| block_on(self.reader.read(start..end)))
            .map_err(|e| {
                match std::error::Error::source(&e).and_then(|s| s.downcast_ref::<PyErr>()) {
                    Some(stream_err) => stream_err.clone_ref(py),
                    None => to_py_err(e),
                }
            })?;
        Ok(PyBytes::new(py, &plaintext))
    }
}

fn new_cipher(key: &[u8]) -> PyResult<AesGcmCipher> {
    Ok(AesGcmCipher::new(SecureKey::new(key).map_err(to_py_err)?))
}

struct BufferRead(Bytes);

#[async_trait::async_trait]
impl FileRead for BufferRead {
    async fn read(&self, range: Range<u64>) -> iceberg::Result<Bytes> {
        let offset = |offset: u64| usize::try_from(offset).ok().filter(|&o| o <= self.0.len());
        match (offset(range.start), offset(range.end)) {
            (Some(start), Some(end)) if start <= end => Ok(self.0.slice(start..end)),
            _ => Err(iceberg::Error::new(
                iceberg::ErrorKind::DataInvalid,
                format!("Read range {range:?} is outside {} bytes", self.0.len()),
            )),
        }
    }
}

/// Seeks and reads a Python stream; the lock keeps each seek and read together.
struct StreamRead(Mutex<Py<PyAny>>);

#[async_trait::async_trait]
impl FileRead for StreamRead {
    async fn read(&self, range: Range<u64>) -> iceberg::Result<Bytes> {
        let stream = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        Python::attach(|py| -> PyResult<Bytes> {
            let stream = stream.bind(py);
            stream.call_method1("seek", (range.start,))?;
            let length = range.end - range.start;
            let first = read_stream(stream, length)?;
            // One read usually fills the range, so keep it without copying.
            if first.is_empty() || first.len() as u64 >= length {
                return Ok(first);
            }

            // Raw streams and pyarrow files can return fewer bytes than asked for.
            let mut data = first.to_vec();
            while (data.len() as u64) < length {
                let more = read_stream(stream, length - data.len() as u64)?;
                // End of stream: AesGcmFileRead reports the short read as truncation.
                if more.is_empty() {
                    break;
                }
                data.extend_from_slice(&more);
            }
            Ok(Bytes::from(data))
        })
        .map_err(|e| {
            iceberg::Error::new(
                iceberg::ErrorKind::Unexpected,
                "Failed to read the encrypted stream",
            )
            .with_source(e)
        })
    }
}

fn read_stream(stream: &Bound<'_, PyAny>, size: u64) -> PyResult<Bytes> {
    let data = stream.call_method1("read", (size,))?;
    // Non-blocking raw streams return None when no data is ready.
    if data.is_none() {
        return Err(PyValueError::new_err(
            "Encrypted stream returned None from read; non-blocking streams are not supported",
        ));
    }
    Ok(Bytes::from_owner(data.extract::<PyBackedBytes>()?))
}

/// Collects what `AesGcmFileWrite` writes, which owns the writer it is given.
#[derive(Clone, Default)]
struct BufferWrite(Arc<Mutex<Vec<u8>>>);

impl BufferWrite {
    fn take(&self) -> Vec<u8> {
        std::mem::take(&mut self.0.lock().unwrap_or_else(PoisonError::into_inner))
    }
}

#[async_trait::async_trait]
impl FileWrite for BufferWrite {
    async fn write(&mut self, bs: Bytes) -> iceberg::Result<()> {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .extend_from_slice(&bs);
        Ok(())
    }

    async fn close(&mut self) -> iceberg::Result<FileMetadata> {
        let size = self.0.lock().unwrap_or_else(PoisonError::into_inner).len();
        Ok(FileMetadata { size: size as u64 })
    }
}

pub fn register_module(py: Python<'_>, m: &Bound<'_, PyModule>) -> PyResult<()> {
    let this = PyModule::new(py, "encryption")?;

    this.add_class::<PyStandardKeyMetadata>()?;
    this.add_class::<PyAesGcmCipher>()?;
    this.add_class::<PyAesGcmFileReader>()?;
    this.add_function(wrap_pyfunction!(decode_standard_key_metadata, &this)?)?;
    this.add_function(wrap_pyfunction!(encode_standard_key_metadata, &this)?)?;
    this.add_function(wrap_pyfunction!(encrypt_ags1, &this)?)?;
    this.add_function(wrap_pyfunction!(decrypt_ags1, &this)?)?;

    m.add_submodule(&this)?;
    py.import("sys")?
        .getattr("modules")?
        .set_item("pyiceberg_core.encryption", this)
}
