// Copyright (c) 2022 TAOS Data, Inc.
//
// SPDX-License-Identifier: MIT
//
// Permission is hereby granted, free of charge, to any person obtaining a copy
// of this software and associated documentation files (the "Software"), to deal
// in the Software without restriction, including without limitation the rights
// to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
// copies of the Software, and to permit persons to whom the Software is
// furnished to do so, subject to the following conditions:
//
// The above copyright notice and this permission notice shall be included in
// all copies or substantial portions of the Software.
//
// THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
// IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
// FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
// AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
// LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
// OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
// SOFTWARE.

mod inline_bytes;
mod inline_json;
mod inline_nchar;
mod inline_str;

pub mod hex;
mod inline_read;
mod inline_write;

pub mod req_id;

#[cfg(feature = "test")]
pub mod test_utils;
#[cfg(feature = "test")]
pub mod totp;
#[cfg(feature = "test")]
pub mod ws_proxy;

use std::collections::BTreeMap;
use std::io::{Read, Write};

pub use inline_bytes::InlineBytes;
pub use inline_json::InlineJson;
pub use inline_nchar::InlineNChar;
pub use inline_read::AsyncInlinableRead;
pub use inline_str::InlineStr;
pub use inline_write::AsyncInlinableWrite;
pub use req_id::generate_req_id;
use tokio::io::{AsyncRead, AsyncWrite};

use crate::{RawError, RawResult};

#[derive(Debug, serde::Deserialize)]
pub struct ShowGrants {
    pub version: String,
    #[serde(default)]
    pub expired: Option<String>,
    #[serde(default)]
    pub expire_time: Option<String>,
    #[serde(default)]
    pub service_time: Option<String>,
    #[serde(default)]
    pub state: Option<String>,
}

impl From<ShowGrants> for Edition {
    fn from(grants: ShowGrants) -> Self {
        let version = grants.version.trim();
        let expire_time = grants
            .expire_time
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty());
        let service_time = grants
            .service_time
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty());
        let state = grants
            .state
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty());
        let is_community_service_time =
            service_time.is_some_and(|value| value.eq_ignore_ascii_case("limited"));
        let has_enterprise_grant_state = state.is_some_and(|value| {
            value.eq_ignore_ascii_case("granted")
                || value.eq_ignore_ascii_case("expired")
                || value.eq_ignore_ascii_case("revoked")
        });
        let is_ungranted_enterprise_trial = state
            .is_some_and(|value| value.eq_ignore_ascii_case("ungranted"))
            && service_time.is_some()
            && !is_community_service_time
            && expire_time.is_some_and(|value| !value.eq_ignore_ascii_case("unlimited"));
        let bare_edition = matches!(version, "cloud" | "official" | "trial" | "free");
        let edition = if is_community_service_time {
            if bare_edition {
                "community"
            } else {
                version
            }
        } else if bare_edition {
            if state.is_some_and(|value| value.eq_ignore_ascii_case("ungranted"))
                && !(version == "trial" && is_ungranted_enterprise_trial)
                && !(version == "cloud" && service_time.is_some())
            {
                "community"
            } else {
                version
            }
        } else if let Some((_, suffix)) = version.rsplit_once(char::is_whitespace) {
            if matches!(suffix, "cloud" | "official" | "trial" | "free")
                && (has_enterprise_grant_state
                    || (suffix == "trial" && is_ungranted_enterprise_trial)
                    || (suffix == "cloud" && service_time.is_some() && !is_community_service_time))
            {
                suffix
            } else {
                version
            }
        } else {
            version
        };
        let expired = grants
            .expired
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(|value| {
                !value.eq_ignore_ascii_case("false") && !value.eq_ignore_ascii_case("unlimited")
            })
            .or_else(|| expire_time.map(|value| !value.eq_ignore_ascii_case("unlimited")))
            .unwrap_or(true);
        Edition::new(edition, expired)
    }
}

#[derive(Debug)]
pub struct Edition {
    pub edition: String,
    pub expired: bool,
}

impl Edition {
    pub fn new<T: Into<String>>(edition: T, expired: bool) -> Self {
        Self {
            edition: edition.into(),
            expired,
        }
    }

    pub fn is_enterprise_edition(&self) -> bool {
        matches!(
            (self.edition.as_str(), self.expired),
            ("cloud", _) | ("official" | "trial" | "free", false)
        )
    }

    pub fn assert_enterprise_edition(&self) -> RawResult<()> {
        match (self.edition.as_str(), self.expired) {
            ("cloud", _) | ("official" | "trial" | "free", false) => Ok(()),
            ("official" | "trial" | "free", true) => Err(RawError::from_string(format!(
                "your edition is expired, cause: edition: {}; expired: {}",
                self.edition, self.expired
            ))),
            _ => Err(RawError::from_string(format!(
                "your edition is not enterprise edition, cause: edition: {}; expired: {}",
                self.edition, self.expired
            ))),
        }
    }
}

pub trait InlinableWrite: Write {
    #[inline]
    /// Write `usize` length as little endian `N` bytes.
    fn write_len_with_width<const N: usize>(&mut self, len: usize) -> std::io::Result<usize> {
        self.write_all(&len.to_le_bytes()[0..N])?;
        Ok(N)
    }

    #[inline]
    /// Write a [u8] value to writer.
    fn write_u8_le(&mut self, value: u8) -> std::io::Result<usize> {
        self.write(&[value])
    }

    #[inline]
    /// Write a [u16] value to writer.
    fn write_u16_le(&mut self, value: u16) -> std::io::Result<usize> {
        self.write(&value.to_le_bytes())
    }

    #[inline]
    /// Write a [u32] value to writer.
    fn write_u32_le(&mut self, value: u32) -> std::io::Result<usize> {
        self.write(&value.to_le_bytes())
    }

    #[inline]
    /// Write a [i64] value to writer.
    fn write_i64_le(&mut self, value: i64) -> std::io::Result<usize> {
        self.write(&value.to_le_bytes())
    }

    #[inline]
    /// Write a [u64] value to writer.
    fn write_u64_le(&mut self, value: u64) -> std::io::Result<usize> {
        self.write(&value.to_le_bytes())
    }

    #[inline]
    /// Write a [u128] value to writer.
    fn write_u128_le(&mut self, value: u128) -> std::io::Result<usize> {
        self.write(&value.to_le_bytes())
    }

    #[inline]
    /// Write inlined bytes to writer with specific length width `N`.
    ///
    /// The inlined bytes are constructed as:
    ///
    /// ```text
    /// +--------------+-----------------+
    /// | len: N bytes | data: len bytes |
    /// +--------------+-----------------+
    /// ```
    ///
    ///  ## Safety
    ///
    ///  Write inlined bytes may not be safe if the input bytes length overflows to the width.
    ///  For example, write `256` bytes with length width `1` is not safe.
    fn write_inlined_bytes<const N: usize>(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        debug_assert_eq!(bytes.len() >> (N * 8), 0);
        let l = self.write(&bytes.len().to_le_bytes()[0..N])?;
        self.write_all(bytes)?;
        Ok(l + bytes.len())
    }

    #[inline]
    /// Write inlined string with specific length width `N`.
    fn write_inlined_str<const N: usize>(&mut self, s: &str) -> std::io::Result<usize> {
        self.write_inlined_bytes::<N>(s.as_bytes())
    }

    #[inline]
    /// Write an inlinable object.
    fn write_inlinable<T: Inlinable>(&mut self, value: &T) -> std::io::Result<usize>
    where
        Self: Sized,
    {
        value.write_inlined(self)
    }
}

impl<T> InlinableWrite for T where T: Write {}
impl<T> InlinableRead for T where T: Read {}

macro_rules! _impl_read_exact {
    ($ty: ty, $N: literal) => {
        paste::paste! {
            fn [<read_ $ty>](&mut self) -> std::io::Result<$ty> {
                let mut bytes = [0; $N];
                self.read_exact(&mut bytes)?;
                Ok($ty::from_le_bytes(bytes))
            }
        }
    };
}
pub trait InlinableRead: Read {
    #[inline]
    /// Read `N` bytes as `usize`.
    ///
    /// Only 1/2/4/8 is valid as `N`.
    fn read_len_with_width<const N: usize>(&mut self) -> std::io::Result<usize> {
        let mut bytes: [u8; N] = [0; N];
        self.read_exact(&mut bytes)?;
        let len = match N {
            1 => bytes[0] as usize,
            2 => unsafe { *std::mem::transmute::<*const u8, *const u16>(bytes.as_ptr()) as usize },
            4 => unsafe { *std::mem::transmute::<*const u8, *const u32>(bytes.as_ptr()) as usize },
            8 => unsafe { *std::mem::transmute::<*const u8, *const u64>(bytes.as_ptr()) as usize },
            _ => unreachable!(),
        };
        Ok(len)
    }

    fn read_f32(&mut self) -> std::io::Result<f32> {
        let mut bytes = [0; 4];
        self.read_exact(&mut bytes)?;
        Ok(f32::from_le_bytes(bytes))
    }

    fn read_f64(&mut self) -> std::io::Result<f64> {
        let mut bytes = [0; 8];
        self.read_exact(&mut bytes)?;
        Ok(f64::from_le_bytes(bytes))
    }

    fn read_u8(&mut self) -> std::io::Result<u8> {
        let mut bytes = [0; 1];
        self.read_exact(&mut bytes)?;
        Ok(u8::from_le_bytes(bytes))
    }
    fn read_u16(&mut self) -> std::io::Result<u16> {
        let mut bytes = [0; 2];
        self.read_exact(&mut bytes)?;
        Ok(u16::from_le_bytes(bytes))
    }

    fn read_u32(&mut self) -> std::io::Result<u32> {
        let mut bytes = [0; 4];
        self.read_exact(&mut bytes)?;
        Ok(u32::from_le_bytes(bytes))
    }

    fn read_u64(&mut self) -> std::io::Result<u64> {
        let mut bytes = [0; 8];
        self.read_exact(&mut bytes)?;
        Ok(u64::from_le_bytes(bytes))
    }

    fn read_u128(&mut self) -> std::io::Result<u128> {
        let mut bytes = [0; 16];
        self.read_exact(&mut bytes)?;
        Ok(u128::from_le_bytes(bytes))
    }

    #[inline]
    /// Read a bytes `len` with width `N` and the next `len - N` bytes into a `Vec`。
    ///
    /// The bytes contains:
    ///
    /// ```text
    /// +--------------+-----------------+
    /// | len: N bytes | data: len - N bytes |
    /// +--------------+-----------------+
    /// ```
    fn read_len_with_data<const N: usize>(&mut self) -> std::io::Result<Vec<u8>> {
        let len = self.read_len_with_width::<N>()?;
        let mut buf = Vec::with_capacity(len);
        buf.extend(&(len as u64).to_le_bytes()[0..N]);
        buf.resize(len, 0);
        self.read_exact(&mut buf[N..])?;
        Ok(buf)
    }

    #[inline]
    /// Read inlined bytes with specific length width `N`.
    ///
    /// The inlined bytes are constructed as:
    ///
    /// ```text
    /// +--------------+-----------------+
    /// | len: N bytes | data: len bytes |
    /// +--------------+-----------------+
    /// ```
    ///
    fn read_inlined_bytes<const N: usize>(&mut self) -> std::io::Result<Vec<u8>> {
        let len = self.read_len_with_width::<N>()?;
        let mut buf = vec![0; len];
        self.read_exact(&mut buf)?;
        Ok(buf)
    }

    #[inline]
    /// Read inlined string with specific length width `N`.
    ///
    /// The inlined string are constructed as:
    ///
    /// ```text
    /// +--------------+-----------------+
    /// | len: N bytes | data: len bytes |
    /// +--------------+-----------------+
    /// ```
    ///
    fn read_inlined_str<const N: usize>(&mut self) -> std::io::Result<String> {
        self.read_inlined_bytes::<N>().and_then(|vec| {
            String::from_utf8(vec)
                .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))
        })
    }

    #[inline]
    /// Read some bytes into inlinable object.
    fn read_inlinable<T: Inlinable>(&mut self) -> std::io::Result<T>
    where
        Self: Sized,
    {
        T::read_inlined(self)
    }
}

pub struct InlineOpts {
    pub opts: BTreeMap<String, String>,
}

/// If one struct could be serialized/flattened to bytes array, we call it **inlinable**.
pub trait Inlinable {
    /// Read inlined bytes into object.
    fn read_inlined<R: Read>(reader: &mut R) -> std::io::Result<Self>
    where
        Self: Sized;

    fn read_optional_inlined<R: Read>(reader: &mut R) -> std::io::Result<Option<Self>>
    where
        Self: Sized,
    {
        Self::read_inlined(reader).map(Some)
    }

    /// Write inlined bytes to a writer.
    fn write_inlined<W: Write>(&self, wtr: &mut W) -> std::io::Result<usize>;

    /// Write inlined bytes with specific options
    fn write_inlined_with<W: Write>(
        &self,
        wtr: &mut W,
        _opts: InlineOpts,
    ) -> std::io::Result<usize> {
        self.write_inlined(wtr)
    }

    #[inline]
    /// Get inlined bytes as vector.
    fn inlined(&self) -> Vec<u8> {
        let mut buf = Vec::new();
        self.write_inlined(&mut buf)
            .expect("write to vec should always be success");
        buf
    }

    #[inline]
    /// Get inlined bytes as printable string, all the bytes will displayed with escaped ascii code.
    fn printable_inlined(&self) -> String {
        self.inlined().escape_ascii().to_string()
    }
}

/// If one struct could be serialized/flattened to bytes array, we call it **inlinable**.
#[async_trait::async_trait]
pub trait AsyncInlinable {
    /// Read inlined bytes into object.
    async fn read_inlined<R: AsyncRead + Send + Unpin>(reader: &mut R) -> std::io::Result<Self>
    where
        Self: Sized;

    async fn read_optional_inlined<R: AsyncRead + Send + Unpin>(
        reader: &mut R,
    ) -> std::io::Result<Option<Self>>
    where
        Self: Sized,
    {
        Self::read_inlined(reader).await.map(Some)
    }

    /// Write inlined bytes to a writer.
    async fn write_inlined<W: AsyncWrite + Send + Unpin>(
        &self,
        wtr: &mut W,
    ) -> std::io::Result<usize>;

    /// Write inlined bytes with specific options
    async fn write_inlined_with<W: AsyncWrite + Send + Unpin>(
        &self,
        wtr: &mut W,
        _opts: InlineOpts,
    ) -> std::io::Result<usize> {
        self.write_inlined(wtr).await
    }

    #[inline]
    /// Get inlined bytes as vector.
    async fn inlined(&self) -> Vec<u8> {
        let mut buf = Vec::new();
        self.write_inlined(&mut buf)
            .await
            .expect("write to vec should always be success");
        buf
    }

    #[inline]
    /// Get inlined bytes as printable string, all the bytes will displayed with escaped ascii code.
    async fn printable_inlined(&self) -> String {
        self.inlined().await.escape_ascii().to_string()
    }
}

pub struct CleanUp<F: FnOnce()> {
    pub f: Option<F>,
}

impl<F: FnOnce()> Drop for CleanUp<F> {
    fn drop(&mut self) {
        if let Some(f) = self.f.take() {
            f();
        }
    }
}

/// Escape a string value for SQL.
pub fn sql_value_escape(value: &str) -> String {
    SingleQuoteSqlValueEscaped(value).to_string()
}

pub fn sql_value_escaped_fmt(value: &str) -> SingleQuoteSqlValueEscaped<'_> {
    SingleQuoteSqlValueEscaped(value)
}

/// Escape a string value for SQL.
pub struct SingleQuoteSqlValueEscaped<'a>(&'a str);

impl std::fmt::Display for SingleQuoteSqlValueEscaped<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let value = self.0;
        write!(f, "'")?;

        for c in value.chars() {
            match c {
                '\0' => {
                    // taosc uses C escape syntax for SQL which not support null byte escape,
                    // so we need to ignore null byte.
                }
                '\'' => {
                    write!(f, "'")?;
                    write!(f, "'")?;
                }

                '\t' => {
                    write!(f, "\\")?;
                    write!(f, "t")?;
                }
                '\r' => {
                    write!(f, "\\")?;
                    write!(f, "r")?;
                }
                '\n' => {
                    write!(f, "\\")?;
                    write!(f, "n")?;
                }
                '\\' | '"' => {
                    write!(f, "\\")?;
                    write!(f, "{c}")?;
                }
                _ => {
                    write!(f, "{c}")?;
                }
            }
        }
        write!(f, "'")
    }
}

#[cfg(test)]
mod edition_tests {
    use super::{Edition, ShowGrants};
    use crate::common::raw::{ColumnView, RawBlock};
    use crate::common::Precision;
    use serde::Deserialize;

    fn deserialize_grants(fields: &[&str], values: &[&str]) -> Edition {
        let views = values
            .iter()
            .map(|value| ColumnView::from_varchar(vec![*value]))
            .collect::<Vec<_>>();
        let mut raw = RawBlock::from_views(&views, Precision::Millisecond);
        raw.with_field_names(fields.iter().copied());
        let mut row = raw.rows().next().expect("SHOW GRANTS fixture has one row");
        Edition::from(ShowGrants::deserialize(&mut row).expect("SHOW GRANTS row deserializes"))
    }

    #[test]
    fn show_grants_deserializes_current_ten_column_layout_by_name() {
        let fields = [
            "version",
            "expire_time",
            "service_time",
            "expired",
            "state",
            "timeseries",
            "dnodes",
            "cpu_cores",
            "vnodes",
            "storage_size",
        ];
        let valid = deserialize_grants(
            &fields,
            &[
                "TDengine TSDB-Enterprise free",
                "2027-12-16 00:00:00",
                "2027-12-16 00:00:00",
                "false",
                "granted",
                "0",
                "0",
                "0",
                "0",
                "0",
            ],
        );
        assert_eq!(valid.edition, "free");
        assert!(!valid.expired);
        assert!(valid.is_enterprise_edition());
        assert!(valid.assert_enterprise_edition().is_ok());

        let expired = deserialize_grants(
            &fields,
            &[
                "TDengine TSDB-Enterprise free",
                "2027-12-16 00:00:00",
                "2027-12-16 00:00:00",
                "true",
                "granted",
                "0",
                "0",
                "0",
                "0",
                "0",
            ],
        );
        assert_eq!(expired.edition, "free");
        assert!(expired.expired);
        assert!(!expired.is_enterprise_edition());
        assert!(expired
            .assert_enterprise_edition()
            .err()
            .is_some_and(|error| error.to_string().contains("your edition is expired")));
    }

    #[test]
    fn community_oem_suffixes_are_not_enterprise_editions() {
        let fields = [
            "version",
            "expire_time",
            "service_time",
            "expired",
            "state",
            "timeseries",
            "dnodes",
            "cpu_cores",
            "vnodes",
            "storage_size",
        ];
        for version in [
            "Acme DB free",
            "Acme DB official",
            "Acme DB trial",
            "Acme DB cloud",
        ] {
            let edition = deserialize_grants(
                &fields,
                &[
                    version,
                    "unlimited",
                    "limited",
                    "false",
                    "ungranted",
                    "0",
                    "0",
                    "0",
                    "0",
                    "0",
                ],
            );
            assert!(!edition.is_enterprise_edition(), "{version:?}");
            assert!(edition
                .assert_enterprise_edition()
                .err()
                .is_some_and(|error| error
                    .to_string()
                    .contains("your edition is not enterprise edition")));
        }

        let bare = deserialize_grants(
            &fields,
            &[
                "free",
                "unlimited",
                "limited",
                "false",
                "ungranted",
                "0",
                "0",
                "0",
                "0",
                "0",
            ],
        );
        assert!(!bare.is_enterprise_edition());
        for edition in ["free", "official", "trial", "cloud"] {
            let direct = grants_with_metadata(
                edition,
                Some("false"),
                Some("unlimited"),
                Some("limited"),
                Some("ungranted"),
            );
            assert!(!direct.is_enterprise_edition(), "{edition}");
        }
    }

    #[test]
    fn prefixed_enterprise_suffix_requires_enterprise_grant_evidence() {
        let fields = [
            "version",
            "expire_time",
            "service_time",
            "expired",
            "state",
            "timeseries",
            "dnodes",
            "cpu_cores",
            "vnodes",
            "storage_size",
        ];
        for (version, state, expired) in [
            ("Acme DB free", Some("ungranted"), Some("false")),
            ("Acme DB free", None, Some("false")),
        ] {
            let values = [
                version,
                "unlimited",
                "",
                expired.unwrap_or(""),
                state.unwrap_or(""),
                "0",
                "0",
                "0",
                "0",
                "0",
            ];
            let edition = deserialize_grants(&fields, &values);
            assert!(!edition.is_enterprise_edition(), "{version}");
            let direct = grants_with_metadata(version, expired, Some("unlimited"), None, state);
            assert!(!direct.is_enterprise_edition(), "{version}");
        }
    }

    #[test]
    fn show_grants_deserializes_legacy_three_column_layout_by_name() {
        let fields = ["version", "expire_time", "expired"];
        for (version, flag, expected_edition, expected_expired) in [
            ("free", "false", "free", false),
            ("free", "true", "free", true),
            ("official", "false", "official", false),
            ("official", "true", "official", true),
        ] {
            let edition = deserialize_grants(&fields, &[version, "2027-12-16 00:00:00", flag]);
            assert_eq!(edition.edition, expected_edition);
            assert_eq!(edition.expired, expected_expired);
        }
    }

    #[test]
    fn show_grants_deserializes_legacy_layout_without_expired_column() {
        let fields = ["version", "expire_time", "timeseries"];
        let unlimited = deserialize_grants(&fields, &["free", "unlimited", "0"]);
        assert_eq!(unlimited.edition, "free");
        assert!(!unlimited.expired);
        assert!(unlimited.assert_enterprise_edition().is_ok());

        let finite = deserialize_grants(&fields, &["free", "2020-01-01 00:00:00", "0"]);
        assert_eq!(finite.edition, "free");
        assert!(finite.expired);
        assert!(finite
            .assert_enterprise_edition()
            .err()
            .is_some_and(|error| error.to_string().contains("your edition is expired")));
    }

    fn grants(version: &str, expired: Option<&str>, expire_time: Option<&str>) -> Edition {
        Edition::from(ShowGrants {
            version: version.to_owned(),
            expired: expired.map(str::to_owned),
            expire_time: expire_time.map(str::to_owned),
            service_time: None,
            state: None,
        })
    }

    fn grants_with_metadata(
        version: &str,
        expired: Option<&str>,
        expire_time: Option<&str>,
        service_time: Option<&str>,
        state: Option<&str>,
    ) -> Edition {
        Edition::from(ShowGrants {
            version: version.to_owned(),
            expired: expired.map(str::to_owned),
            expire_time: expire_time.map(str::to_owned),
            service_time: service_time.map(str::to_owned),
            state: state.map(str::to_owned),
        })
    }

    #[test]
    fn show_grants_parses_enterprise_versions_and_expiration() {
        for (version, edition) in [
            ("TDengine TSDB-Enterprise free", "free"),
            ("TDengine TSDB-Enterprise official", "official"),
            ("TDengine TSDB-Enterprise trial", "trial"),
            ("TDengine TSDB-Enterprise cloud", "cloud"),
            ("free", "free"),
            ("official", "official"),
            ("trial", "trial"),
        ] {
            let valid = if version.starts_with("TDengine TSDB-Enterprise") {
                grants_with_metadata(
                    version,
                    Some("false"),
                    None,
                    Some("unlimited"),
                    Some("granted"),
                )
            } else {
                grants(version, Some("false"), None)
            };
            assert_eq!(valid.edition, edition);
            assert!(!valid.expired);
            assert!(valid.is_enterprise_edition());
            assert!(valid.assert_enterprise_edition().is_ok());
            let expired = if version.starts_with("TDengine TSDB-Enterprise") {
                grants_with_metadata(
                    version,
                    Some("true"),
                    None,
                    Some("unlimited"),
                    Some("expired"),
                )
            } else {
                grants(version, Some("true"), None)
            };
            assert!(expired.expired);
            assert_eq!(expired.is_enterprise_edition(), edition == "cloud");
            if edition != "cloud" {
                assert!(expired
                    .assert_enterprise_edition()
                    .err()
                    .is_some_and(|error| error.to_string().contains("your edition is expired")));
            }
        }
        assert!(!grants("free", Some("unlimited"), None).expired);
        assert!(!grants("free", None, Some("unlimited")).expired);
        assert!(grants("free", None, Some("2020-01-01 00:00:00")).expired);
        assert!(grants("free", None, None).expired);
        for version in ["TDengine TSDB-OSS", "community", "", "oss"] {
            for expired in [false, true] {
                let status = grants(version, Some(if expired { "true" } else { "false" }), None);
                assert!(!status.is_enterprise_edition(), "{version:?}");
            }
        }
    }

    #[test]
    fn enterprise_grant_states_and_trial_metadata_are_recognized() {
        let fields = [
            "version",
            "expire_time",
            "service_time",
            "expired",
            "state",
            "timeseries",
            "dnodes",
            "cpu_cores",
            "vnodes",
            "storage_size",
        ];
        for (state, expired, is_active) in [
            ("granted", "false", true),
            ("expired", "true", false),
            ("revoked", "true", false),
        ] {
            let edition = deserialize_grants(
                &fields,
                &[
                    "TDengine TSDB-Enterprise free",
                    "unlimited",
                    "unlimited",
                    expired,
                    state,
                    "0",
                    "0",
                    "0",
                    "0",
                    "0",
                ],
            );
            assert_eq!(edition.edition, "free");
            assert_eq!(edition.is_enterprise_edition(), is_active, "{state}");
        }

        for version in [
            "TDengine TSDB-Enterprise official",
            "TDengine TSDB-Enterprise cloud",
        ] {
            let edition = deserialize_grants(
                &fields,
                &[
                    version,
                    "unlimited",
                    "unlimited",
                    "false",
                    "granted",
                    "0",
                    "0",
                    "0",
                    "0",
                    "0",
                ],
            );
            assert!(edition.is_enterprise_edition(), "{version}");
        }

        let trial = grants_with_metadata(
            "TDengine TSDB-Enterprise trial",
            Some("false"),
            Some("2026-12-30 00:00:00"),
            Some("2026-12-30 00:00:00"),
            Some("ungranted"),
        );
        assert!(trial.is_enterprise_edition());
        let expired_trial = grants_with_metadata(
            "TDengine TSDB-Enterprise trial",
            Some("true"),
            Some("2026-12-30 00:00:00"),
            Some("2026-12-30 00:00:00"),
            Some("ungranted"),
        );
        assert!(!expired_trial.is_enterprise_edition());
        assert!(expired_trial
            .assert_enterprise_edition()
            .err()
            .is_some_and(|error| error.to_string().contains("your edition is expired")));

        for version in ["free", "official"] {
            let legacy = grants_with_metadata(version, Some("false"), None, None, None);
            assert!(legacy.is_enterprise_edition(), "{version}");
        }
    }

    #[test]
    fn show_grants_deserializes_optional_legacy_fields() {
        let current: ShowGrants = serde_json::from_str(
            r#"{"version":"TDengine TSDB-Enterprise free","expired":"false","expire_time":"unlimited"}"#,
        )
        .expect("valid SHOW GRANTS JSON");
        assert!(!Edition::from(current).expired);
        let legacy: ShowGrants = serde_json::from_str(
            r#"{"version":"TDengine TSDB-Enterprise free","expire_time":"unlimited"}"#,
        )
        .expect("valid legacy SHOW GRANTS JSON");
        assert!(!Edition::from(legacy).expired);
    }

    #[test]
    fn edition_enterprise_validation() {
        for edition in ["official", "trial", "cloud"] {
            let edition = Edition::new(edition, false);
            assert!(edition.is_enterprise_edition());
            assert!(edition.assert_enterprise_edition().is_ok());
        }

        let cloud = Edition::new("cloud", true);
        assert!(cloud.is_enterprise_edition());
        assert!(cloud.assert_enterprise_edition().is_ok());

        let free = Edition::new("free", false);
        assert!(free.is_enterprise_edition());
        assert!(free.assert_enterprise_edition().is_ok());

        for edition in ["free", "official", "trial"] {
            let edition = Edition::new(edition, true);
            assert!(!edition.is_enterprise_edition());
            let error = edition.assert_enterprise_edition().unwrap_err();
            assert!(error.to_string().contains("your edition is expired"));
        }

        for edition in ["oss", "community", "unknown"] {
            for expired in [false, true] {
                let edition = Edition::new(edition, expired);
                assert!(!edition.is_enterprise_edition());
                let error = edition.assert_enterprise_edition().unwrap_err();
                assert!(error
                    .to_string()
                    .contains("your edition is not enterprise edition"));
            }
        }
    }
}

#[test]
fn test_sql_value_escape() {
    let expects = [
        ("", "''"),
        ("'", "''''"),
        ("\0", "''"),
        ("\t", "'\\t'"),
        ("\r", "'\\r'"),
        ("\n", "'\\n'"),
        ("\\", "'\\\\'"),
        ("\"", "'\\\"'"),
        ("A", "'A'"),
    ];
    for (i, e) in expects {
        let o = sql_value_escape(i);
        assert_eq!(e, o);
    }
}

#[test]
fn inlined_bytes() -> std::io::Result<()> {
    let s = "abcd";
    let mut vec: Vec<u8> = Vec::new();
    let bytes = InlinableWrite::write_inlined_bytes::<1>(&mut vec, s.as_bytes())?;
    assert_eq!(bytes, 5);
    assert_eq!(&vec, b"\x04abcd");

    let r = InlinableRead::read_inlined_str::<1>(&mut vec.as_slice())?;
    assert_eq!(r, "abcd");
    Ok(())
}
