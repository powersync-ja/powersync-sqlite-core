use alloc::borrow::Cow;
use alloc::collections::BTreeMap;
use alloc::rc::Rc;
use alloc::string::String;
use alloc::vec::Vec;
use serde::Deserialize;
use serde::de::{Error, IgnoredAny, VariantAccess, Visitor};
use serde_with::{DisplayFromStr, serde_as};

use crate::bson;
use crate::error::PowerSyncError;

use super::Checksum;
use super::bucket_priority::BucketPriority;

/// While we would like to always borrow strings for efficiency, that's not consistently possible.
/// With the JSON decoder, borrowing from input data is only possible when the string contains no
/// escape sequences (otherwise, the string is not a direct view of input data and we need an
/// internal copy).
pub type SyncLineStr<'a> = Cow<'a, str>;

#[derive(Clone, Copy)]
pub enum SyncLineSource<'a> {
    /// Sync lines that have been decoded from JSON.
    Text(&'a str),

    /// Sync lines that have been decoded from BSON.
    Binary(&'a [u8]),
}

impl<'a> SyncLineSource<'a> {
    pub fn len(&self) -> usize {
        match self {
            SyncLineSource::Text(text) => text.len(),
            SyncLineSource::Binary(binary) => binary.len(),
        }
    }
}

pub struct SyncLineWithSource<'a> {
    pub source: SyncLineSource<'a>,
    pub line: SyncLine<'a>,
}

impl<'a> SyncLineWithSource<'a> {
    pub fn from_text(source: &'a str) -> Result<Self, PowerSyncError> {
        let line = serde_json::from_str(source)
            .map_err(|e| PowerSyncError::sync_protocol_error("invalid text line", e))?;
        Ok(SyncLineWithSource {
            source: SyncLineSource::Text(source),
            line,
        })
    }

    pub fn from_binary(source: &'a [u8]) -> Result<Self, PowerSyncError> {
        let line = bson::from_bytes(source)
            .map_err(|e| PowerSyncError::sync_protocol_error("invalid binary line", e))?;
        Ok(SyncLineWithSource {
            source: SyncLineSource::Binary(source),
            line,
        })
    }
}

#[derive(Debug)]

pub enum SyncLine<'a> {
    Checkpoint(Checkpoint<'a>),
    CheckpointDiff(CheckpointDiff<'a>),
    CheckpointComplete(CheckpointComplete),
    CheckpointPartiallyComplete(CheckpointPartiallyComplete),
    Data(DataLine<'a>),
    KeepAlive(TokenExpiresIn),
    Dictionary(DictionaryLine<'a>),
    UnknownSyncLine,
}

impl<'de> Deserialize<'de> for SyncLine<'de> {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        struct SyncLineVisitor;

        impl<'de> Visitor<'de> for SyncLineVisitor {
            type Value = SyncLine<'de>;

            fn expecting(&self, formatter: &mut core::fmt::Formatter) -> core::fmt::Result {
                write!(formatter, "a sync line")
            }

            fn visit_enum<A>(self, data: A) -> Result<Self::Value, A::Error>
            where
                A: serde::de::EnumAccess<'de>,
            {
                let (name, payload) = data.variant::<&'de str>()?;
                Ok(match name {
                    "checkpoint" => SyncLine::Checkpoint(payload.newtype_variant::<Checkpoint>()?),
                    "checkpoint_diff" => {
                        SyncLine::CheckpointDiff(payload.newtype_variant::<CheckpointDiff>()?)
                    }
                    "checkpoint_complete" => SyncLine::CheckpointComplete(
                        payload.newtype_variant::<CheckpointComplete>()?,
                    ),
                    "partial_checkpoint_complete" => SyncLine::CheckpointPartiallyComplete(
                        payload.newtype_variant::<CheckpointPartiallyComplete>()?,
                    ),
                    "dictionary" => {
                        SyncLine::Dictionary(payload.newtype_variant::<DictionaryLine>()?)
                    }
                    "data" => SyncLine::Data(payload.newtype_variant::<DataLine>()?),
                    "token_expires_in" => {
                        SyncLine::KeepAlive(payload.newtype_variant::<TokenExpiresIn>()?)
                    }
                    _ => {
                        payload.newtype_variant::<IgnoredAny>()?;

                        SyncLine::UnknownSyncLine
                    }
                })
            }
        }

        deserializer.deserialize_enum("SyncLine", &[], SyncLineVisitor)
    }
}

#[serde_as]
#[derive(Deserialize, Debug)]
pub struct Checkpoint<'a> {
    #[serde_as(as = "DisplayFromStr")]
    pub last_op_id: i64,
    #[serde(default)]
    #[serde_as(as = "Option<DisplayFromStr>")]
    pub write_checkpoint: Option<i64>,
    #[serde(borrow)]
    pub buckets: Vec<BucketChecksum<'a>>,
    #[serde(default, borrow)]
    pub streams: Vec<StreamDescription<'a>>,
}

#[derive(Deserialize, Debug)]
pub struct StreamDescription<'a> {
    pub name: SyncLineStr<'a>,
    pub is_default: bool,
    pub errors: Rc<Vec<StreamSubscriptionError>>,
}

#[derive(Deserialize, Debug)]
pub struct StreamSubscriptionError {
    pub subscription: StreamSubscriptionErrorCause,
    pub message: String,
}

/// The concrete stream subscription that has caused an error.
#[derive(Debug)]
pub enum StreamSubscriptionErrorCause {
    /// The error is caused by the stream being subscribed to by default (i.e., no parameters).
    Default,
    /// The error is caused by an explicit subscription (e.g. due to invalid parameters).
    ///
    /// The inner value is the index into  [StreamSubscriptionRequest::subscriptions] of the
    /// faulty subscription.
    ExplicitSubscription(usize),
}

impl<'de> Deserialize<'de> for StreamSubscriptionErrorCause {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        struct CauseVisitor;

        impl<'de> Visitor<'de> for CauseVisitor {
            type Value = StreamSubscriptionErrorCause;

            fn expecting(&self, formatter: &mut core::fmt::Formatter) -> core::fmt::Result {
                write!(formatter, "default or index")
            }

            fn visit_str<E>(self, _v: &str) -> Result<Self::Value, E>
            where
                E: Error,
            {
                return Ok(StreamSubscriptionErrorCause::Default);
            }

            fn visit_u64<E>(self, v: u64) -> Result<Self::Value, E>
            where
                E: Error,
            {
                return Ok(StreamSubscriptionErrorCause::ExplicitSubscription(
                    v as usize,
                ));
            }

            fn visit_i32<E>(self, v: i32) -> Result<Self::Value, E>
            where
                E: Error,
            {
                return Ok(StreamSubscriptionErrorCause::ExplicitSubscription(
                    v as usize,
                ));
            }
        }

        deserializer.deserialize_any(CauseVisitor)
    }
}

#[serde_as]
#[derive(Deserialize, Debug)]
pub struct CheckpointDiff<'a> {
    #[serde_as(as = "DisplayFromStr")]
    pub last_op_id: i64,
    #[serde(borrow)]
    pub updated_buckets: Vec<BucketChecksum<'a>>,
    #[serde(borrow)]
    pub removed_buckets: Vec<SyncLineStr<'a>>,
    #[serde_as(as = "Option<DisplayFromStr>")]
    pub write_checkpoint: Option<i64>,
}

#[derive(Deserialize, Debug)]
pub struct CheckpointComplete {
    //    #[serde(deserialize_with = "deserialize_string_to_i64")]
    //    pub last_op_id: i64,
}

#[derive(Deserialize, Debug)]
pub struct CheckpointPartiallyComplete {
    //    #[serde(deserialize_with = "deserialize_string_to_i64")]
    //    pub last_op_id: i64,
    pub priority: BucketPriority,
}

#[serde_as]
#[derive(Deserialize, Debug)]
pub struct BucketChecksum<'a> {
    #[serde(borrow)]
    pub bucket: SyncLineStr<'a>,
    pub checksum: Checksum,
    #[serde(default)]
    pub priority: Option<BucketPriority>,
    #[serde(default)]
    pub count: Option<i64>,
    #[serde(default)]
    pub subscriptions: Rc<Vec<BucketSubscriptionReason>>,
    //    #[serde(default)]
    //    #[serde(deserialize_with = "deserialize_optional_string_to_i64")]
    //    pub last_op_id: Option<i64>,
}

/// The reason for why a bucket was included in a checkpoint.
#[derive(Debug)]
pub enum BucketSubscriptionReason {
    /// A bucket was created from a default stream.
    ///
    /// The inner value is the index of the stream in [Checkpoint::streams].
    DerivedFromDefaultStream(usize),
    /// A bucket was created for a subscription id we've explicitly requested in the sync request.
    ///
    /// The inner value is the index of the stream in [StreamSubscriptionRequest::subscriptions].
    DerivedFromExplicitSubscription(usize),
}

impl<'de> Deserialize<'de> for BucketSubscriptionReason {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        struct MyVisitor;

        const VARIANTS: &'static [&'static str] = &["default", "sub"];

        impl<'de> Visitor<'de> for MyVisitor {
            type Value = BucketSubscriptionReason;

            fn expecting(&self, formatter: &mut core::fmt::Formatter) -> core::fmt::Result {
                write!(formatter, "a subscription reason")
            }

            fn visit_enum<A>(self, data: A) -> Result<Self::Value, A::Error>
            where
                A: serde::de::EnumAccess<'de>,
            {
                let (key, variant) = data.variant::<&'de str>()?;
                Ok(match key {
                    "default" => BucketSubscriptionReason::DerivedFromDefaultStream(
                        variant.newtype_variant()?,
                    ),
                    "sub" => BucketSubscriptionReason::DerivedFromExplicitSubscription(
                        variant.newtype_variant()?,
                    ),
                    other => return Err(A::Error::unknown_variant(other, VARIANTS)),
                })
            }
        }

        deserializer.deserialize_enum("BucketSubscriptionReason", VARIANTS, MyVisitor)
    }
}

/// A globally unique protocol id, independent of the numeric id inside a zstd dictionary.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct DictionaryId(pub [u8; 16]);

impl<'de> Deserialize<'de> for DictionaryId {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct IdVisitor;
        impl<'de> Visitor<'de> for IdVisitor {
            type Value = DictionaryId;
            fn expecting(&self, f: &mut core::fmt::Formatter) -> core::fmt::Result {
                f.write_str("a UUID string or 16-byte UUID")
            }
            fn visit_str<E: Error>(self, value: &str) -> Result<Self::Value, E> {
                uuid::Uuid::parse_str(value)
                    .map(|id| DictionaryId(*id.as_bytes()))
                    .map_err(E::custom)
            }
            fn visit_bytes<E: Error>(self, value: &[u8]) -> Result<Self::Value, E> {
                value.try_into().map(DictionaryId).map_err(E::custom)
            }
        }
        deserializer.deserialize_any(IdVisitor)
    }
}

#[derive(Deserialize, Debug)]
pub struct DictionaryLine<'a> {
    pub id: DictionaryId,
    #[serde(borrow)]
    pub dictionary: &'a [u8],
}

#[derive(Deserialize, Debug)]
pub struct DataLine<'a> {
    #[serde(default)]
    pub dict: Option<DictionaryId>,
    #[serde(borrow)]
    pub bucket: SyncLineStr<'a>,
    pub data: Vec<OplogEntry<'a>>,
    //    #[serde(default)]
    //    pub has_more: bool,
    //    #[serde(default, borrow)]
    //    pub after: Option<SyncLineStr<'a>>,
    //    #[serde(default, borrow)]
    //    pub next_after: Option<SyncLineStr<'a>>,
}

#[serde_as]
#[derive(Deserialize, Debug)]
pub struct OplogEntry<'a> {
    pub checksum: Checksum,
    #[serde_as(as = "DisplayFromStr")]
    pub op_id: i64,
    pub op: OpType,
    #[serde(default, borrow)]
    pub object_id: Option<SyncLineStr<'a>>,
    #[serde(default, borrow)]
    pub object_type: Option<SyncLineStr<'a>>,
    #[serde(default, borrow)]
    pub subkey: Option<SyncLineStr<'a>>,
    #[serde(default, borrow)]
    pub data: Option<OplogData<'a>>,
    #[serde(default, borrow)]
    pub c: Option<&'a [u8]>,
    #[serde(default)]
    pub dict: Option<DictionaryId>,
}

#[derive(Debug)]
pub enum OplogData<'a> {
    /// A string encoding a well-formed JSON object representing values of the row.
    Json { data: Cow<'a, str> },
    //    BsonDocument { data: Cow<'a, [u8]> },
}

impl OplogData<'_> {
    /// The row id is stored separately in the oplog. Strip it before persisting plaintext
    /// row data, keeping nested values (including their numeric precision) intact.
    pub fn remove_id(&mut self) -> Result<(), PowerSyncError> {
        let Self::Json { data } = self;
        let mut fields: BTreeMap<String, &serde_json::value::RawValue> = serde_json::from_str(data)
            .map_err(|e| PowerSyncError::sync_protocol_error("invalid oplog JSON object", e))?;
        if fields.remove("id").is_some() {
            *data = Cow::Owned(serde_json::to_string(&fields).map_err(PowerSyncError::internal)?);
        }
        Ok(())
    }
}

#[derive(Deserialize, Debug, Clone, Copy, PartialEq, Eq)]
pub enum OpType {
    CLEAR,
    MOVE,
    PUT,
    REMOVE,
}

#[repr(transparent)]
#[derive(Deserialize, Debug, Clone, Copy)]
pub struct TokenExpiresIn(pub i32);

impl TokenExpiresIn {
    pub fn is_expired(self) -> bool {
        self.0 <= 0
    }

    pub fn should_prefetch(self) -> bool {
        !self.is_expired() && self.0 <= 30
    }
}

impl<'a, 'de: 'a> Deserialize<'de> for OplogData<'a> {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        // For now, we will always get oplog data as a string. In the future, there may be the
        // option of the sync service sending BSON-encoded data lines too, but that's not relevant
        // for now.
        return Ok(OplogData::Json {
            data: Deserialize::deserialize(deserializer)?,
        });
    }
}

#[cfg(test)]
mod tests {

    use alloc::string::ToString;
    use core::assert_matches;

    use super::*;

    fn deserialize(source: &'_ str) -> SyncLine<'_> {
        serde_json::from_str(source).expect("Should have deserialized")
    }

    #[test]
    fn parse_token_expires_in() {
        assert_matches!(
            deserialize(r#"{"token_expires_in": 123}"#),
            SyncLine::KeepAlive(TokenExpiresIn(123))
        );
    }

    #[test]
    fn parse_checkpoint() {
        assert_matches!(
            deserialize(r#"{"checkpoint": {"last_op_id": "10", "buckets": []}}"#),
            SyncLine::Checkpoint(Checkpoint {
                last_op_id: 10,
                write_checkpoint: None,
                buckets: _,
                streams: _,
            })
        );

        let SyncLine::Checkpoint(checkpoint) = deserialize(
            r#"{"checkpoint": {"last_op_id": "10", "buckets": [{"bucket": "a", "checksum": 10}]}}"#,
        ) else {
            panic!("Expected checkpoint");
        };

        assert_eq!(checkpoint.buckets.len(), 1);
        let bucket = &checkpoint.buckets[0];
        assert_eq!(bucket.bucket, "a");
        assert_eq!(bucket.checksum, 10u32.into());
        assert_eq!(bucket.priority, None);

        let SyncLine::Checkpoint(checkpoint) = deserialize(
            r#"{"checkpoint": {"last_op_id": "10", "buckets": [{"bucket": "a", "priority": 1, "checksum": 10}]}}"#,
        ) else {
            panic!("Expected checkpoint");
        };

        assert_eq!(checkpoint.buckets.len(), 1);
        let bucket = &checkpoint.buckets[0];
        assert_eq!(bucket.bucket, "a");
        assert_eq!(bucket.checksum, 10u32.into());
        assert_eq!(bucket.priority, Some(BucketPriority { number: 1 }));

        assert_matches!(
            deserialize(
                r#"{"checkpoint":{"write_checkpoint":null,"last_op_id":"1","buckets":[{"bucket":"a","checksum":0,"priority":3,"count":1}]}}"#
            ),
            SyncLine::Checkpoint(Checkpoint {
                last_op_id: 1,
                write_checkpoint: None,
                buckets: _,
                streams: _,
            })
        );
    }

    #[test]
    fn parse_checkpoint_diff() {
        let SyncLine::CheckpointDiff(diff) = deserialize(
            r#"{"checkpoint_diff": {"last_op_id": "10", "buckets": [], "updated_buckets": [], "removed_buckets": [], "write_checkpoint": null}}"#,
        ) else {
            panic!("Expected checkpoint diff")
        };

        assert_eq!(diff.updated_buckets.len(), 0);
        assert_eq!(diff.removed_buckets.len(), 0);
    }

    #[test]
    fn parse_checkpoint_diff_escape() {
        let SyncLine::CheckpointDiff(diff) = deserialize(
            r#"{"checkpoint_diff": {"last_op_id": "10", "buckets": [], "updated_buckets": [], "removed_buckets": ["foo\""], "write_checkpoint": null}}"#,
        ) else {
            panic!("Expected checkpoint diff")
        };

        assert_eq!(diff.removed_buckets[0], "foo\"");
    }

    #[test]
    fn parse_checkpoint_diff_no_write_checkpoint() {
        let SyncLine::CheckpointDiff(_diff) = deserialize(
            r#"{"checkpoint_diff":{"last_op_id":"12","updated_buckets":[{"bucket":"a","count":12,"checksum":0,"priority":3}],"removed_buckets":[]}}"#,
        ) else {
            panic!("Expected checkpoint diff")
        };
    }

    #[test]
    fn parse_checkpoint_complete() {
        assert_matches!(
            deserialize(r#"{"checkpoint_complete": {"last_op_id": "10"}}"#),
            SyncLine::CheckpointComplete(CheckpointComplete {
                // last_op_id: 10
            })
        );
    }

    #[test]
    fn parse_checkpoint_partially_complete() {
        assert_matches!(
            deserialize(r#"{"partial_checkpoint_complete": {"last_op_id": "10", "priority": 1}}"#),
            SyncLine::CheckpointPartiallyComplete(CheckpointPartiallyComplete {
                //last_op_id: 10,
                priority: BucketPriority { number: 1 }
            })
        );
    }

    #[test]
    fn parse_data() {
        let SyncLine::Data(data) = deserialize(
            r#"{"data": {
                "bucket": "bkt",
                "data": [{"checksum":10,"op_id":"1","object_id":"test","object_type":"users","op":"PUT","subkey":null,"data":"{\"name\":\"user 0\",\"email\":\"0@example.org\"}"}],
                "after": null,
                "next_after": null}
                }"#,
        ) else {
            panic!("Expected data line")
        };

        assert_eq!(data.bucket, "bkt");

        assert_eq!(data.data.len(), 1);
        let entry = &data.data[0];
        assert_eq!(entry.checksum, 10u32.into());
        assert_matches!(
            &data.data[0],
            OplogEntry {
                checksum: _,
                op_id: 1,
                object_id: Some(_),
                object_type: Some(_),
                op: OpType::PUT,
                subkey: None,
                data: _,
                c: _,
                dict: _,
            }
        );
    }

    #[test]
    fn remove_row_id_preserves_nested_ids_and_numbers() {
        let mut row = OplogData::Json {
            data: Cow::Borrowed(
                r#"{"id":"row-id","nested":{"id":"nested-id"},"number":123456789012345678901234567890,"decimal":1.234567890123456789}"#,
            ),
        };
        row.remove_id().unwrap();
        let OplogData::Json { data } = row;
        assert_eq!(
            data,
            r#"{"decimal":1.234567890123456789,"nested":{"id":"nested-id"},"number":123456789012345678901234567890}"#
        );
    }

    #[test]
    fn remove_row_id_handles_escaped_keys_and_id_only_objects() {
        let mut row = OplogData::Json {
            data: Cow::Borrowed(r#"{"\u0069d":"row-id"}"#),
        };
        row.remove_id().unwrap();
        let OplogData::Json { data } = row;
        assert_eq!(data, "{}");
    }

    #[test]
    fn remove_row_id_preserves_json_without_an_id() {
        let original = r#"{ "value": 1, "nested": {"id": "nested-id"} }"#;
        let mut row = OplogData::Json {
            data: Cow::Borrowed(original),
        };
        row.remove_id().unwrap();
        let OplogData::Json { data } = row;
        assert_matches!(data, Cow::Borrowed(_));
        assert_eq!(data, original);
    }

    #[test]
    fn parse_unknown() {
        assert_matches!(deserialize("{\"foo\": {}}"), SyncLine::UnknownSyncLine);
        assert_matches!(deserialize("{\"foo\": 123}"), SyncLine::UnknownSyncLine);
    }

    #[test]
    fn parse_invalid_duplicate_key() {
        let e = serde_json::from_str::<SyncLine>(r#"{"foo": {}, "bar": {}}"#).unwrap_err();
        assert_eq!(e.to_string(), "expected value at line 1 column 10");
    }
}
