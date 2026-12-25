// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use crate::{
    ControlStatePrecision, ControlStateWindow, ControlStateWindowUnit, Error, FeaturePoint, Result,
};

pub(crate) fn json_error(err: serde_json::Error) -> Error {
    Error {
        code: 0,
        message: err.to_string(),
    }
}

/// An entry's field name, read without building a `Value` to check its type.
///
/// Reading it as a `serde_json::Value` first cost a node and its `String` for every field --
/// visible as the allocation count barely moving while the byte count fell twentyfold.
#[cfg(feature = "proxy")]
struct MaybeFieldName(Option<String>);

#[cfg(feature = "proxy")]
impl<'de> serde::Deserialize<'de> for MaybeFieldName {
    fn deserialize<D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        struct Visit;
        impl<'de> serde::de::Visitor<'de> for Visit {
            type Value = MaybeFieldName;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a field name")
            }
            fn visit_str<E>(self, value: &str) -> std::result::Result<Self::Value, E> {
                Ok(MaybeFieldName(Some(value.to_string())))
            }
            fn visit_string<E>(self, value: String) -> std::result::Result<Self::Value, E> {
                Ok(MaybeFieldName(Some(value)))
            }
            fn visit_unit<E>(self) -> std::result::Result<Self::Value, E> {
                Ok(MaybeFieldName(None))
            }
            fn visit_none<E>(self) -> std::result::Result<Self::Value, E> {
                Ok(MaybeFieldName(None))
            }
            fn visit_bool<E>(self, _value: bool) -> std::result::Result<Self::Value, E> {
                Ok(MaybeFieldName(None))
            }
            fn visit_u64<E>(self, _value: u64) -> std::result::Result<Self::Value, E> {
                Ok(MaybeFieldName(None))
            }
            fn visit_i64<E>(self, _value: i64) -> std::result::Result<Self::Value, E> {
                Ok(MaybeFieldName(None))
            }
            fn visit_f64<E>(self, _value: f64) -> std::result::Result<Self::Value, E> {
                Ok(MaybeFieldName(None))
            }
            fn visit_seq<A: serde::de::SeqAccess<'de>>(
                self,
                mut seq: A,
            ) -> std::result::Result<Self::Value, A::Error> {
                while seq.next_element::<serde::de::IgnoredAny>()?.is_some() {}
                Ok(MaybeFieldName(None))
            }
            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                mut map: A,
            ) -> std::result::Result<Self::Value, A::Error> {
                while map
                    .next_entry::<serde::de::IgnoredAny, serde::de::IgnoredAny>()?
                    .is_some()
                {}
                Ok(MaybeFieldName(None))
            }
        }
        deserializer.deserialize_any(Visit)
    }
}

/// One `[field, value]` entry, decoded as leniently as the previous walk was.
///
/// Yields `None` for the shapes that walk dropped -- an entry that is not an array, one with
/// fewer than two elements, or one whose field is not a string -- rather than failing the whole
/// answer. It also IGNORES any element past the second, so a server that adds a third does not
/// break a client that only wants the first two. A strict two-element tuple would refuse both.
#[cfg(feature = "proxy")]
pub(crate) struct MaybeEntry(pub(crate) Option<(String, String)>);

#[cfg(feature = "proxy")]
impl<'de> serde::Deserialize<'de> for MaybeEntry {
    fn deserialize<D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        struct Visit;
        impl<'de> serde::de::Visitor<'de> for Visit {
            type Value = MaybeEntry;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a [field, value] entry")
            }
            fn visit_seq<A: serde::de::SeqAccess<'de>>(
                self,
                mut seq: A,
            ) -> std::result::Result<Self::Value, A::Error> {
                // The field must be a string, as before; anything else drops the entry, but the
                // rest of the array still has to be consumed so the stream stays aligned.
                let field: Option<String> = match seq.next_element::<MaybeFieldName>()? {
                    Some(MaybeFieldName(field)) => field,
                    None => return Ok(MaybeEntry(None)),
                };
                let value: Option<ByteText> = seq.next_element()?;
                while seq.next_element::<serde::de::IgnoredAny>()?.is_some() {}
                Ok(MaybeEntry(match (field, value) {
                    (Some(field), Some(ByteText(value))) => Some((field, value)),
                    _ => None,
                }))
            }
            fn visit_str<E>(self, _value: &str) -> std::result::Result<Self::Value, E> {
                Ok(MaybeEntry(None))
            }
            fn visit_unit<E>(self) -> std::result::Result<Self::Value, E> {
                Ok(MaybeEntry(None))
            }
            fn visit_none<E>(self) -> std::result::Result<Self::Value, E> {
                Ok(MaybeEntry(None))
            }
            fn visit_bool<E>(self, _value: bool) -> std::result::Result<Self::Value, E> {
                Ok(MaybeEntry(None))
            }
            fn visit_u64<E>(self, _value: u64) -> std::result::Result<Self::Value, E> {
                Ok(MaybeEntry(None))
            }
            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                mut map: A,
            ) -> std::result::Result<Self::Value, A::Error> {
                while map
                    .next_entry::<serde::de::IgnoredAny, serde::de::IgnoredAny>()?
                    .is_some()
                {}
                Ok(MaybeEntry(None))
            }
        }
        deserializer.deserialize_any(Visit)
    }
}

/// A list, tolerating an answer where it is not a list at all.
///
/// `#[serde(default)]` covers an ABSENT field only: a present field of the wrong type still
/// fails the parse, which would refuse answers the `Value` walks accepted -- each took the
/// member and produced nothing unless it was an array. `{"entries": {}}` is exactly that case,
/// and it is what caught this.
#[cfg(feature = "proxy")]
pub(crate) struct LenientList<T>(pub(crate) Vec<T>);

// Written out rather than derived: a derived `Default` would demand `T: Default`, which an
// empty list does not need and `MaybeEntry` does not have.
#[cfg(feature = "proxy")]
impl<T> Default for LenientList<T> {
    fn default() -> Self {
        LenientList(Vec::new())
    }
}

#[cfg(feature = "proxy")]
impl<'de, T: serde::Deserialize<'de>> serde::Deserialize<'de> for LenientList<T> {
    fn deserialize<D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        struct Visit<T>(std::marker::PhantomData<T>);
        impl<'de, T: serde::Deserialize<'de>> serde::de::Visitor<'de> for Visit<T> {
            type Value = LenientList<T>;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a list")
            }
            fn visit_seq<A: serde::de::SeqAccess<'de>>(
                self,
                mut seq: A,
            ) -> std::result::Result<Self::Value, A::Error> {
                let mut items = Vec::with_capacity(seq.size_hint().unwrap_or(0));
                while let Some(item) = seq.next_element::<T>()? {
                    items.push(item);
                }
                Ok(LenientList(items))
            }
            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                mut map: A,
            ) -> std::result::Result<Self::Value, A::Error> {
                while map
                    .next_entry::<serde::de::IgnoredAny, serde::de::IgnoredAny>()?
                    .is_some()
                {}
                Ok(LenientList(Vec::new()))
            }
            fn visit_unit<E>(self) -> std::result::Result<Self::Value, E> {
                Ok(LenientList(Vec::new()))
            }
            fn visit_none<E>(self) -> std::result::Result<Self::Value, E> {
                Ok(LenientList(Vec::new()))
            }
            fn visit_str<E>(self, _value: &str) -> std::result::Result<Self::Value, E> {
                Ok(LenientList(Vec::new()))
            }
            fn visit_bool<E>(self, _value: bool) -> std::result::Result<Self::Value, E> {
                Ok(LenientList(Vec::new()))
            }
            fn visit_u64<E>(self, _value: u64) -> std::result::Result<Self::Value, E> {
                Ok(LenientList(Vec::new()))
            }
            fn visit_some<D: serde::Deserializer<'de>>(
                self,
                deserializer: D,
            ) -> std::result::Result<Self::Value, D::Error> {
                serde::Deserialize::deserialize(deserializer)
            }
        }
        deserializer.deserialize_any(Visit(std::marker::PhantomData))
    }
}

/// A flag in an `exists` list, read as leniently as `as_bool()` read it: anything that is not a
/// boolean answers "unknown" and lets the caller fall back to whether the value was null.
#[cfg(feature = "proxy")]
pub(crate) struct LenientFlag(pub(crate) Option<bool>);

#[cfg(feature = "proxy")]
impl<'de> serde::Deserialize<'de> for LenientFlag {
    fn deserialize<D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        struct Visit;
        impl<'de> serde::de::Visitor<'de> for Visit {
            type Value = LenientFlag;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a flag")
            }
            fn visit_bool<E>(self, value: bool) -> std::result::Result<Self::Value, E> {
                Ok(LenientFlag(Some(value)))
            }
            fn visit_u64<E>(self, _value: u64) -> std::result::Result<Self::Value, E> {
                Ok(LenientFlag(None))
            }
            fn visit_i64<E>(self, _value: i64) -> std::result::Result<Self::Value, E> {
                Ok(LenientFlag(None))
            }
            fn visit_f64<E>(self, _value: f64) -> std::result::Result<Self::Value, E> {
                Ok(LenientFlag(None))
            }
            fn visit_str<E>(self, _value: &str) -> std::result::Result<Self::Value, E> {
                Ok(LenientFlag(None))
            }
            fn visit_unit<E>(self) -> std::result::Result<Self::Value, E> {
                Ok(LenientFlag(None))
            }
            fn visit_none<E>(self) -> std::result::Result<Self::Value, E> {
                Ok(LenientFlag(None))
            }
            fn visit_seq<A: serde::de::SeqAccess<'de>>(
                self,
                mut seq: A,
            ) -> std::result::Result<Self::Value, A::Error> {
                while seq.next_element::<serde::de::IgnoredAny>()?.is_some() {}
                Ok(LenientFlag(None))
            }
            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                mut map: A,
            ) -> std::result::Result<Self::Value, A::Error> {
                while map
                    .next_entry::<serde::de::IgnoredAny, serde::de::IgnoredAny>()?
                    .is_some()
                {}
                Ok(LenientFlag(None))
            }
            fn visit_some<D: serde::Deserializer<'de>>(
                self,
                deserializer: D,
            ) -> std::result::Result<Self::Value, D::Error> {
                serde::Deserialize::deserialize(deserializer)
            }
        }
        deserializer.deserialize_any(Visit)
    }
}

/// A multi-get answer: the values, and the separate list saying which were present.
#[cfg(feature = "proxy")]
#[derive(serde::Deserialize, Default)]
pub(crate) struct MultiValuePayload {
    #[serde(default)]
    pub(crate) values: LenientList<Option<ByteText>>,
    #[serde(default)]
    pub(crate) exists: Option<LenientList<LenientFlag>>,
}

#[cfg(feature = "proxy")]
impl MultiValuePayload {
    /// One answer per value, `None` where the value was not present.
    ///
    /// Presence is what the `exists` list says when it has an entry for this position, and
    /// otherwise whether the value itself was null -- exactly the fallback the previous walk
    /// applied, including when `exists` is shorter than `values`.
    pub(crate) fn into_texts(self) -> Vec<Option<String>> {
        let exists = self.exists;
        self.values
            .0
            .into_iter()
            .enumerate()
            .map(|(index, value)| {
                let present = exists
                    .as_ref()
                    .and_then(|items| items.0.get(index))
                    .and_then(|flag| flag.0)
                    .unwrap_or(value.is_some());
                if present {
                    Some(value.map(|ByteText(text)| text).unwrap_or_default())
                } else {
                    None
                }
            })
            .collect()
    }
}

/// An answer whose payload nothing reads.
///
/// The write calls parsed their whole answer into a `Value` and dropped it on the next line
/// with `.map(|_| ())`. The status still has to be read -- that is what says the write
/// happened -- but the payload beside it can be stepped over instead of built.
#[cfg(feature = "proxy")]
#[derive(Default)]
pub(crate) struct IgnoredPayload;

#[cfg(feature = "proxy")]
impl<'de> serde::Deserialize<'de> for IgnoredPayload {
    fn deserialize<D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        serde::de::IgnoredAny::deserialize(deserializer).map(|_| IgnoredPayload)
    }
}

/// A list-shaped answer, parsed without building a `Value` of it.
///
/// `default` covers an absent list, which the previous form handled by substituting an empty
/// array. A list present but not an array still fails the parse, which is what `from_value`
/// did with it, so nothing that used to be refused is now accepted.
#[cfg(feature = "proxy")]
#[derive(serde::Deserialize, Default)]
pub(crate) struct RowsPayload {
    #[serde(default)]
    pub(crate) rows: Vec<crate::SequenceFeatureRow>,
}

#[cfg(feature = "proxy")]
#[derive(serde::Deserialize, Default)]
pub(crate) struct PointsPayload {
    #[serde(default)]
    pub(crate) points: Vec<crate::FeaturePoint>,
}

/// An answer carrying a single `value`, parsed without building a `Value` of it.
///
/// `Option` reproduces what the `Value` path answered for each shape: absent gives `None`
/// through `default`, an explicit null gives `None` through the `Option`, and a present value
/// that is not an array gives the empty string, because the byte decoder answered that for a
/// non-array and the callers' null filter let it through.
/// A number read the way `Value::as_u64()` reads one: a non-negative integer that fits, and
/// nothing otherwise. These sites went through `as_u64().unwrap_or_default()`, so a negative, a
/// float, a string, null, a list or a map all answered 0. A plain `u64` field would instead FAIL
/// the whole parse on a present-but-negative number, which is a different answer.
#[cfg(feature = "proxy")]
#[derive(Default)]
pub(crate) struct LenientU64(pub(crate) Option<u64>);

#[cfg(feature = "proxy")]
impl<'de> serde::Deserialize<'de> for LenientU64 {
    fn deserialize<D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        struct Visit;
        impl<'de> serde::de::Visitor<'de> for Visit {
            type Value = LenientU64;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("an unsigned number")
            }
            fn visit_u64<E>(self, value: u64) -> std::result::Result<Self::Value, E> {
                Ok(LenientU64(Some(value)))
            }
            fn visit_i64<E>(self, _value: i64) -> std::result::Result<Self::Value, E> {
                Ok(LenientU64(None))
            }
            fn visit_f64<E>(self, _value: f64) -> std::result::Result<Self::Value, E> {
                Ok(LenientU64(None))
            }
            fn visit_bool<E>(self, _value: bool) -> std::result::Result<Self::Value, E> {
                Ok(LenientU64(None))
            }
            fn visit_str<E>(self, _value: &str) -> std::result::Result<Self::Value, E> {
                Ok(LenientU64(None))
            }
            fn visit_unit<E>(self) -> std::result::Result<Self::Value, E> {
                Ok(LenientU64(None))
            }
            fn visit_none<E>(self) -> std::result::Result<Self::Value, E> {
                Ok(LenientU64(None))
            }
            fn visit_seq<A: serde::de::SeqAccess<'de>>(
                self,
                mut seq: A,
            ) -> std::result::Result<Self::Value, A::Error> {
                while seq.next_element::<serde::de::IgnoredAny>()?.is_some() {}
                Ok(LenientU64(None))
            }
            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                mut map: A,
            ) -> std::result::Result<Self::Value, A::Error> {
                while map
                    .next_entry::<serde::de::IgnoredAny, serde::de::IgnoredAny>()?
                    .is_some()
                {}
                Ok(LenientU64(None))
            }
            fn visit_some<D: serde::Deserializer<'de>>(
                self,
                deserializer: D,
            ) -> std::result::Result<Self::Value, D::Error> {
                serde::Deserialize::deserialize(deserializer)
            }
        }
        deserializer.deserialize_any(Visit)
    }
}

/// The same, read the way `Value::as_i64()` reads a number. Kept apart from [`LenientU64`] because
/// the two answer differently on a negative, and `exists` depends on that: it tests `!= 0`, so a
/// negative counted as present before and must keep counting.
#[cfg(feature = "proxy")]
#[derive(Default)]
pub(crate) struct LenientI64(pub(crate) Option<i64>);

#[cfg(feature = "proxy")]
impl<'de> serde::Deserialize<'de> for LenientI64 {
    fn deserialize<D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        struct Visit;
        impl<'de> serde::de::Visitor<'de> for Visit {
            type Value = LenientI64;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a signed number")
            }
            fn visit_i64<E>(self, value: i64) -> std::result::Result<Self::Value, E> {
                Ok(LenientI64(Some(value)))
            }
            fn visit_u64<E>(self, value: u64) -> std::result::Result<Self::Value, E> {
                Ok(LenientI64(i64::try_from(value).ok()))
            }
            fn visit_f64<E>(self, _value: f64) -> std::result::Result<Self::Value, E> {
                Ok(LenientI64(None))
            }
            fn visit_bool<E>(self, _value: bool) -> std::result::Result<Self::Value, E> {
                Ok(LenientI64(None))
            }
            fn visit_str<E>(self, _value: &str) -> std::result::Result<Self::Value, E> {
                Ok(LenientI64(None))
            }
            fn visit_unit<E>(self) -> std::result::Result<Self::Value, E> {
                Ok(LenientI64(None))
            }
            fn visit_none<E>(self) -> std::result::Result<Self::Value, E> {
                Ok(LenientI64(None))
            }
            fn visit_seq<A: serde::de::SeqAccess<'de>>(
                self,
                mut seq: A,
            ) -> std::result::Result<Self::Value, A::Error> {
                while seq.next_element::<serde::de::IgnoredAny>()?.is_some() {}
                Ok(LenientI64(None))
            }
            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                mut map: A,
            ) -> std::result::Result<Self::Value, A::Error> {
                while map
                    .next_entry::<serde::de::IgnoredAny, serde::de::IgnoredAny>()?
                    .is_some()
                {}
                Ok(LenientI64(None))
            }
            fn visit_some<D: serde::Deserializer<'de>>(
                self,
                deserializer: D,
            ) -> std::result::Result<Self::Value, D::Error> {
                serde::Deserialize::deserialize(deserializer)
            }
        }
        deserializer.deserialize_any(Visit)
    }
}

#[cfg(feature = "proxy")]
#[derive(serde::Deserialize, Default)]
pub(crate) struct UnsignedValuePayload {
    #[serde(default)]
    pub(crate) value: LenientU64,
}

#[cfg(feature = "proxy")]
#[derive(serde::Deserialize, Default)]
pub(crate) struct SignedValuePayload {
    #[serde(default)]
    pub(crate) value: LenientI64,
}

/// A control-state count answers under `value`, and older answers under `count`.
///
/// The fallback is on PRESENCE, not on parseability: the call read `value` if the key was there at
/// all and `count` only if it was not, so a present-but-unreadable `value` answered 0 rather than
/// falling through. A derived `Option<i64>` per field cannot express that, because a present null
/// and an absent key both arrive as `None`, so presence is tracked here instead.
#[cfg(feature = "proxy")]
#[derive(Default)]
pub(crate) struct CountValuePayload {
    pub(crate) value_present: bool,
    pub(crate) value: Option<i64>,
    pub(crate) count: Option<i64>,
}

#[cfg(feature = "proxy")]
impl CountValuePayload {
    /// `value` when its key was present, `count` otherwise, and 0 when neither reads as a number.
    pub(crate) fn count_or_value(&self) -> i64 {
        if self.value_present {
            self.value.unwrap_or_default()
        } else {
            self.count.unwrap_or_default()
        }
    }
}

#[cfg(feature = "proxy")]
impl<'de> serde::Deserialize<'de> for CountValuePayload {
    fn deserialize<D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        struct Visit;
        impl<'de> serde::de::Visitor<'de> for Visit {
            type Value = CountValuePayload;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a control-state count answer")
            }
            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                mut map: A,
            ) -> std::result::Result<Self::Value, A::Error> {
                let mut answer = CountValuePayload::default();
                while let Some(key) = map.next_key::<std::borrow::Cow<'_, str>>()? {
                    match key.as_ref() {
                        "value" => {
                            answer.value_present = true;
                            answer.value = map.next_value::<LenientI64>()?.0;
                        }
                        "count" => answer.count = map.next_value::<LenientI64>()?.0,
                        _ => {
                            map.next_value::<serde::de::IgnoredAny>()?;
                        }
                    }
                }
                Ok(answer)
            }
            fn visit_unit<E>(self) -> std::result::Result<Self::Value, E> {
                Ok(CountValuePayload::default())
            }
            fn visit_none<E>(self) -> std::result::Result<Self::Value, E> {
                Ok(CountValuePayload::default())
            }
            fn visit_some<D: serde::Deserializer<'de>>(
                self,
                deserializer: D,
            ) -> std::result::Result<Self::Value, D::Error> {
                serde::Deserialize::deserialize(deserializer)
            }
        }
        deserializer.deserialize_any(Visit)
    }
}

#[cfg(feature = "proxy")]
#[derive(serde::Deserialize, Default)]
pub(crate) struct MembersPayload {
    #[serde(default)]
    pub(crate) members: LenientList<ByteText>,
}

#[cfg(feature = "proxy")]
#[derive(serde::Deserialize, Default)]
pub(crate) struct ValuePayload {
    #[serde(default)]
    pub(crate) value: Option<ByteText>,
}

#[cfg(feature = "proxy")]
impl ValuePayload {
    /// The text, or `None` when the answer carried no value.
    pub(crate) fn into_text(self) -> Option<String> {
        self.value.map(|ByteText(text)| text)
    }
}

/// A hash-shaped answer, parsed without building a `Value` of it.
#[cfg(feature = "proxy")]
#[derive(serde::Deserialize, Default)]
pub(crate) struct HashEntriesPayload {
    #[serde(default)]
    pub(crate) entries: LenientList<MaybeEntry>,
}

#[cfg(feature = "proxy")]
impl HashEntriesPayload {
    /// The pairs that survived, in the order they arrived.
    pub(crate) fn into_pairs(self) -> Vec<(String, String)> {
        self.entries
            .0
            .into_iter()
            .filter_map(|entry| entry.0)
            .collect()
    }
}

/// One byte of a byte array, decoded as leniently as the array decoder always was.
///
/// The previous decoder read each element with `as_u64().unwrap_or_default() as u8`, so a
/// non-number became 0 and anything above 255 wrapped. `next_element::<u8>()` would refuse both
/// and fail the whole answer, so this reproduces the old reading instead.
#[cfg(feature = "proxy")]
struct LenientByte(u8);

#[cfg(feature = "proxy")]
impl<'de> serde::Deserialize<'de> for LenientByte {
    fn deserialize<D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        struct Visit;
        impl<'de> serde::de::Visitor<'de> for Visit {
            type Value = LenientByte;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a byte value")
            }
            fn visit_u64<E>(self, value: u64) -> std::result::Result<Self::Value, E> {
                Ok(LenientByte(value as u8))
            }
            fn visit_i64<E>(self, value: i64) -> std::result::Result<Self::Value, E> {
                Ok(LenientByte(if value < 0 { 0 } else { value as u64 as u8 }))
            }
            fn visit_f64<E>(self, _value: f64) -> std::result::Result<Self::Value, E> {
                Ok(LenientByte(0))
            }
            fn visit_bool<E>(self, _value: bool) -> std::result::Result<Self::Value, E> {
                Ok(LenientByte(0))
            }
            fn visit_str<E>(self, _value: &str) -> std::result::Result<Self::Value, E> {
                Ok(LenientByte(0))
            }
            fn visit_unit<E>(self) -> std::result::Result<Self::Value, E> {
                Ok(LenientByte(0))
            }
            fn visit_none<E>(self) -> std::result::Result<Self::Value, E> {
                Ok(LenientByte(0))
            }
            fn visit_some<D: serde::Deserializer<'de>>(
                self,
                deserializer: D,
            ) -> std::result::Result<Self::Value, D::Error> {
                serde::Deserialize::deserialize(deserializer)
            }
        }
        deserializer.deserialize_any(Visit)
    }
}

/// A byte array decoded straight into the string it stands for.
///
/// Reads the array as it streams past rather than building a `Vec<Value>` of its elements and
/// then walking that. Anything that is not an array decodes to the empty string, which is what
/// the array decoder answered for a non-array.
#[cfg(feature = "proxy")]
#[derive(Default)]
pub(crate) struct ByteText(pub(crate) String);

#[cfg(feature = "proxy")]
impl<'de> serde::Deserialize<'de> for ByteText {
    fn deserialize<D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        struct Visit;
        impl<'de> serde::de::Visitor<'de> for Visit {
            type Value = ByteText;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("an array of byte values")
            }
            fn visit_seq<A: serde::de::SeqAccess<'de>>(
                self,
                mut seq: A,
            ) -> std::result::Result<Self::Value, A::Error> {
                // serde_json does not know a JSON array's length, so `size_hint` is None here
                // and a buffer starting empty reallocates its way up for every value. Starting
                // at a typical value's size keeps the ordinary case to one allocation.
                let mut bytes = Vec::with_capacity(seq.size_hint().unwrap_or(64));
                while let Some(LenientByte(byte)) = seq.next_element()? {
                    bytes.push(byte);
                }
                Ok(ByteText(match String::from_utf8(bytes) {
                    Ok(text) => text,
                    Err(error) => String::from_utf8_lossy(error.as_bytes()).into_owned(),
                }))
            }
            fn visit_str<E>(self, _value: &str) -> std::result::Result<Self::Value, E> {
                Ok(ByteText(String::new()))
            }
            fn visit_unit<E>(self) -> std::result::Result<Self::Value, E> {
                Ok(ByteText(String::new()))
            }
            fn visit_none<E>(self) -> std::result::Result<Self::Value, E> {
                Ok(ByteText(String::new()))
            }
            fn visit_bool<E>(self, _value: bool) -> std::result::Result<Self::Value, E> {
                Ok(ByteText(String::new()))
            }
            fn visit_u64<E>(self, _value: u64) -> std::result::Result<Self::Value, E> {
                Ok(ByteText(String::new()))
            }
            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                mut map: A,
            ) -> std::result::Result<Self::Value, A::Error> {
                while map
                    .next_entry::<serde::de::IgnoredAny, serde::de::IgnoredAny>()?
                    .is_some()
                {}
                Ok(ByteText(String::new()))
            }
        }
        deserializer.deserialize_any(Visit)
    }
}

#[cfg(test)]
/// Lifts one member out of an owned response, leaving `Null` in its place.
///
/// `response.get(name).cloned()` copies the subtree out of a value that is dropped on the next
/// line. On this client every call lifts `response` out of the envelope that way, and the
/// decoders then lift a member out of THAT copy, so a payload is copied twice before anything
/// reads it. Taking leaves the member where it was and moves it out.
pub(crate) fn take_member(value: &mut serde_json::Value, name: &str) -> Option<serde_json::Value> {
    // No null filtering here: `.get(name).cloned()` yields `Some(Null)` for a member that is
    // present and null, and two call sites below depend on telling that apart from absent. The
    // sites that want null treated as absent keep their own filter.
    value.get_mut(name).map(serde_json::Value::take)
}

#[cfg(test)]
/// Decodes a JSON array of byte values into the string it stands for.
///
/// The value is owned, so the array is consumed rather than cloned out of it, and the bytes are
/// collected into a buffer sized from the array. `from_utf8` then takes that buffer as the
/// string's own storage, which is the ordinary case and copies nothing; the lossy path still
/// runs when the bytes are not valid UTF-8, and produces exactly what it produced before.
pub(crate) fn json_byte_array_to_string(value: serde_json::Value) -> String {
    let items = match value {
        serde_json::Value::Array(items) => items,
        _ => return String::new(),
    };
    let mut bytes = Vec::with_capacity(items.len());
    bytes.extend(
        items
            .into_iter()
            .map(|item| item.as_u64().unwrap_or_default() as u8),
    );
    match String::from_utf8(bytes) {
        Ok(text) => text,
        Err(error) => String::from_utf8_lossy(error.as_bytes()).into_owned(),
    }
}

#[cfg(test)]
/// Decodes the `entries` of a hash response into `(field, value)` pairs.
///
/// The response is owned, so `entries` is taken out of it rather than cloned, and each entry is
/// consumed in place: the field string is moved out instead of being copied with `to_string`,
/// and the value array is moved into the byte decoder instead of being cloned for it. The
/// pairs are the same pairs; `the_hash_entries_decode_to_what_they_did` holds that.
pub(crate) fn response_hash_entries_to_strings(
    mut response: serde_json::Value,
) -> Vec<(String, String)> {
    let entries = match take_member(&mut response, "entries") {
        Some(serde_json::Value::Array(entries)) => entries,
        _ => return Vec::new(),
    };
    let mut pairs = Vec::with_capacity(entries.len());
    for entry in entries {
        let entry = match entry {
            serde_json::Value::Array(entry) => entry,
            _ => continue,
        };
        let mut parts = entry.into_iter();
        let field = match parts.next() {
            Some(serde_json::Value::String(field)) => field,
            _ => continue,
        };
        let Some(value) = parts.next() else { continue };
        pairs.push((field, json_byte_array_to_string(value)));
    }
    pairs
}

#[cfg(test)]
pub(crate) fn response_feature_points(
    mut response: serde_json::Value,
) -> Result<Vec<FeaturePoint>> {
    serde_json::from_value(
        take_member(&mut response, "points").unwrap_or_else(|| serde_json::json!([])),
    )
    .map_err(json_error)
}

pub(crate) fn proxy_timestamp_ms(occur_time_seconds: u64) -> u64 {
    if occur_time_seconds > 0 {
        return occur_time_seconds.saturating_mul(1000);
    }
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_millis() as u64)
        .unwrap_or_default()
}

pub(crate) fn control_state_precision_ms(precision: ControlStatePrecision) -> u64 {
    match precision {
        ControlStatePrecision::OneSecond => 1000,
        ControlStatePrecision::FiveSeconds => 5000,
        ControlStatePrecision::TenSeconds => 10000,
        ControlStatePrecision::OneMinute => 60_000,
        ControlStatePrecision::FiveMinutes => 5 * 60_000,
        ControlStatePrecision::TenMinutes => 10 * 60_000,
        ControlStatePrecision::OneHour => 60 * 60_000,
        ControlStatePrecision::OneDay => 24 * 60 * 60_000,
        ControlStatePrecision::OneMonth => 30 * 24 * 60 * 60_000,
    }
}

pub(crate) fn control_state_window_ms(window: ControlStateWindow) -> (u64, u64) {
    let end = if window.end > 0 {
        window.end as u64
    } else {
        proxy_timestamp_ms(0)
    };
    let start = if window.start >= 0 {
        window.start as u64
    } else {
        end.saturating_sub(control_state_window_unit_ms(window.unit))
    };
    (start, end)
}

pub(crate) fn control_state_window_unit_ms(unit: ControlStateWindowUnit) -> u64 {
    match unit {
        ControlStateWindowUnit::Second => 1000,
        ControlStateWindowUnit::Minute => 60_000,
        ControlStateWindowUnit::Hour => 60 * 60_000,
        ControlStateWindowUnit::Day => 24 * 60 * 60_000,
    }
}

pub(crate) fn parse_http_endpoint(endpoint: &str) -> Result<(String, u16, String)> {
    let without_scheme = endpoint.strip_prefix("http://").ok_or_else(|| Error {
        code: 0,
        message: "Rust proxy SDK currently expects an http:// endpoint".to_string(),
    })?;
    let (authority, path) = without_scheme
        .split_once('/')
        .unwrap_or((without_scheme, ""));
    let (host, port) = if let Some((host, port)) = authority.rsplit_once(':') {
        let port = port.parse::<u16>().map_err(|_| Error {
            code: 0,
            message: "invalid proxy endpoint port".to_string(),
        })?;
        (host.to_string(), port)
    } else {
        (authority.to_string(), 80)
    };
    let base_path = if path.is_empty() {
        String::new()
    } else {
        format!("/{path}")
    };
    Ok((host, port, base_path))
}

#[cfg(all(test, feature = "proxy"))]
mod response_decode_equivalence {
    use super::*;

    /// The decoders as they were written before, kept to compare against.
    mod previous {
        pub(super) fn json_byte_array_to_string(value: serde_json::Value) -> String {
            let bytes = value
                .as_array()
                .cloned()
                .unwrap_or_default()
                .into_iter()
                .map(|item| item.as_u64().unwrap_or_default() as u8)
                .collect::<Vec<_>>();
            String::from_utf8_lossy(&bytes).into_owned()
        }

        pub(super) fn response_hash_entries_to_strings(
            response: serde_json::Value,
        ) -> Vec<(String, String)> {
            response
                .get("entries")
                .and_then(|value| value.as_array())
                .cloned()
                .unwrap_or_default()
                .into_iter()
                .filter_map(|entry| {
                    let entry = entry.as_array()?;
                    let field = entry.first()?.as_str()?.to_string();
                    let value = super::json_byte_array_to_string(entry.get(1)?.clone());
                    Some((field, value))
                })
                .collect()
        }
    }

    /// Taking a member answers what cloning it answered.
    ///
    /// Every decode path lifts its payload through this now, so it has to agree with
    /// `.get(name).cloned()` on every shape -- including a member that is PRESENT AND NULL,
    /// which two call sites tell apart from absent. It also has to leave the source usable,
    /// since the envelope is read for its status before the payload is lifted out.
    #[test]
    fn taking_a_member_answers_what_cloning_it_answered() {
        let shapes = vec![
            serde_json::json!({"response": {"value": [104]}}),
            serde_json::json!({"response": null}),
            serde_json::json!({"other": 1}),
            serde_json::json!({}),
            serde_json::json!({"response": []}),
            serde_json::json!({"response": "text"}),
            // Not an object: both forms answer None.
            serde_json::json!([1, 2]),
            serde_json::json!(null),
            serde_json::json!(7),
        ];
        for shape in shapes {
            let cloned = shape.get("response").cloned();
            let mut taken_from = shape.clone();
            let taken = take_member(&mut taken_from, "response");
            assert_eq!(taken, cloned, "take disagreed with clone for {shape}");
        }

        // The member is left as Null rather than removed, so the rest of the envelope still
        // reads normally after the payload has been lifted out.
        let mut envelope = serde_json::json!({"status": {"ok": true}, "response": {"a": 1}});
        let payload = take_member(&mut envelope, "response").expect("the payload is there");
        assert_eq!(payload, serde_json::json!({"a": 1}));
        assert_eq!(envelope["status"]["ok"], serde_json::json!(true));
        assert!(
            envelope["response"].is_null(),
            "the member should be left null"
        );
        assert_eq!(
            take_member(&mut envelope, "response"),
            Some(serde_json::Value::Null),
            "a second take answers what a clone of the now-null member would"
        );
    }

    /// The body carries the same pairs it always carried.
    ///
    /// Asserts the PARSED body, not its bytes, and that is the whole point: `json!` rendered
    /// through a sorted map and this emits the three fixed fields first, so the byte order
    /// differs on purpose. A request body is parsed by the server on arrival -- never stored,
    /// read back, hashed or signed -- so only the pairs matter. The stored-record work in this
    /// client needed byte equality for exactly the opposite reason.
    #[test]
    fn the_service_body_carries_the_same_pairs() {
        use crate::{ProxyClient, ProxyOptions};

        let client = ProxyClient::connect(ProxyOptions::new(
            "http://127.0.0.1:1/gateway",
            "a-namespace",
            "a-table",
        ));

        // What the previous assembly produced, for the same inputs.
        fn previously(
            namespace: &str,
            table: &str,
            key: &str,
            extra: &[(&str, serde_json::Value)],
        ) -> serde_json::Value {
            let mut body = serde_json::json!({
                "namespace": namespace,
                "table_name": table,
                "key": key,
            });
            let object = body.as_object_mut().expect("object body");
            for (name, value) in extra {
                object.insert((*name).to_string(), value.clone());
            }
            body
        }

        // No extras.
        let now = serde_json::to_value(client.proxy_service_body("k", [])).expect("serialises");
        assert_eq!(now, previously("a-namespace", "a-table", "k", &[]));

        // One extra.
        let now = serde_json::to_value(
            client.proxy_service_body("k", [("field", serde_json::json!("f"))]),
        )
        .expect("serialises");
        assert_eq!(
            now,
            previously(
                "a-namespace",
                "a-table",
                "k",
                &[("field", serde_json::json!("f"))]
            )
        );

        // Several, including a nested value and one that shadows a fixed field -- the old
        // assembly let a later insert win, and a map still does.
        let extras = [
            ("ttl_s", serde_json::json!(3600u64)),
            ("value", serde_json::json!([1u8, 2, 3])),
            ("nested", serde_json::json!({"a": [1, {"b": null}]})),
        ];
        let now = serde_json::to_value(client.proxy_service_body("k", extras.clone()))
            .expect("serialises");
        assert_eq!(now, previously("a-namespace", "a-table", "k", &extras));

        // An extra that SHADOWS a fixed field. The old assembly inserted into a map, so the
        // extra replaced the fixed value; this emits both entries and the parser keeps the
        // last. Either way the pairs a server reads are the same, which is what is asserted.
        let shadowing = [("key", serde_json::json!("from-the-extra"))];
        let now =
            serde_json::to_value(client.proxy_service_body("from-the-argument", shadowing.clone()))
                .expect("serialises");
        assert_eq!(
            now,
            previously("a-namespace", "a-table", "from-the-argument", &shadowing),
            "a shadowing extra must resolve the way it always did"
        );

        // An empty key and an empty namespace still render as present fields.
        let blank = ProxyClient::connect(ProxyOptions::new("http://127.0.0.1:1", "", ""));
        let now = serde_json::to_value(blank.proxy_service_body("", [])).expect("serialises");
        assert_eq!(now, previously("", "", "", &[]));
    }

    /// The typed answer yields the pairs the Value walk yielded.
    ///
    /// Covers every shape the old walk tolerated -- a non-array entry, a short one, a non-string
    /// field, a value that is not an array, invalid UTF-8, values outside a byte -- because a
    /// strict tuple would have refused several of them and failed the whole answer. Includes an
    /// entry with a THIRD element, which the old walk ignored and a strict tuple would reject:
    /// that is the forward-compatibility the lenient decoder keeps.
    #[test]
    fn the_typed_answer_yields_the_same_pairs() {
        let payloads = vec![
            serde_json::json!({"entries": []}),
            serde_json::json!({}),
            serde_json::json!({"entries": [["a", [104, 105]]]}),
            serde_json::json!({"entries": [["b", [50]], ["a", [49]], ["c", [51]]]}),
            serde_json::json!({"entries": [["a"]]}),
            serde_json::json!({"entries": ["not an array"]}),
            serde_json::json!({"entries": [[7, [49]]]}),
            serde_json::json!({"entries": [[null, [49]], ["ok", [50]]]}),
            serde_json::json!({"entries": [["a", "not an array"]]}),
            serde_json::json!({"entries": [["a", [0x80]]]}),
            serde_json::json!({"entries": [["a", [300, 1000000]]]}),
            serde_json::json!({"entries": [["a", ["x", null, true]]]}),
            serde_json::json!({"entries": {}}),
            serde_json::json!({"entries": null}),
            // A third element the old walk ignored.
            serde_json::json!({"entries": [["a", [104], "something new"]]}),
        ];
        for payload in payloads {
            let through_value = response_hash_entries_to_strings(payload.clone());

            let wire = serde_json::to_vec(&serde_json::json!({
                "status": {"ok": true},
                "response": payload
            }))
            .expect("renders");
            let envelope: crate::proxy_transport::ServiceEnvelope<HashEntriesPayload> =
                serde_json::from_slice(&wire).expect("the typed answer parses");
            let typed = envelope.response.into_pairs();

            assert_eq!(typed, through_value, "the pairs differ for {payload}");
        }
    }

    /// A single-value answer reads the way it read through the document.
    ///
    /// The three callers differ in how they treat an absent or null value -- `get` and the
    /// control-state query answer `None`, `hget` answers the empty string -- so both readings
    /// are compared, for every shape the old path could meet.
    #[test]
    fn a_single_value_answer_reads_the_same_way() {
        let payloads = vec![
            serde_json::json!({"value": [104, 105]}),
            serde_json::json!({"value": []}),
            serde_json::json!({"value": null}),
            serde_json::json!({}),
            serde_json::json!({"value": "not an array"}),
            serde_json::json!({"value": {}}),
            serde_json::json!({"value": 7}),
            serde_json::json!({"value": [0x80]}),
            serde_json::json!({"value": [300, 1000000]}),
            serde_json::json!({"value": ["x", null, true]}),
        ];
        for payload in payloads {
            // What `get` and the control-state query used to compute.
            let mut owned = payload.clone();
            let previous_optional = take_member(&mut owned, "value")
                .filter(|value| !value.is_null())
                .map(json_byte_array_to_string);
            // What `hget` used to compute.
            let mut owned = payload.clone();
            let previous_text = json_byte_array_to_string(
                take_member(&mut owned, "value").unwrap_or_else(|| serde_json::json!([])),
            );

            let wire = serde_json::to_vec(&serde_json::json!({
                "status": {"ok": true},
                "response": payload
            }))
            .expect("renders");
            let envelope: crate::proxy_transport::ServiceEnvelope<ValuePayload> =
                serde_json::from_slice(&wire).expect("the typed answer parses");
            let typed = envelope.response.into_text();

            assert_eq!(
                typed, previous_optional,
                "the optional reading differs for {payload}"
            );
            assert_eq!(
                typed.clone().unwrap_or_default(),
                previous_text,
                "the text reading differs for {payload}"
            );
        }
    }

    /// A multi-get answer reads the way it read through the document.
    ///
    /// The subtle part is presence: it comes from a separate `exists` list, falling back to
    /// whether the value itself was null -- including when that list is SHORTER than the values,
    /// or holds something that is not a boolean, both of which the old walk tolerated.
    #[test]
    fn a_multi_get_answer_reads_the_same_way() {
        let payloads = vec![
            serde_json::json!({"values": [[104], [105]]}),
            serde_json::json!({"values": [[104], null]}),
            // exists overrides the null-ness, in both directions.
            serde_json::json!({"values": [[104], null], "exists": [true, true]}),
            serde_json::json!({"values": [[104], [105]], "exists": [false, false]}),
            // Shorter than the values: the rest falls back.
            serde_json::json!({"values": [[104], null, [106]], "exists": [false]}),
            // Not booleans: each falls back on its own.
            serde_json::json!({"values": [[104], null], "exists": ["yes", 1]}),
            serde_json::json!({"values": [], "exists": []}),
            serde_json::json!({}),
            serde_json::json!({"values": {}}),
            serde_json::json!({"values": null}),
            serde_json::json!({"values": [[104]], "exists": {}}),
            serde_json::json!({"values": ["not an array"]}),
            serde_json::json!({"values": [[0x80]]}),
        ];
        for payload in payloads {
            // What hmget used to compute.
            let raw_values = payload
                .get("values")
                .and_then(|value| value.as_array())
                .cloned()
                .unwrap_or_default();
            let exists = payload
                .get("exists")
                .and_then(|value| value.as_array())
                .cloned();
            let previous: Vec<Option<String>> = raw_values
                .into_iter()
                .enumerate()
                .map(|(index, value)| {
                    let present = exists
                        .as_ref()
                        .and_then(|items| items.get(index))
                        .and_then(|value| value.as_bool())
                        .unwrap_or(!value.is_null());
                    if present {
                        Some(json_byte_array_to_string(value))
                    } else {
                        None
                    }
                })
                .collect();

            let wire = serde_json::to_vec(&serde_json::json!({
                "status": {"ok": true},
                "response": payload
            }))
            .expect("renders");
            let envelope: crate::proxy_transport::ServiceEnvelope<MultiValuePayload> =
                serde_json::from_slice(&wire).expect("the typed answer parses");

            assert_eq!(
                envelope.response.into_texts(),
                previous,
                "the multi-get reading differs for {payload}"
            );
        }
    }

    /// A write still reads its status, and nothing else.
    ///
    /// The payload is stepped over rather than built, so the thing that says the write happened
    /// has to survive that: an ok status, a failed one with its message, and an answer with no
    /// status at all, which the Value path also treated as not ok.
    #[test]
    fn a_write_still_reads_its_status() {
        let cases: Vec<(serde_json::Value, bool, &str)> = vec![
            (
                serde_json::json!({"status": {"ok": true}, "response": {"anything": [1, 2, 3]}}),
                true,
                "",
            ),
            (
                serde_json::json!({"status": {"ok": false, "message": "refused"},
                                   "response": {}}),
                false,
                "refused",
            ),
            (serde_json::json!({"response": {}}), false, ""),
            (serde_json::json!({}), false, ""),
            // A payload the client never looks at, of every shape, must not upset the parse.
            (
                serde_json::json!({"status": {"ok": true},
                                   "response": [1, "two", null, {"deep": {"deeper": [true]}}]}),
                true,
                "",
            ),
            (
                serde_json::json!({"status": {"ok": true}, "response": null}),
                true,
                "",
            ),
        ];
        for (payload, expect_ok, expect_message) in cases {
            let wire = serde_json::to_vec(&payload).expect("renders");
            let envelope: crate::proxy_transport::ServiceEnvelope<IgnoredPayload> =
                serde_json::from_slice(&wire).expect("a write answer parses: {payload}");
            assert_eq!(envelope.status.ok, expect_ok, "ok differs for {payload}");
            assert_eq!(
                envelope.status.message, expect_message,
                "message differs for {payload}"
            );
        }
    }

    /// A failed status is still an error carrying its message.
    #[test]
    fn a_failed_status_is_still_an_error() {
        let wire = serde_json::to_vec(&serde_json::json!({
            "status": {"ok": false, "message": "it went wrong"},
            "response": {"entries": []}
        }))
        .expect("renders");
        let envelope: crate::proxy_transport::ServiceEnvelope<HashEntriesPayload> =
            serde_json::from_slice(&wire).expect("parses");
        assert!(!envelope.status.ok);
        assert_eq!(envelope.status.message, "it went wrong");

        // An answer with no status at all defaults to not-ok, as the Value path treated it.
        let wire =
            serde_json::to_vec(&serde_json::json!({"response": {"entries": []}})).expect("renders");
        let envelope: crate::proxy_transport::ServiceEnvelope<HashEntriesPayload> =
            serde_json::from_slice(&wire).expect("parses");
        assert!(!envelope.status.ok, "a missing status is not ok");
    }

    /// A byte array decodes to the string it always decoded to.
    ///
    /// The decoder stopped cloning the array and now hands its buffer to the string, so the
    /// interesting cases are the ones where the bytes are NOT a clean UTF-8 string: the lossy
    /// path has to still replace exactly what it replaced.
    #[test]
    fn a_byte_array_decodes_to_what_it_did() {
        let cases = vec![
            serde_json::json!([]),
            serde_json::json!([104, 105]),
            serde_json::json!([0]),
            // Invalid UTF-8: a lone continuation byte, and a truncated sequence.
            serde_json::json!([0x80]),
            serde_json::json!([0xE2, 0x82]),
            // Valid multi-byte UTF-8, so the no-copy path must not corrupt it.
            serde_json::json!([0xE2, 0x9C, 0x93]),
            // Values outside a byte, and non-numbers, which both truncated to 0 before.
            serde_json::json!([300, 1000000]),
            serde_json::json!(["x", null, true]),
            // Not an array at all.
            serde_json::json!({}),
            serde_json::json!(null),
            serde_json::json!("text"),
        ];
        for case in cases {
            assert_eq!(
                json_byte_array_to_string(case.clone()),
                previous::json_byte_array_to_string(case.clone()),
                "a byte array decoded differently: {case}"
            );
        }
    }

    /// Hash entries decode to the same pairs, in the same order.
    #[test]
    fn the_hash_entries_decode_to_what_they_did() {
        let cases = vec![
            serde_json::json!({}),
            serde_json::json!({"entries": []}),
            serde_json::json!({"entries": [["a", [104, 105]]]}),
            // Order must survive.
            serde_json::json!({"entries": [["b", [50]], ["a", [49]], ["c", [51]]]}),
            // Shapes the old filter_map dropped: short entry, non-array entry, non-string field.
            serde_json::json!({"entries": [["a"]]}),
            serde_json::json!({"entries": ["not an array"]}),
            serde_json::json!({"entries": [[7, [49]]]}),
            serde_json::json!({"entries": [[null, [49]], ["ok", [50]]]}),
            // A value that is not an array decodes to the empty string, as before.
            serde_json::json!({"entries": [["a", "not an array"]]}),
            // entries present but not an array.
            serde_json::json!({"entries": {}}),
            serde_json::json!({"entries": null}),
        ];
        for case in cases {
            assert_eq!(
                response_hash_entries_to_strings(case.clone()),
                previous::response_hash_entries_to_strings(case.clone()),
                "hash entries decoded differently: {case}"
            );
        }
    }
}

#[cfg(all(test, feature = "proxy"))]
mod response_decode_cost {
    use super::*;
    use crate::alloc_count::measure;

    fn byte_array(len: usize) -> serde_json::Value {
        serde_json::json!((0..len).map(|i| (i % 251) as u8).collect::<Vec<u8>>())
    }

    fn hash_response(entries: usize, value_len: usize) -> serde_json::Value {
        serde_json::json!({
            "entries": (0..entries)
                .map(|i| serde_json::json!([format!("field{i}"), byte_array(value_len)]))
                .collect::<Vec<_>>()
        })
    }

    fn points_response(points: usize) -> serde_json::Value {
        serde_json::json!({
            "points": (0..points)
                .map(|i| serde_json::json!({"timestamp_ms": 1_700_000_000_000u64 + i as u64,
                                            "value": i as f64}))
                .collect::<Vec<_>>()
        })
    }

    /// What decoding one response costs, by step.
    ///
    /// Ignored: it prints a measurement rather than asserting one. Counters are process-wide, so
    /// nothing here starts a thread.
    #[test]
    #[ignore]
    fn what_decoding_a_response_costs() {
        println!("    {:<44} {:>8} {:>10}", "step", "allocs", "bytes");

        // The scalar answers: what the whole-tree walk cost against decoding straight into the
        // number or the member list the call actually returns.
        let scalar = br#"{"status":{"ok":true,"code":0,"message":""},"response":{"value":42}}"#;
        let _warm: serde_json::Value = serde_json::from_slice(scalar).unwrap();
        let _warm2: crate::proxy_transport::ServiceEnvelope<UnsignedValuePayload> =
            serde_json::from_slice(scalar).unwrap();
        let (a, b) = measure(|| {
            let parsed: serde_json::Value = serde_json::from_slice(scalar).unwrap();
            parsed
                .get("response")
                .and_then(|response| response.get("value"))
                .and_then(|value| value.as_u64())
                .unwrap_or_default()
        });
        println!(
            "    {:<44} {a:>8} {b:>10}",
            "a scalar answer, through the whole tree"
        );
        let (a, b) = measure(|| {
            let parsed: crate::proxy_transport::ServiceEnvelope<UnsignedValuePayload> =
                serde_json::from_slice(scalar).unwrap();
            parsed.response.value.0.unwrap_or_default()
        });
        println!(
            "    {:<44} {a:>8} {b:>10}",
            "a scalar answer, decoded straight out"
        );

        // And what that costs in TIME, which is the question allocation only half answers.
        fn nanos_each(iterations: u32, mut body: impl FnMut()) -> f64 {
            let start = std::time::Instant::now();
            for _ in 0..iterations {
                body();
            }
            start.elapsed().as_nanos() as f64 / f64::from(iterations)
        }
        const ROUNDS: u32 = 20_000;
        let tree_ns = nanos_each(ROUNDS, || {
            let parsed: serde_json::Value = serde_json::from_slice(scalar).unwrap();
            std::hint::black_box(
                parsed
                    .get("response")
                    .and_then(|response| response.get("value"))
                    .and_then(|value| value.as_u64())
                    .unwrap_or_default(),
            );
        });
        let typed_ns = nanos_each(ROUNDS, || {
            let parsed: crate::proxy_transport::ServiceEnvelope<UnsignedValuePayload> =
                serde_json::from_slice(scalar).unwrap();
            std::hint::black_box(parsed.response.value.0.unwrap_or_default());
        });
        println!(
            "    {:<44} {tree_ns:>8.0} {typed_ns:>10.0}  ({:.2}x faster)",
            "a scalar answer, ns each: tree vs typed",
            if typed_ns > 0.0 {
                tree_ns / typed_ns
            } else {
                0.0
            }
        );

        let members = serde_json::json!({
            "response": {"members": (0..64).map(|i| byte_array(8 + i % 8)).collect::<Vec<_>>()}
        });
        let wire = serde_json::to_vec(&members).unwrap();
        let (a, b) = measure(|| {
            let parsed: serde_json::Value = serde_json::from_slice(&wire).unwrap();
            parsed
                .get("response")
                .and_then(|response| response.get("members"))
                .and_then(|value| value.as_array())
                .cloned()
                .unwrap_or_default()
                .into_iter()
                .map(|member| {
                    let bytes = member
                        .as_array()
                        .cloned()
                        .unwrap_or_default()
                        .into_iter()
                        .map(|item| item.as_u64().unwrap_or_default() as u8)
                        .collect::<Vec<_>>();
                    String::from_utf8_lossy(&bytes).into_owned()
                })
                .collect::<Vec<_>>()
        });
        println!(
            "    {:<44} {a:>8} {b:>10}",
            "64 members, through the whole tree"
        );
        let (a, b) = measure(|| {
            let parsed: crate::proxy_transport::ServiceEnvelope<MembersPayload> =
                serde_json::from_slice(&wire).unwrap();
            parsed
                .response
                .members
                .0
                .into_iter()
                .map(|member| member.0)
                .collect::<Vec<_>>()
        });
        println!(
            "    {:<44} {a:>8} {b:>10}",
            "64 members, decoded straight out"
        );

        // Every owned value a step consumes is built OUTSIDE the measured region. Building it
        // costs more than the step does, so measuring it too hides most of the difference.
        for len in [64usize, 1024] {
            let value = byte_array(len);
            let (a, b) = measure(|| json_byte_array_to_string(value));
            println!(
                "    {:<44} {a:>8} {b:>10}",
                format!("byte array -> String, {len} B")
            );
        }

        for entries in [1usize, 8, 64] {
            let response = hash_response(entries, 64);
            let (a, b) = measure(|| response_hash_entries_to_strings(response));
            println!(
                "    {:<44} {a:>8} {b:>10}",
                format!("hash entries -> Vec, {entries} fields")
            );
        }

        for points in [1usize, 64] {
            let response = points_response(points);
            let (a, b) = measure(|| response_feature_points(response));
            println!(
                "    {:<44} {a:>8} {b:>10}",
                format!("feature points, {points}")
            );
        }

        // The whole journey from wire bytes to pairs, both ways.
        for fields in [1usize, 8, 64] {
            let wire = serde_json::to_vec(&serde_json::json!({
                "status": {"ok": true},
                "response": hash_response(fields, 64)
            }))
            .expect("renders");

            let (a, b) = measure(|| {
                let mut parsed: serde_json::Value = serde_json::from_slice(&wire).expect("parses");
                let response =
                    take_member(&mut parsed, "response").unwrap_or_else(|| serde_json::json!({}));
                response_hash_entries_to_strings(response)
            });
            println!(
                "    {:<44} {a:>8} {b:>10}",
                format!("wire -> pairs via Value, {fields} fields")
            );

            let (a, b) = measure(|| {
                let envelope: crate::proxy_transport::ServiceEnvelope<HashEntriesPayload> =
                    serde_json::from_slice(&wire).expect("parses");
                envelope.response.into_pairs()
            });
            println!(
                "    {:<44} {a:>8} {b:>10}",
                format!("wire -> pairs typed, {fields} fields")
            );
        }

        // A write's answer, which nothing reads beyond its status.
        {
            let wire = serde_json::to_vec(&serde_json::json!({
                "status": {"ok": true, "code": "ok", "message": ""},
                "response": {"applied": true, "version": 7, "key": "a-key"}
            }))
            .expect("renders");
            let (a, b) = measure(|| {
                let mut parsed: serde_json::Value = serde_json::from_slice(&wire).expect("parses");
                take_member(&mut parsed, "response")
            });
            println!("    {:<44} {a:>8} {b:>10}", "a write answer, as a Value");
            let (a, b) = measure(|| {
                let envelope: crate::proxy_transport::ServiceEnvelope<IgnoredPayload> =
                    serde_json::from_slice(&wire).expect("parses");
                envelope.status.ok
            });
            println!("    {:<44} {a:>8} {b:>10}", "a write answer, status only");
        }

        // Assembling the body: the Value the client used to build, against what it sends now.
        {
            let extras = [
                ("field", serde_json::json!("a-field-name")),
                ("value", serde_json::json!([1u8, 2, 3, 4, 5, 6, 7, 8])),
                ("ttl_s", serde_json::json!(3600u64)),
            ];
            let (a, b) = measure(|| {
                let mut body = serde_json::json!({
                    "namespace": "a-namespace",
                    "table_name": "a-table",
                    "key": "a-key",
                });
                let object = body.as_object_mut().expect("object body");
                for (name, value) in &extras {
                    object.insert((*name).to_string(), value.clone());
                }
                serde_json::to_string(&body).expect("renders")
            });
            println!(
                "    {:<44} {a:>8} {b:>10}",
                "body as a Value, then rendered"
            );

            let client = crate::ProxyClient::connect(crate::ProxyOptions::new(
                "http://127.0.0.1:1/gateway",
                "a-namespace",
                "a-table",
            ));
            let (a, b) = measure(|| {
                serde_json::to_string(&client.proxy_service_body("a-key", extras.clone()))
                    .expect("renders")
            });
            println!("    {:<44} {a:>8} {b:>10}", "body serialised straight out");
        }

        // Preparing a request, before any payload is touched. The first two now happen ONCE at
        // connect; they are measured here because they used to happen on every request, and the
        // third is what a request still pays.
        {
            let endpoint = "http://10.0.0.7:8080/gateway";
            let key = "an-api-key-of-ordinary-length";
            let (a, b) = measure(|| parse_http_endpoint(endpoint));
            println!(
                "    {:<44} {a:>8} {b:>10}",
                "endpoint parse (now once, at connect)"
            );
            let (a, b) = measure(|| format!("Bearer {key}"));
            println!(
                "    {:<44} {a:>8} {b:>10}",
                "Authorization (now once, at connect)"
            );

            let (host, port, base) = parse_http_endpoint(endpoint).expect("parses");
            let path = "/ProxyService/HGet";
            let (a, b) = measure(|| format!("http://{host}:{port}{base}{path}"));
            println!(
                "    {:<44} {a:>8} {b:>10}",
                "request URI, as it was formatted"
            );

            let prefix = format!("http://{host}:{port}{base}");
            let (a, b) = measure(|| {
                let mut uri = String::with_capacity(prefix.len() + path.len());
                uri.push_str(&prefix);
                uri.push_str(path);
                uri
            });
            println!(
                "    {:<44} {a:>8} {b:>10}",
                "request URI, as it is built now"
            );
        }

        // The step EVERY call goes through: lift one member out of an owned response envelope.
        for fields in [1usize, 64] {
            let envelope = serde_json::json!({ "status": {"ok": true},
                                              "response": hash_response(fields, 64) });

            let by_clone = envelope.clone();
            let (a, b) = measure(|| {
                by_clone
                    .get("response")
                    .cloned()
                    .unwrap_or_else(|| serde_json::json!({}))
            });
            println!(
                "    {:<44} {a:>8} {b:>10}",
                format!("lift member by CLONE, {fields} fields")
            );

            let mut by_take = envelope.clone();
            let (a, b) = measure(|| {
                take_member(&mut by_take, "response").unwrap_or_else(|| serde_json::json!({}))
            });
            println!(
                "    {:<44} {a:>8} {b:>10}",
                format!("lift member by TAKE, {fields} fields")
            );
        }
    }
}

/// The scalar answers decode to exactly what the `Value` walk answered, shape for shape.
///
/// Each case states the old expression and the new one and asserts they agree, because the two
/// disagree easily: `as_u64` and `as_i64` differ on a negative, a plain `u64` field would refuse a
/// present-but-negative number outright instead of answering 0, and the control-state fallback is
/// on the KEY being present rather than on the number being readable.
#[cfg(all(test, feature = "proxy"))]
mod scalar_answer_equivalence {
    use super::*;

    fn unsigned(wire: &str) -> (u64, u64) {
        let value: serde_json::Value = serde_json::from_str(wire).unwrap();
        let old = value
            .get("value")
            .and_then(|value| value.as_u64())
            .unwrap_or_default();
        let typed: UnsignedValuePayload = serde_json::from_str(wire).unwrap();
        (old, typed.value.0.unwrap_or_default())
    }

    fn signed(wire: &str) -> (i64, i64) {
        let value: serde_json::Value = serde_json::from_str(wire).unwrap();
        let old = value
            .get("value")
            .and_then(|value| value.as_i64())
            .unwrap_or_default();
        let typed: SignedValuePayload = serde_json::from_str(wire).unwrap();
        (old, typed.value.0.unwrap_or_default())
    }

    #[test]
    fn an_unsigned_answer_reads_what_as_u64_read() {
        for wire in [
            r#"{"value":42}"#,
            r#"{"value":0}"#,
            r#"{"value":18446744073709551615}"#,
            // `as_u64` refuses each of these, so the call answered 0; a derived `u64` field would
            // instead fail the parse on the negative and on the string.
            r#"{"value":-1}"#,
            r#"{"value":1.5}"#,
            r#"{"value":"7"}"#,
            r#"{"value":null}"#,
            r#"{"value":[1,2]}"#,
            r#"{"value":{"a":1}}"#,
            r#"{}"#,
            r#"{"other":1}"#,
        ] {
            let (old, new) = unsigned(wire);
            assert_eq!(old, new, "{wire}");
        }
    }

    #[test]
    fn a_signed_answer_reads_what_as_i64_read_including_negatives() {
        for wire in [
            r#"{"value":42}"#,
            r#"{"value":-1}"#,
            r#"{"value":-9223372036854775808}"#,
            // Past `i64`, `as_i64` answers None and the call answered 0.
            r#"{"value":18446744073709551615}"#,
            r#"{"value":1.5}"#,
            r#"{"value":"7"}"#,
            r#"{"value":null}"#,
            r#"{}"#,
        ] {
            let (old, new) = signed(wire);
            assert_eq!(old, new, "{wire}");
        }
    }

    #[test]
    fn a_negative_still_counts_as_existing() {
        // `exists` tests `!= 0`, so -1 was true before and must stay true. Reading it through the
        // unsigned payload would answer 0 and flip it to false, which is why the two types differ.
        let (old, new) = signed(r#"{"value":-1}"#);
        assert_eq!((old != 0, new != 0), (true, true));
        assert_eq!(
            unsigned(r#"{"value":-1}"#).1,
            0,
            "the unsigned reading differs on purpose"
        );
    }

    #[test]
    fn a_control_state_count_falls_back_on_presence_not_on_readability() {
        let read = |wire: &str| -> (i64, i64) {
            let value: serde_json::Value = serde_json::from_str(wire).unwrap();
            let old = value
                .get("value")
                .or_else(|| value.get("count"))
                .and_then(|value| value.as_i64())
                .unwrap_or_default();
            let typed: CountValuePayload = serde_json::from_str(wire).unwrap();
            (old, typed.count_or_value())
        };
        for wire in [
            r#"{"value":5}"#,
            r#"{"count":7}"#,
            r#"{"value":5,"count":7}"#,
            // `value` is present but unreadable: the key was there, so `count` was NOT consulted
            // and the answer was 0. This is the case a plain `value.or(count)` would get wrong.
            r#"{"value":null,"count":7}"#,
            r#"{"value":"x","count":7}"#,
            r#"{"value":[],"count":7}"#,
            r#"{}"#,
        ] {
            let (old, new) = read(wire);
            assert_eq!(old, new, "{wire}");
        }
    }

    #[test]
    fn members_decode_to_the_strings_the_byte_walk_produced() {
        let wire = r#"{"members":[[104,105],[],[226,130,172]]}"#;
        let value: serde_json::Value = serde_json::from_str(wire).unwrap();
        let old: Vec<String> = value
            .get("members")
            .and_then(|value| value.as_array())
            .cloned()
            .unwrap_or_default()
            .into_iter()
            .map(|member| {
                let bytes = member
                    .as_array()
                    .cloned()
                    .unwrap_or_default()
                    .into_iter()
                    .map(|item| item.as_u64().unwrap_or_default() as u8)
                    .collect::<Vec<_>>();
                String::from_utf8_lossy(&bytes).into_owned()
            })
            .collect();
        let typed: MembersPayload = serde_json::from_str(wire).unwrap();
        let new: Vec<String> = typed.members.0.into_iter().map(|member| member.0).collect();
        assert_eq!(old, new);
        assert_eq!(
            new,
            vec!["hi".to_string(), String::new(), "\u{20ac}".to_string()]
        );
    }

    #[test]
    fn a_members_answer_that_is_not_a_list_is_still_empty() {
        for wire in [
            r#"{"members":null}"#,
            r#"{"members":{}}"#,
            r#"{"members":7}"#,
            r#"{}"#,
        ] {
            let typed: MembersPayload = serde_json::from_str(wire).unwrap();
            assert!(typed.members.0.is_empty(), "{wire}");
        }
    }
}
