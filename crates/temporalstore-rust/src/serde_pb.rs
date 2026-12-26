// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! The serde data model, written in the protobuf wire format.
//!
//! A value is one wire field. The field number says what kind of value it is, so a document can be
//! read without a schema and a type that grows a field needs no second definition to keep in step:
//!
//! ```text
//! field  wire type          meaning
//!   1    varint             unsigned integer
//!   2    varint             negative integer, stored as its bitwise complement
//!   3    fixed64            f64
//!   4    fixed32            f32
//!   5    varint             bool
//!   6    length-delimited   string (UTF-8)
//!   7    length-delimited   bytes
//!   8    varint (always 0)  nil: `None`, unit
//!  10    group              sequence: the values follow one after another until the end tag
//!  11    group              map: key, value, key, value ... until the end tag
//! ```
//!
//! A struct is a map whose keys are its field names, a unit enum variant is its name as a string,
//! and every other enum variant is a one-entry map from the variant name to its content. `Some(x)`
//! is `x`, so `Some(None)` reads back as `None`; no type in the shard index nests options.
//!
//! Sequences and maps are groups rather than length-delimited messages so that a document streams
//! out as it is produced. A length prefix needs the size of everything inside it first, which
//! would hold the whole image in memory before its first byte could be written; the image is
//! written through a compressor precisely so that it never is. A group needs no size.
//!
//! The reader accepts only what the writer produces: an unknown field number, a truncated value,
//! an unterminated group, bytes after the document or nesting deeper than [`MAX_DEPTH`] is an
//! error, and so is a MessagePack document, whose first byte is none of the tags above.

use std::fmt;
use std::io::Write;

use serde::de::{self, DeserializeSeed, EnumAccess, MapAccess, SeqAccess, VariantAccess, Visitor};
use serde::ser::{self, Serialize};

const TAG_UINT: u8 = 1 << 3;
const TAG_NEG: u8 = 2 << 3;
const TAG_F64: u8 = (3 << 3) | 1;
const TAG_F32: u8 = (4 << 3) | 5;
const TAG_BOOL: u8 = 5 << 3;
const TAG_STR: u8 = (6 << 3) | 2;
const TAG_BYTES: u8 = (7 << 3) | 2;
const TAG_NIL: u8 = 8 << 3;
const TAG_SEQ: u8 = (10 << 3) | 3;
const END_SEQ: u8 = (10 << 3) | 4;
const TAG_MAP: u8 = (11 << 3) | 3;
const END_MAP: u8 = (11 << 3) | 4;

/// How deeply values may nest. The shard index nests under ten levels; this only stops a hostile
/// or damaged document from exhausting the stack.
pub(crate) const MAX_DEPTH: usize = 128;

#[derive(Debug)]
pub(crate) struct Error(String);

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for Error {}

impl ser::Error for Error {
    fn custom<T: fmt::Display>(message: T) -> Self {
        Self(message.to_string())
    }
}

impl de::Error for Error {
    fn custom<T: fmt::Display>(message: T) -> Self {
        Self(message.to_string())
    }
}

impl From<std::io::Error> for Error {
    fn from(error: std::io::Error) -> Self {
        Self(error.to_string())
    }
}

/// Write `value` to `writer` as one document.
pub(crate) fn to_writer<W: Write, T: Serialize + ?Sized>(writer: W, value: &T) -> Result<(), Error> {
    value.serialize(&mut Serializer { out: writer })
}

pub(crate) fn to_vec<T: Serialize + ?Sized>(value: &T) -> Result<Vec<u8>, Error> {
    let mut bytes = Vec::new();
    to_writer(&mut bytes, value)?;
    Ok(bytes)
}

/// Read one document, which must be all of `bytes`.
pub(crate) fn from_slice<'de, T: de::Deserialize<'de>>(bytes: &'de [u8]) -> Result<T, Error> {
    let mut reader = Deserializer { input: bytes, depth: 0 };
    let value = T::deserialize(&mut reader)?;
    if !reader.input.is_empty() {
        return Err(Error(format!(
            "{} bytes follow the end of the document",
            reader.input.len()
        )));
    }
    Ok(value)
}

// --------------------------------------------------------------------------------------- writing

struct Serializer<W> {
    out: W,
}

impl<W: Write> Serializer<W> {
    fn varint(&mut self, mut value: u64) -> Result<(), Error> {
        let mut buffer = [0u8; 10];
        let mut length = 0;
        loop {
            let byte = (value & 0x7f) as u8;
            value >>= 7;
            if value == 0 {
                buffer[length] = byte;
                length += 1;
                break;
            }
            buffer[length] = byte | 0x80;
            length += 1;
        }
        self.out.write_all(&buffer[..length])?;
        Ok(())
    }

    fn unsigned(&mut self, value: u64) -> Result<(), Error> {
        self.out.write_all(&[TAG_UINT])?;
        self.varint(value)
    }

    fn signed(&mut self, value: i64) -> Result<(), Error> {
        if value >= 0 {
            return self.unsigned(value as u64);
        }
        self.out.write_all(&[TAG_NEG])?;
        self.varint(!value as u64)
    }

    fn text(&mut self, value: &str) -> Result<(), Error> {
        self.out.write_all(&[TAG_STR])?;
        self.varint(value.len() as u64)?;
        self.out.write_all(value.as_bytes())?;
        Ok(())
    }

    fn nil(&mut self) -> Result<(), Error> {
        self.out.write_all(&[TAG_NIL, 0])?;
        Ok(())
    }
}

/// An open sequence or map. `end` is the end tag, or two when a variant wraps the container.
struct Compound<'a, W> {
    ser: &'a mut Serializer<W>,
    end: &'static [u8],
}

impl<W: Write> Compound<'_, W> {
    fn close(self) -> Result<(), Error> {
        self.ser.out.write_all(self.end)?;
        Ok(())
    }
}

impl<'a, W: Write> ser::Serializer for &'a mut Serializer<W> {
    type Ok = ();
    type Error = Error;
    type SerializeSeq = Compound<'a, W>;
    type SerializeTuple = Compound<'a, W>;
    type SerializeTupleStruct = Compound<'a, W>;
    type SerializeTupleVariant = Compound<'a, W>;
    type SerializeMap = Compound<'a, W>;
    type SerializeStruct = Compound<'a, W>;
    type SerializeStructVariant = Compound<'a, W>;

    fn is_human_readable(&self) -> bool {
        false
    }

    fn serialize_bool(self, v: bool) -> Result<(), Error> {
        self.out.write_all(&[TAG_BOOL, v as u8])?;
        Ok(())
    }
    fn serialize_i8(self, v: i8) -> Result<(), Error> {
        self.signed(v.into())
    }
    fn serialize_i16(self, v: i16) -> Result<(), Error> {
        self.signed(v.into())
    }
    fn serialize_i32(self, v: i32) -> Result<(), Error> {
        self.signed(v.into())
    }
    fn serialize_i64(self, v: i64) -> Result<(), Error> {
        self.signed(v)
    }
    fn serialize_u8(self, v: u8) -> Result<(), Error> {
        self.unsigned(v.into())
    }
    fn serialize_u16(self, v: u16) -> Result<(), Error> {
        self.unsigned(v.into())
    }
    fn serialize_u32(self, v: u32) -> Result<(), Error> {
        self.unsigned(v.into())
    }
    fn serialize_u64(self, v: u64) -> Result<(), Error> {
        self.unsigned(v)
    }
    fn serialize_f32(self, v: f32) -> Result<(), Error> {
        self.out.write_all(&[TAG_F32])?;
        self.out.write_all(&v.to_le_bytes())?;
        Ok(())
    }
    fn serialize_f64(self, v: f64) -> Result<(), Error> {
        self.out.write_all(&[TAG_F64])?;
        self.out.write_all(&v.to_le_bytes())?;
        Ok(())
    }
    fn serialize_char(self, v: char) -> Result<(), Error> {
        let mut buffer = [0u8; 4];
        self.text(v.encode_utf8(&mut buffer))
    }
    fn serialize_str(self, v: &str) -> Result<(), Error> {
        self.text(v)
    }
    fn serialize_bytes(self, v: &[u8]) -> Result<(), Error> {
        self.out.write_all(&[TAG_BYTES])?;
        self.varint(v.len() as u64)?;
        self.out.write_all(v)?;
        Ok(())
    }
    fn serialize_none(self) -> Result<(), Error> {
        self.nil()
    }
    fn serialize_some<T: Serialize + ?Sized>(self, value: &T) -> Result<(), Error> {
        value.serialize(self)
    }
    fn serialize_unit(self) -> Result<(), Error> {
        self.nil()
    }
    fn serialize_unit_struct(self, _name: &'static str) -> Result<(), Error> {
        self.nil()
    }
    fn serialize_unit_variant(
        self,
        _name: &'static str,
        _index: u32,
        variant: &'static str,
    ) -> Result<(), Error> {
        self.text(variant)
    }
    fn serialize_newtype_struct<T: Serialize + ?Sized>(
        self,
        _name: &'static str,
        value: &T,
    ) -> Result<(), Error> {
        value.serialize(self)
    }
    fn serialize_newtype_variant<T: Serialize + ?Sized>(
        self,
        _name: &'static str,
        _index: u32,
        variant: &'static str,
        value: &T,
    ) -> Result<(), Error> {
        self.out.write_all(&[TAG_MAP])?;
        self.text(variant)?;
        value.serialize(&mut *self)?;
        self.out.write_all(&[END_MAP])?;
        Ok(())
    }
    fn serialize_seq(self, _len: Option<usize>) -> Result<Compound<'a, W>, Error> {
        self.out.write_all(&[TAG_SEQ])?;
        Ok(Compound { ser: self, end: &[END_SEQ] })
    }
    fn serialize_tuple(self, len: usize) -> Result<Compound<'a, W>, Error> {
        self.serialize_seq(Some(len))
    }
    fn serialize_tuple_struct(
        self,
        _name: &'static str,
        len: usize,
    ) -> Result<Compound<'a, W>, Error> {
        self.serialize_seq(Some(len))
    }
    fn serialize_tuple_variant(
        self,
        _name: &'static str,
        _index: u32,
        variant: &'static str,
        _len: usize,
    ) -> Result<Compound<'a, W>, Error> {
        self.out.write_all(&[TAG_MAP])?;
        self.text(variant)?;
        self.out.write_all(&[TAG_SEQ])?;
        Ok(Compound { ser: self, end: &[END_SEQ, END_MAP] })
    }
    fn serialize_map(self, _len: Option<usize>) -> Result<Compound<'a, W>, Error> {
        self.out.write_all(&[TAG_MAP])?;
        Ok(Compound { ser: self, end: &[END_MAP] })
    }
    fn serialize_struct(self, _name: &'static str, len: usize) -> Result<Compound<'a, W>, Error> {
        self.serialize_map(Some(len))
    }
    fn serialize_struct_variant(
        self,
        _name: &'static str,
        _index: u32,
        variant: &'static str,
        _len: usize,
    ) -> Result<Compound<'a, W>, Error> {
        self.out.write_all(&[TAG_MAP])?;
        self.text(variant)?;
        self.out.write_all(&[TAG_MAP])?;
        Ok(Compound { ser: self, end: &[END_MAP, END_MAP] })
    }
}

impl<W: Write> ser::SerializeSeq for Compound<'_, W> {
    type Ok = ();
    type Error = Error;
    fn serialize_element<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), Error> {
        value.serialize(&mut *self.ser)
    }
    fn end(self) -> Result<(), Error> {
        self.close()
    }
}

impl<W: Write> ser::SerializeTuple for Compound<'_, W> {
    type Ok = ();
    type Error = Error;
    fn serialize_element<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), Error> {
        value.serialize(&mut *self.ser)
    }
    fn end(self) -> Result<(), Error> {
        self.close()
    }
}

impl<W: Write> ser::SerializeTupleStruct for Compound<'_, W> {
    type Ok = ();
    type Error = Error;
    fn serialize_field<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), Error> {
        value.serialize(&mut *self.ser)
    }
    fn end(self) -> Result<(), Error> {
        self.close()
    }
}

impl<W: Write> ser::SerializeTupleVariant for Compound<'_, W> {
    type Ok = ();
    type Error = Error;
    fn serialize_field<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), Error> {
        value.serialize(&mut *self.ser)
    }
    fn end(self) -> Result<(), Error> {
        self.close()
    }
}

impl<W: Write> ser::SerializeMap for Compound<'_, W> {
    type Ok = ();
    type Error = Error;
    fn serialize_key<T: Serialize + ?Sized>(&mut self, key: &T) -> Result<(), Error> {
        key.serialize(&mut *self.ser)
    }
    fn serialize_value<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), Error> {
        value.serialize(&mut *self.ser)
    }
    fn end(self) -> Result<(), Error> {
        self.close()
    }
}

impl<W: Write> ser::SerializeStruct for Compound<'_, W> {
    type Ok = ();
    type Error = Error;
    fn serialize_field<T: Serialize + ?Sized>(
        &mut self,
        key: &'static str,
        value: &T,
    ) -> Result<(), Error> {
        self.ser.text(key)?;
        value.serialize(&mut *self.ser)
    }
    fn end(self) -> Result<(), Error> {
        self.close()
    }
}

impl<W: Write> ser::SerializeStructVariant for Compound<'_, W> {
    type Ok = ();
    type Error = Error;
    fn serialize_field<T: Serialize + ?Sized>(
        &mut self,
        key: &'static str,
        value: &T,
    ) -> Result<(), Error> {
        self.ser.text(key)?;
        value.serialize(&mut *self.ser)
    }
    fn end(self) -> Result<(), Error> {
        self.close()
    }
}

// --------------------------------------------------------------------------------------- reading

struct Deserializer<'de> {
    input: &'de [u8],
    depth: usize,
}

impl<'de> Deserializer<'de> {
    fn peek(&self) -> Option<u8> {
        self.input.first().copied()
    }

    fn byte(&mut self) -> Result<u8, Error> {
        let (&first, rest) = self
            .input
            .split_first()
            .ok_or_else(|| Error("the document ends inside a value".to_string()))?;
        self.input = rest;
        Ok(first)
    }

    fn take(&mut self, count: usize) -> Result<&'de [u8], Error> {
        if self.input.len() < count {
            return Err(Error("the document ends inside a value".to_string()));
        }
        let (head, rest) = self.input.split_at(count);
        self.input = rest;
        Ok(head)
    }

    fn varint(&mut self) -> Result<u64, Error> {
        let mut value = 0u64;
        for shift in (0..70).step_by(7) {
            let byte = self.byte()?;
            if shift == 63 && byte > 1 {
                break;
            }
            value |= u64::from(byte & 0x7f) << shift;
            if byte & 0x80 == 0 {
                return Ok(value);
            }
        }
        Err(Error("a varint is longer than ten bytes".to_string()))
    }

    fn delimited(&mut self) -> Result<&'de [u8], Error> {
        let length = self.varint()?;
        let length = usize::try_from(length)
            .map_err(|_| Error("a length does not fit in memory".to_string()))?;
        self.take(length)
    }

    fn enter(&mut self) -> Result<(), Error> {
        self.depth += 1;
        if self.depth > MAX_DEPTH {
            return Err(Error(format!("values nest deeper than {MAX_DEPTH}")));
        }
        Ok(())
    }

    fn expect(&mut self, tag: u8) -> Result<(), Error> {
        let found = self.byte()?;
        if found != tag {
            return Err(Error(format!("expected tag {tag:#04x}, found {found:#04x}")));
        }
        Ok(())
    }

    /// The end tag of a group the visitor has finished with. A visitor that stops before the end
    /// has met a longer sequence or map than its type holds, which is an error and not a reason
    /// to drop the rest.
    fn finish_group(&mut self, end: u8) -> Result<(), Error> {
        match self.peek() {
            Some(tag) if tag == end => {
                self.input = &self.input[1..];
                self.depth -= 1;
                Ok(())
            }
            Some(_) => Err(Error("a sequence or map holds more than its type does".to_string())),
            None => Err(Error("a group is missing its end tag".to_string())),
        }
    }

    /// Step over the rest of a group nobody reads, then its end tag.
    fn skip_group(&mut self, end: u8) -> Result<(), Error> {
        loop {
            match self.peek() {
                Some(tag) if tag == end => {
                    self.input = &self.input[1..];
                    self.depth -= 1;
                    return Ok(());
                }
                Some(_) => self.skip()?,
                None => return Err(Error("a group is missing its end tag".to_string())),
            }
        }
    }

    /// Step over one value.
    fn skip(&mut self) -> Result<(), Error> {
        match self.byte()? {
            TAG_UINT | TAG_NEG | TAG_BOOL | TAG_NIL => {
                self.varint()?;
            }
            TAG_F64 => {
                self.take(8)?;
            }
            TAG_F32 => {
                self.take(4)?;
            }
            TAG_STR | TAG_BYTES => {
                self.delimited()?;
            }
            TAG_SEQ => {
                self.enter()?;
                self.skip_group(END_SEQ)?;
            }
            TAG_MAP => {
                self.enter()?;
                self.skip_group(END_MAP)?;
            }
            other => return Err(Error(format!("unknown tag {other:#04x}"))),
        }
        Ok(())
    }
}

impl<'de> de::Deserializer<'de> for &mut Deserializer<'de> {
    type Error = Error;

    fn is_human_readable(&self) -> bool {
        false
    }

    fn deserialize_any<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        match self.byte()? {
            TAG_UINT => visitor.visit_u64(self.varint()?),
            TAG_NEG => {
                let complement = self.varint()?;
                if complement > i64::MAX as u64 {
                    return Err(Error("a negative integer is below i64::MIN".to_string()));
                }
                visitor.visit_i64(!(complement as i64))
            }
            TAG_F64 => {
                let bytes: [u8; 8] = self.take(8)?.try_into().expect("eight bytes were taken");
                visitor.visit_f64(f64::from_le_bytes(bytes))
            }
            TAG_F32 => {
                let bytes: [u8; 4] = self.take(4)?.try_into().expect("four bytes were taken");
                visitor.visit_f32(f32::from_le_bytes(bytes))
            }
            TAG_BOOL => match self.varint()? {
                0 => visitor.visit_bool(false),
                1 => visitor.visit_bool(true),
                other => Err(Error(format!("{other} is not a bool"))),
            },
            TAG_STR => {
                let bytes = self.delimited()?;
                let text = std::str::from_utf8(bytes)
                    .map_err(|_| Error("a string is not valid UTF-8".to_string()))?;
                visitor.visit_borrowed_str(text)
            }
            TAG_BYTES => visitor.visit_borrowed_bytes(self.delimited()?),
            TAG_NIL => {
                if self.varint()? != 0 {
                    return Err(Error("a nil carries a payload".to_string()));
                }
                visitor.visit_unit()
            }
            TAG_SEQ => {
                self.enter()?;
                let value = visitor.visit_seq(Group { de: &mut *self, end: END_SEQ })?;
                self.finish_group(END_SEQ)?;
                Ok(value)
            }
            TAG_MAP => {
                self.enter()?;
                let value = visitor.visit_map(Group { de: &mut *self, end: END_MAP })?;
                self.finish_group(END_MAP)?;
                Ok(value)
            }
            other => Err(Error(format!("unknown tag {other:#04x}"))),
        }
    }

    fn deserialize_option<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        if self.peek() == Some(TAG_NIL) {
            self.skip()?;
            visitor.visit_none()
        } else {
            visitor.visit_some(self)
        }
    }

    fn deserialize_newtype_struct<V: Visitor<'de>>(
        self,
        _name: &'static str,
        visitor: V,
    ) -> Result<V::Value, Error> {
        visitor.visit_newtype_struct(self)
    }

    fn deserialize_enum<V: Visitor<'de>>(
        self,
        _name: &'static str,
        _variants: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, Error> {
        match self.peek() {
            Some(TAG_STR) => visitor.visit_enum(UnitVariant { de: self }),
            Some(TAG_MAP) => {
                self.byte()?;
                self.enter()?;
                let value = visitor.visit_enum(WrappedVariant { de: &mut *self })?;
                self.expect(END_MAP)?;
                self.depth -= 1;
                Ok(value)
            }
            _ => Err(Error("an enum is neither a name nor a one-entry map".to_string())),
        }
    }

    fn deserialize_ignored_any<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        self.skip()?;
        visitor.visit_unit()
    }

    serde::forward_to_deserialize_any! {
        bool i8 i16 i32 i64 i128 u8 u16 u32 u64 u128 f32 f64 char str string bytes byte_buf
        unit unit_struct seq tuple tuple_struct map struct identifier
    }
}

/// The values of one open sequence or map.
struct Group<'a, 'de> {
    de: &'a mut Deserializer<'de>,
    end: u8,
}

impl<'de> SeqAccess<'de> for Group<'_, 'de> {
    type Error = Error;
    fn next_element_seed<T: DeserializeSeed<'de>>(
        &mut self,
        seed: T,
    ) -> Result<Option<T::Value>, Error> {
        if self.de.peek() == Some(self.end) {
            return Ok(None);
        }
        seed.deserialize(&mut *self.de).map(Some)
    }
}

impl<'de> MapAccess<'de> for Group<'_, 'de> {
    type Error = Error;
    fn next_key_seed<K: DeserializeSeed<'de>>(
        &mut self,
        seed: K,
    ) -> Result<Option<K::Value>, Error> {
        if self.de.peek() == Some(self.end) {
            return Ok(None);
        }
        seed.deserialize(&mut *self.de).map(Some)
    }
    fn next_value_seed<V: DeserializeSeed<'de>>(&mut self, seed: V) -> Result<V::Value, Error> {
        if self.de.peek() == Some(self.end) {
            return Err(Error("a map key has no value".to_string()));
        }
        seed.deserialize(&mut *self.de)
    }
}

/// A unit variant written as its name.
struct UnitVariant<'a, 'de> {
    de: &'a mut Deserializer<'de>,
}

impl<'de> EnumAccess<'de> for UnitVariant<'_, 'de> {
    type Error = Error;
    type Variant = Self;
    fn variant_seed<V: DeserializeSeed<'de>>(self, seed: V) -> Result<(V::Value, Self), Error> {
        let name = seed.deserialize(&mut *self.de)?;
        Ok((name, self))
    }
}

impl<'de> VariantAccess<'de> for UnitVariant<'_, 'de> {
    type Error = Error;
    fn unit_variant(self) -> Result<(), Error> {
        Ok(())
    }
    fn newtype_variant_seed<T: DeserializeSeed<'de>>(self, _seed: T) -> Result<T::Value, Error> {
        Err(Error("a variant with content was written as a bare name".to_string()))
    }
    fn tuple_variant<V: Visitor<'de>>(self, _len: usize, _visitor: V) -> Result<V::Value, Error> {
        Err(Error("a variant with content was written as a bare name".to_string()))
    }
    fn struct_variant<V: Visitor<'de>>(
        self,
        _fields: &'static [&'static str],
        _visitor: V,
    ) -> Result<V::Value, Error> {
        Err(Error("a variant with content was written as a bare name".to_string()))
    }
}

/// A variant written as a one-entry map: its name, then its content. The map's end tag is read by
/// `deserialize_enum` once the variant has taken its content.
struct WrappedVariant<'a, 'de> {
    de: &'a mut Deserializer<'de>,
}

impl<'de> EnumAccess<'de> for WrappedVariant<'_, 'de> {
    type Error = Error;
    type Variant = Self;
    fn variant_seed<V: DeserializeSeed<'de>>(self, seed: V) -> Result<(V::Value, Self), Error> {
        let name = seed.deserialize(&mut *self.de)?;
        Ok((name, self))
    }
}

impl<'de> VariantAccess<'de> for WrappedVariant<'_, 'de> {
    type Error = Error;
    fn unit_variant(self) -> Result<(), Error> {
        self.de.skip()
    }
    fn newtype_variant_seed<T: DeserializeSeed<'de>>(self, seed: T) -> Result<T::Value, Error> {
        seed.deserialize(&mut *self.de)
    }
    fn tuple_variant<V: Visitor<'de>>(self, _len: usize, visitor: V) -> Result<V::Value, Error> {
        de::Deserializer::deserialize_seq(&mut *self.de, visitor)
    }
    fn struct_variant<V: Visitor<'de>>(
        self,
        _fields: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, Error> {
        de::Deserializer::deserialize_map(&mut *self.de, visitor)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde::{Deserialize, Serialize};
    use std::collections::{BTreeMap, HashMap};
    use std::sync::Arc;

    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    enum Shape {
        Empty,
        Newtype(u64),
        Pair(i32, String),
        Named { id: u64, tag: Option<String> },
    }

    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    struct Inner {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        maybe: Option<u32>,
        #[serde(default)]
        count: u64,
    }

    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    struct Outer {
        text: String,
        shared: Arc<str>,
        raw: Vec<u8>,
        by_number: HashMap<u64, (f64, u64)>,
        ordered: BTreeMap<String, Vec<Inner>>,
        shapes: Vec<Shape>,
        flag: bool,
        small: i8,
        wide: i64,
        float: f32,
        ch: char,
        nothing: (),
    }

    fn sample() -> Outer {
        Outer {
            text: "héllo \u{1F600}".to_string(),
            shared: Arc::from("shared key"),
            raw: vec![0, 1, 2, 253, 254, 255],
            by_number: HashMap::from([(0, (0.5, 7)), (u64::MAX, (-1.25, 0))]),
            ordered: BTreeMap::from([
                ("a".to_string(), vec![Inner { maybe: None, count: 0 }]),
                ("b".to_string(), vec![Inner { maybe: Some(9), count: u64::MAX }, Inner { maybe: Some(0), count: 1 }]),
                ("empty".to_string(), Vec::new()),
            ]),
            shapes: vec![
                Shape::Empty,
                Shape::Newtype(u64::MAX),
                Shape::Pair(-5, "x".to_string()),
                Shape::Named { id: 3, tag: Some("t".to_string()) },
                Shape::Named { id: 4, tag: None },
            ],
            flag: true,
            small: -128,
            wide: i64::MIN,
            float: 0.1,
            ch: 'z',
            nothing: (),
        }
    }

    /// The whole document is well-formed protobuf: every field, group included, is one a stock
    /// protobuf reader steps over, and nothing is left over.
    fn assert_valid_protobuf(bytes: &[u8]) {
        use prost::encoding::{decode_key, skip_field, DecodeContext};
        let mut buffer = bytes;
        let mut fields = 0;
        while !buffer.is_empty() {
            let (tag, wire_type) = decode_key(&mut buffer).expect("a field key");
            skip_field(wire_type, tag, &mut buffer, DecodeContext::default()).expect("a field");
            fields += 1;
        }
        assert!(fields > 0);
    }

    #[test]
    fn a_document_of_every_shape_round_trips_and_is_protobuf() {
        let value = sample();
        let bytes = to_vec(&value).unwrap();
        assert_valid_protobuf(&bytes);
        assert_eq!(from_slice::<Outer>(&bytes).unwrap(), value);
    }

    #[test]
    fn integers_keep_their_sign_and_their_extremes() {
        for value in [0i64, 1, -1, 127, 128, -128, -129, i64::MAX, i64::MIN, i64::MIN + 1] {
            let bytes = to_vec(&value).unwrap();
            assert_eq!(from_slice::<i64>(&bytes).unwrap(), value, "{value}");
        }
        for value in [0u64, 1, 127, 128, u64::MAX, u64::MAX - 1] {
            let bytes = to_vec(&value).unwrap();
            assert_eq!(from_slice::<u64>(&bytes).unwrap(), value, "{value}");
        }
        // A value written unsigned reads into a signed or narrower field when it fits, as the
        // data model allows, and is refused when it does not.
        assert_eq!(from_slice::<i64>(&to_vec(&5u64).unwrap()).unwrap(), 5);
        assert!(from_slice::<u8>(&to_vec(&300u64).unwrap()).is_err());
        assert!(from_slice::<u64>(&to_vec(&-1i64).unwrap()).is_err());
    }

    #[test]
    fn an_absent_optional_field_decodes_to_its_default_and_an_extra_field_is_ignored() {
        #[derive(Serialize)]
        struct Newer {
            count: u64,
            added_later: Vec<u32>,
        }
        let bytes = to_vec(&Newer { count: 4, added_later: vec![1, 2, 3] }).unwrap();
        assert_eq!(from_slice::<Inner>(&bytes).unwrap(), Inner { maybe: None, count: 4 });
        assert_valid_protobuf(&bytes);
    }

    #[test]
    fn a_struct_reads_from_a_sequence_too() {
        // The wire model has one spelling for a struct, but a derive that accepts a sequence
        // still receives one.
        let bytes = to_vec(&(Some(5u32), 6u64)).unwrap();
        assert_eq!(
            from_slice::<Inner>(&bytes).unwrap(),
            Inner { maybe: Some(5), count: 6 }
        );
    }

    #[test]
    fn a_sequence_longer_than_its_type_is_refused_and_a_shorter_one_too() {
        let long = to_vec(&(1u64, 2u64, 3u64)).unwrap();
        assert!(from_slice::<(u64, u64)>(&long).is_err());
        assert!(from_slice::<(u64, u64, u64, u64)>(&long).is_err());
        assert_eq!(from_slice::<(u64, u64, u64)>(&long).unwrap(), (1, 2, 3));
        // An ignored value is skipped whole, however long.
        #[derive(Deserialize)]
        struct OnlyCount {
            #[allow(dead_code)]
            count: u64,
        }
        #[derive(Serialize)]
        struct WithList {
            count: u64,
            list: Vec<u64>,
        }
        let bytes = to_vec(&WithList { count: 1, list: vec![1, 2, 3] }).unwrap();
        assert!(from_slice::<OnlyCount>(&bytes).is_ok());
    }

    #[test]
    fn every_truncation_of_a_document_is_refused() {
        let bytes = to_vec(&sample()).unwrap();
        // DENOMINATOR FIRST: every strict prefix, not a sample of them.
        let mut refused = 0;
        for end in 0..bytes.len() {
            assert!(
                from_slice::<Outer>(&bytes[..end]).is_err(),
                "a prefix of {end} of {} bytes was accepted",
                bytes.len()
            );
            refused += 1;
        }
        assert_eq!(refused, bytes.len());
    }

    #[test]
    fn bytes_after_the_document_and_unknown_tags_are_refused() {
        let mut bytes = to_vec(&1u64).unwrap();
        bytes.push(0);
        assert!(from_slice::<u64>(&bytes).is_err());
        for tag in [0u8, 0x01, 0x18, 0x20, 0x48, 0x50, 0x80, 0xff] {
            assert!(from_slice::<u64>(&[tag, 0]).is_err(), "tag {tag:#04x}");
        }
    }

    #[test]
    fn a_message_pack_document_and_a_json_document_are_refused() {
        // `{"count": 1}` as MessagePack, then as JSON.
        let message_pack = [0x81, 0xa5, b'c', b'o', b'u', b'n', b't', 0x01];
        assert!(from_slice::<Inner>(&message_pack).is_err());
        assert!(from_slice::<Inner>(br#"{"count":1}"#).is_err());
        assert!(from_slice::<Inner>(&[]).is_err());
    }

    #[test]
    fn an_unterminated_group_and_a_key_without_a_value_are_refused() {
        assert!(from_slice::<Vec<u64>>(&[TAG_SEQ, TAG_UINT, 1]).is_err());
        assert!(from_slice::<BTreeMap<u64, u64>>(&[TAG_MAP, TAG_UINT, 1, END_MAP]).is_err());
        assert!(from_slice::<Vec<u64>>(&[TAG_SEQ, END_MAP]).is_err());
    }

    #[test]
    fn nesting_past_the_limit_is_refused_rather_than_overflowing_the_stack() {
        let mut bytes = vec![TAG_SEQ; MAX_DEPTH + 1];
        bytes.extend(std::iter::repeat(END_SEQ).take(MAX_DEPTH + 1));
        assert!(from_slice::<serde::de::IgnoredAny>(&bytes).is_err());
        let mut bytes = vec![TAG_SEQ; MAX_DEPTH];
        bytes.extend(std::iter::repeat(END_SEQ).take(MAX_DEPTH));
        assert!(from_slice::<serde::de::IgnoredAny>(&bytes).is_ok());
    }

    #[test]
    fn a_string_that_is_not_utf8_and_a_varint_that_never_ends_are_refused() {
        assert!(from_slice::<String>(&[TAG_STR, 2, 0xff, 0xfe]).is_err());
        let mut bytes = vec![TAG_UINT];
        bytes.extend([0xff; 11]);
        assert!(from_slice::<u64>(&bytes).is_err());
    }

    #[test]
    fn the_writer_can_stream_into_any_sink() {
        let value = sample();
        let mut chunked = Vec::new();
        to_writer(std::io::BufWriter::with_capacity(7, &mut chunked), &value).unwrap();
        assert_eq!(chunked, to_vec(&value).unwrap());
    }

    #[test]
    fn the_wire_is_not_human_readable() {
        // Types that branch on it (the WAL placement map) must take the binary arm.
        struct Probe(bool);
        impl Serialize for Probe {
            fn serialize<S: ser::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                let readable = serializer.is_human_readable();
                serializer.serialize_bool(readable)
            }
        }
        assert_eq!(to_vec(&Probe(true)).unwrap(), vec![TAG_BOOL, 0]);
    }
}
