// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use std::any::TypeId;
use std::marker::PhantomData;

use prost::Message;
use tonic::codec::{Codec, EncodeBuf, Encoder, ProstCodec};
use tonic::Status;

use super::v1::{BatchExecuteResponse, RetainedStringBatchResponse};

pub(crate) struct BatchResponseCodec<T, U>(ProstCodec<T, U>);

impl<T, U> Default for BatchResponseCodec<T, U> {
    fn default() -> Self {
        Self(ProstCodec::default())
    }
}

impl<T: Message + 'static, U: Message + Default + 'static> Codec for BatchResponseCodec<T, U> {
    type Encode = T;
    type Decode = U;
    type Encoder = BatchResponseEncoder<T>;
    type Decoder = <ProstCodec<T, U> as Codec>::Decoder;

    fn encoder(&mut self) -> Self::Encoder {
        BatchResponseEncoder(PhantomData)
    }

    fn decoder(&mut self) -> Self::Decoder {
        self.0.decoder()
    }
}

pub(crate) struct BatchResponseEncoder<T>(PhantomData<T>);

impl<T: Message + 'static> Encoder for BatchResponseEncoder<T> {
    type Item = T;
    type Error = Status;

    fn encode(&mut self, item: T, buf: &mut EncodeBuf<'_>) -> Result<(), Status> {
        if TypeId::of::<T>() == TypeId::of::<BatchExecuteResponse>()
            || TypeId::of::<T>() == TypeId::of::<RetainedStringBatchResponse>()
        {
            // Large batches carry several values. Reserve once so appending each value
            // cannot grow the frame and relocate the bytes already encoded.
            buf.reserve(item.encoded_len());
            item.encode_raw(buf);
        } else {
            item.encode(buf)
                .map_err(|error| Status::internal(error.to_string()))?;
        }
        Ok(())
    }
}
