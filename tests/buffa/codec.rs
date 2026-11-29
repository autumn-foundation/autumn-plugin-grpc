//! A tonic codec for buffa messages. The README shows this file.
//!
//! The stubs in `generated/autumn.echo.v1.Echo.rs` name it as
//! `crate::codec::BuffaCodec` (see `tests/codegen.rs`).

use std::marker::PhantomData;

use buffa::Message;
use tonic::Status;
use tonic::codec::{Codec, DecodeBuf, Decoder, EncodeBuf, Encoder};

/// Encodes `T` and decodes `U` with buffa.
pub struct BuffaCodec<T, U>(PhantomData<fn(T) -> U>);

impl<T, U> Default for BuffaCodec<T, U> {
    fn default() -> Self {
        Self(PhantomData)
    }
}

impl<T, U> Codec for BuffaCodec<T, U>
where
    T: Message + Send + 'static,
    U: Message + Send + 'static,
{
    type Encode = T;
    type Decode = U;
    type Encoder = BuffaEncoder<T>;
    type Decoder = BuffaDecoder<U>;

    fn encoder(&mut self) -> Self::Encoder {
        BuffaEncoder(PhantomData)
    }

    fn decoder(&mut self) -> Self::Decoder {
        BuffaDecoder(PhantomData)
    }
}

/// Writes one buffa message into a gRPC frame.
pub struct BuffaEncoder<T>(PhantomData<fn(T)>);

impl<T: Message> Encoder for BuffaEncoder<T> {
    type Item = T;
    type Error = Status;

    fn encode(&mut self, item: T, dst: &mut EncodeBuf<'_>) -> Result<(), Status> {
        item.try_encode(dst)
            .map_err(|e| Status::internal(e.to_string()))
    }
}

/// Reads one buffa message from a gRPC frame.
pub struct BuffaDecoder<U>(PhantomData<fn() -> U>);

impl<U: Message> Decoder for BuffaDecoder<U> {
    type Item = U;
    type Error = Status;

    fn decode(&mut self, src: &mut DecodeBuf<'_>) -> Result<Option<U>, Status> {
        // Like tonic's prost codec: a bad message is INTERNAL.
        U::decode(src)
            .map(Some)
            .map_err(|e| Status::internal(e.to_string()))
    }
}
