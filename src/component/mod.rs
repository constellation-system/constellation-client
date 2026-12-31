// Copyright © 2024-26 The Johns Hopkins Applied Physics Laboratory LLC.
//
// This program is free software: you can redistribute it and/or
// modify it under the terms of the GNU Affero General Public License,
// version 3, as published by the Free Software Foundation.  If you
// would like to purchase a commercial license for this software, please
// contact APL’s Tech Transfer at 240-592-0817 or
// techtransfer@jhuapl.edu.
//
// This program is distributed in the hope that it will be useful, but
// WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the GNU
// Affero General Public License for more details.
//
// You should have received a copy of the GNU Affero General Public
// License along with this program.  If not, see
// <https://www.gnu.org/licenses/>.

//! Standard implementations of embeddable components.
//!
//! Most users should utilize one of the standard implementations
//! provided in this module, which will require implementing one of
//! the traits in [`session`](crate::session).
//!
//! # Standard Implementations
//!
//! Most users will utilize the standard implementations in the
//! submodules of this module:
//!
//! - [`multicast`]: Standard implementations that communicate over a multicast
//!   bus.  This will require implementing
//!   [`MulticastClientSession`](crate::session::MulticastClientSession).
//!
//! - [`unicast`]: Standard implementations that communicate over a multicast
//!   bus.  This will require implementing
//!   [`UnicastClientSession`](crate::session::UnicastClientSession).
//!
//! # Trait API
//!
//! This module provides a trait API for embeddable components, whose
//! behavior can be defined using the simpler
//! [`session`](crate::session) API.  Two kinds of components are provided:
//!
//! - [`multicast`]: Uses a
//!   [`MulticastLargeObjBus`](constellation_component_common::bus::multicast::MulticastLargeObjBus)
//!   to communicate with peers.
//!
//! - [`unicast`]: Uses a
//!   [`UnicastLargeObjBus`](constellation_component_common::bus::unicast::UnicastLargeObjBus)
//!   to communicate with peers.
//!
//! Most users will not implement these directly, but will use one of
//! the standard implementations.
use std::fmt::Debug;
use std::fmt::Display;
use std::hash::Hash;

use constellation_auth::authn::AuthNed;
use constellation_auth::authn::AuthNedDestruct;
use constellation_common::codec::Decoder;
use constellation_common::codec::Encoder;
use constellation_common::config::Create;
use constellation_common::hashid::HashAlgo;
use constellation_common::hashid::HashID;
use constellation_component_common::xact::XactBatch;
use constellation_component_common::xact::XactHashBatch;
use serde::Deserialize;
use serde::Serialize;

pub mod multicast;
#[doc(hidden)]
pub mod test;
pub mod unicast;

/// Type trait for client components that use [`XactBatch`]es.
pub trait ClientComponentTypes {
    /// Type of round IDs.
    type RoundID: Clone + Display + From<u128> + Into<u128> + Send;
    /// Type of message principals.
    type MsgPrin: Clone + Debug + Display + Eq + Hash;
    /// Type of hash algorithms.
    type Hash: Clone
        + Default
        + HashAlgo<HashID = Self::HashID>
        + Create<Config = Self::HashConfig, CreateError = Self::HashCreateError>
        + Send;
    /// Type of configuration objects for
    /// [`Hash`](ClientComponentTypes::Hash).
    type HashConfig: Default + for<'a> Deserialize<'a> + Serialize;
    /// Type of errors that can occur creating a
    /// [`Hash`](ClientComponentTypes::Hash).
    type HashCreateError: Debug + Display;
    /// Type of hash IDs.
    type HashID: Clone + Debug + Display + Eq + Hash + HashID + Send;
    /// Type of seals on requests.
    type Seal: Clone + Display + Send;
    /// Type of request payloads.
    type Payload: Clone + Display + Send;
    /// Type of visible side-effect descriptions.
    type Effect: Clone + Display + Send;
    /// Type of result values.
    type Result: Clone + Display + Send;
    /// Type of errors that requests can cause.
    type Error: Clone + Display + Send;
    /// Type of [`Encoder`]/[`Decoder`]s for
    /// [`Seal`](ClientComponentTypes::Seal)s.
    type SealCodec: Create<
            Config = Self::SealCodecConfig,
            CreateError = Self::SealCodecCreateError
        > + Encoder<Self::Seal>
        + Decoder<Self::Seal>;
    /// Type of configuration objects for
    /// [`SealCodec`](ClientComponentTypes::SealCodec).
    type SealCodecConfig: Clone + Default + for<'a> Deserialize<'a> + Serialize;
    /// Type of errors that can occur creating a
    /// [`SealCodec`](ClientComponentTypes::SealCodec).
    type SealCodecCreateError: Debug + Display;
    /// Type of [`Encoder`]/[`Decoder`]s for
    /// [`Payload`](ClientComponentTypes::Payload)s.
    type PayloadCodec: Create<
            Config = Self::PayloadCodecConfig,
            CreateError = Self::PayloadCodecCreateError
        > + Encoder<Self::Payload>
        + Decoder<Self::Payload>;
    /// Type of configuration objects for
    /// [`PayloadCodec`](ClientComponentTypes::PayloadCodec).
    type PayloadCodecConfig: Clone
        + Default
        + for<'a> Deserialize<'a>
        + Serialize;
    /// Type of errors that can occur creating a
    /// [`PayloadCodec`](ClientComponentTypes::PayloadCodec).
    type PayloadCodecCreateError: Debug + Display;
    /// Type of [`Encoder`]/[`Decoder`]s for
    /// [`Effect`](ClientComponentTypes::Effect)s.
    type EffectCodec: Create<
            Config = Self::EffectCodecConfig,
            CreateError = Self::EffectCodecCreateError
        > + Encoder<Self::Effect>
        + Decoder<Self::Effect>;
    /// Type of configuration objects for
    /// [`EffectCodec`](ClientComponentTypes::EffectCodec).
    type EffectCodecConfig: Clone
        + Default
        + for<'a> Deserialize<'a>
        + Serialize;
    /// Type of errors that can occur creating a
    /// [`EffectCodec`](ClientComponentTypes::EffectCodec).
    type EffectCodecCreateError: Debug + Display;
    /// Type of [`Encoder`]/[`Decoder`]s for
    /// [`Result`](ClientComponentTypes::Result)s.
    type ResultCodec: Create<
            Config = Self::ResultCodecConfig,
            CreateError = Self::ResultCodecCreateError
        > + Encoder<Self::Result>
        + Decoder<Self::Result>;
    /// Type of configuration objects for
    /// [`ResultCodec`](ClientComponentTypes::ResultCodec).
    type ResultCodecConfig: Clone
        + Default
        + for<'a> Deserialize<'a>
        + Serialize;
    /// Type of errors that can occur creating a
    /// [`ResultCodec`](ClientComponentTypes::ResultCodec).
    type ResultCodecCreateError: Debug + Display;
    /// Type of [`Encoder`]/[`Decoder`]s for
    /// [`Error`](ClientComponentTypes::Error)s.
    type ErrorCodec: Create<
            Config = Self::ErrorCodecConfig,
            CreateError = Self::ErrorCodecCreateError
        > + Encoder<Self::Error>
        + Decoder<Self::Error>;
    /// Type of configuration objects for
    /// [`ErrorCodec`](ClientComponentTypes::ErrorCodec).
    type ErrorCodecConfig: Clone + Default + for<'a> Deserialize<'a> + Serialize;
    /// Type of errors that can occur creating a
    /// [`ErrorCodec`](ClientComponentTypes::ErrorCodec).
    type ErrorCodecCreateError: Debug + Display;
    /// Type of authenticated messages.
    type AuthNMsg: AuthNed<Self::MsgPrin>
        + AuthNedDestruct<
            Self::MsgPrin,
            XactBatch<
                Self::RoundID,
                Self::HashID,
                Self::Seal,
                Self::Payload,
                Self::Effect,
                Self::Result,
                Self::Error
            >
        >;
}

/// Type trait for client components that use [`XactHashBatch`]es.
pub trait HashClientComponentTypes {
    /// Type of round IDs.
    type RoundID: Clone + Display + From<u128> + Into<u128> + Send;
    /// Type of message principals.
    type MsgPrin: Clone + Debug + Display + Eq + Hash;
    /// Type of hash algorithms.
    type Hash: Clone
        + Default
        + HashAlgo<HashID = Self::HashID>
        + Create<Config = Self::HashConfig, CreateError = Self::HashCreateError>
        + Send;
    /// Type of configuration objects for
    /// [`Hash`](ClientComponentTypes::Hash).
    type HashConfig: Default + for<'a> Deserialize<'a> + Serialize;
    /// Type of errors that can occur creating a
    /// [`Hash`](ClientComponentTypes::Hash).
    type HashCreateError: Debug + Display;
    /// Type of hash IDs.
    type HashID: Clone + Debug + Display + Eq + Hash + HashID + Send;
    /// Type of seals on requests.
    type Seal: Clone + Display + Send;
    /// Type of request payloads.
    type Payload: Clone + Display + Send;
    /// Type of visible side-effect descriptions.
    type Effect: Clone + Display + Send;
    /// Type of result values.
    type Result: Clone + Display + Send;
    /// Type of errors that requests can cause.
    type Error: Clone + Display + Send;
    /// Type of [`Encoder`]/[`Decoder`]s for
    /// [`Seal`](ClientComponentTypes::Seal)s.
    type SealCodec: Create<
            Config = Self::SealCodecConfig,
            CreateError = Self::SealCodecCreateError
        > + Encoder<Self::Seal>
        + Decoder<Self::Seal>;
    /// Type of configuration objects for
    /// [`SealCodec`](ClientComponentTypes::SealCodec).
    type SealCodecConfig: Clone + Default + for<'a> Deserialize<'a> + Serialize;
    /// Type of errors that can occur creating a
    /// [`SealCodec`](ClientComponentTypes::SealCodec).
    type SealCodecCreateError: Debug + Display;
    /// Type of [`Encoder`]/[`Decoder`]s for
    /// [`Payload`](ClientComponentTypes::Payload)s.
    type PayloadCodec: Create<
            Config = Self::PayloadCodecConfig,
            CreateError = Self::PayloadCodecCreateError
        > + Encoder<Self::Payload>
        + Decoder<Self::Payload>;
    /// Type of configuration objects for
    /// [`PayloadCodec`](ClientComponentTypes::PayloadCodec).
    type PayloadCodecConfig: Clone
        + Default
        + for<'a> Deserialize<'a>
        + Serialize;
    /// Type of errors that can occur creating a
    /// [`PayloadCodec`](ClientComponentTypes::PayloadCodec).
    type PayloadCodecCreateError: Debug + Display;
    /// Type of [`Encoder`]/[`Decoder`]s for
    /// [`Effect`](ClientComponentTypes::Effect)s.
    type EffectCodec: Create<
            Config = Self::EffectCodecConfig,
            CreateError = Self::EffectCodecCreateError
        > + Encoder<Self::Effect>
        + Decoder<Self::Effect>;
    /// Type of configuration objects for
    /// [`EffectCodec`](ClientComponentTypes::EffectCodec).
    type EffectCodecConfig: Clone
        + Default
        + for<'a> Deserialize<'a>
        + Serialize;
    /// Type of errors that can occur creating a
    /// [`EffectCodec`](ClientComponentTypes::EffectCodec).
    type EffectCodecCreateError: Debug + Display;
    /// Type of [`Encoder`]/[`Decoder`]s for
    /// [`Result`](ClientComponentTypes::Result)s.
    type ResultCodec: Create<
            Config = Self::ResultCodecConfig,
            CreateError = Self::ResultCodecCreateError
        > + Encoder<Self::Result>
        + Decoder<Self::Result>;
    /// Type of configuration objects for
    /// [`ResultCodec`](ClientComponentTypes::ResultCodec).
    type ResultCodecConfig: Clone
        + Default
        + for<'a> Deserialize<'a>
        + Serialize;
    /// Type of errors that can occur creating a
    /// [`ResultCodec`](ClientComponentTypes::ResultCodec).
    type ResultCodecCreateError: Debug + Display;
    /// Type of [`Encoder`]/[`Decoder`]s for
    /// [`Error`](ClientComponentTypes::Error)s.
    type ErrorCodec: Create<
            Config = Self::ErrorCodecConfig,
            CreateError = Self::ErrorCodecCreateError
        > + Encoder<Self::Error>
        + Decoder<Self::Error>;
    /// Type of configuration objects for
    /// [`ErrorCodec`](ClientComponentTypes::ErrorCodec).
    type ErrorCodecConfig: Clone + Default + for<'a> Deserialize<'a> + Serialize;
    /// Type of errors that can occur creating a
    /// [`ErrorCodec`](ClientComponentTypes::ErrorCodec).
    type ErrorCodecCreateError: Debug + Display;
    /// Type of authenticated messages.
    type AuthNMsg: AuthNed<Self::MsgPrin>
        + AuthNedDestruct<
            Self::MsgPrin,
            XactHashBatch<
                Self::RoundID,
                Self::HashID,
                Self::Seal,
                Self::Payload,
                Self::Effect,
                Self::Result,
                Self::Error
            >
        >;
}
