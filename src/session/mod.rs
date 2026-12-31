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

//! Trait API for sessions.
//!
//! This module provides an abstraction layer for implementing client
//! functionality on top of the standard implementations provided in
//! [`component`](crate::component).
//!
//! # Session Traits
//!
//! Most client implementations need to implement one of two traits,
//! depending on how they communicate with peers:
//!
//! - [`MulticastClientSession`] for clients that communicate using a multicast
//!   bus.
//!
//! - [`UnicastClientSession`] for clients that communicate using a unicast bus.
//!
//! ## Processor and One-Shot Clients
//!
//! Additionally, two higher level implementation patterns are
//! provided in submodules:
//!
//! - [`processor`]: A standard harness for implementing transaction processors.
//!
//! - [`oneshot`]: A standard harness for implementing clients that execute a
//!   single transation, then exit.

use std::fmt::Debug;
use std::fmt::Display;

use constellation_common::notify::Notify;
use constellation_streams::multicast::MulticastStreamIdx;

pub mod oneshot;
pub mod processor;
#[doc(hidden)]
pub mod test;

/// Trait for client sessions that communicate over a multicast bus.
///
/// This is used as an abstraction layer by standard implementations
/// in [`multicast`](crate::component::multicast), and enables users
/// to implement a client component solely by implemeting this trait.
pub trait MulticastClientSession<Prin, Recv, Msgs>: Sized {
    /// Type of configuration objects.
    type Config;
    /// Type of creation parameters.
    type Param;
    /// Type of errors that can occur creating sessions.
    type CreateError: Debug + Display;
    /// Type of errors that can occur starting sessions.
    type StartError: Debug + Display;
    /// Type of cleanup objects.
    type Cleanup: ClientSessionCleanup;

    /// Create a new session.
    ///
    /// # Parameters
    ///
    /// - `config`: The configuration object.
    ///
    /// - `notify`: The [`Notify`] used to signal available messages.
    ///
    /// - `param`: The runtime creation parameter.
    fn create(
        config: Self::Config,
        notify: Notify,
        param: Self::Param
    ) -> Result<(Self, Recv, Msgs), Self::CreateError>;

    /// Start this session.
    ///
    /// # Type Parameters
    ///
    /// - `I`: Type of [`Iterator`]s over parties.
    ///
    /// # Parameters
    ///
    /// - `parties`: The parties with which to communicate.
    fn start<I>(
        self,
        parties: I
    ) -> Result<Self::Cleanup, Self::StartError>
    where
        I: Iterator<Item = (MulticastStreamIdx, Prin)>;
}

/// Trait for client sessions that communicate over a unicast bus.
///
/// This is used as an abstraction layer by standard implementations
/// in [`unicast`](crate::component::unicast), and enables users
/// to implement a client component solely by implemeting this trait.
pub trait UnicastClientSession<Recv, Msgs>: Sized {
    /// Type of configuration objects.
    type Config;
    /// Type of creation parameters.
    type Param;
    /// Type of errors that can occur creating sessions.
    type CreateError: Debug + Display;
    /// Type of errors that can occur starting sessions.
    type StartError: Debug + Display;
    /// Type of cleanup objects.
    type Cleanup: ClientSessionCleanup;

    /// Create a new session.
    ///
    /// # Parameters
    ///
    /// - `config`: The configuration object.
    ///
    /// - `notify`: The [`Notify`] used to signal available messages.
    ///
    /// - `param`: The runtime creation parameter.
    fn create(
        config: Self::Config,
        notify: Notify,
        param: Self::Param
    ) -> Result<(Self, Recv, Msgs), Self::CreateError>;

    /// Start this session.
    fn start(self) -> Result<Self::Cleanup, Self::StartError>;
}

/// Trait for cleanup objects.
pub trait ClientSessionCleanup {
    /// Clean up this session and join any underlying threads.
    fn cleanup(self);
}
