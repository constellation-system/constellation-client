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
#![allow(clippy::redundant_field_names)]
#![allow(clippy::type_complexity)]

//! Utilities for implementing Constellation clients.
//!
//!
//! This package provides tools at several levels of abstraction for
//! implementing clients for the Constellation distributed systems
//! platform.
//!
//! In general, "clients" mean programs that communicate with peers,
//! but are not peers themselves.  There are several patterns for
//! these:
//!
//! - **Interface Clients**: Clients that interface between Constellation and
//!   some other application by submitting transaction requests.  These clients
//!   in essence see Constellation as a decentralized distributed transactional
//!   database system.
//!
//! - **Transaction Processors**: Special clients that register with a peer,
//!   process transaction requests for particular transaction classes, and may
//!   originate their own transaction requests.
//!
//! # Abstractions
//!
//! This package provides several layers of abstraction, for various cases.
//!
//! ## Component-Level Abstractions
//!
//! Several abstractions are provided in the [`component`] module for
//! directly implementing components.  These are used in turn to
//! implement higher-level abstractions.
//!
//! Several standard implementations are provided that are used by
//! subsequent layers of abstractions.
//!
//! *Most users will not use this functionality directly.*
//!
//! ## Session-Level Abstractions
//!
//! The [`session`] module and its submodules provide a middle
//! abstraction layer that manages a "client session" with the
//! Constellation system, wherein requests can be submitted and
//! tracked.  This permits implementations to worry only about
//! providing a message outbox and message receiver.
//!
//! Two such traits are provided:
//!
//! - [`MulticastClientSession`](crate::session::MulticastClientSession): For
//!   client sessions that communicate with peers through a multicast bus.
//!
//! - [`UnicastClientSession`](crate::session::UnicastClientSession): For client
//!   sessions that communicate with peers through a unicast bus.
//!
//! Users of this abstraction layer will typically use the standard
//! implementations provided in [`component`].
//!
//! ## Common Usage Patterns
//!
//! Further abstractions are provided for the following common usage
//! patterns:
//!
//! - [`processor`](crate::session::processor): Transaction processors, which
//!   communicate with a single peer, and process transaction requests from that
//!   peer.  These are typically implemented as system services.
//!
//! - [`oneshot`](crate::session::oneshot): Clients that execute a single
//!   transaction, then exit.  This is typical of "command-line" type
//!   applications.
//!
//! If the `standalone` feature is enabled, then additional types will
//! be generated for these patterns that implement
//! [`Standalone`](constellation_standalone::Standalone) and
//! appropriate subtraits, enabling implementations to be easily
//! wrapped in command-line or system service implementations.

pub mod component;
pub mod config;
pub mod session;
#[cfg(feature = "standalone")]
pub mod standalone;
