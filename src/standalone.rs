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

//! Support for standalone client implementations.

use constellation_channels::channels::UnsafeModeCtx;
use constellation_channels::resolve::cache::NSNameCachesCtx;
use constellation_channels::resolve::cache::ThreadedNSNameCaches;

/// A context for standalone implementations.
///
/// This implements [`NSNameCachesCtx`].
pub struct StandaloneCtx {
    caches: ThreadedNSNameCaches,
    unsafe_mode: bool
}

impl StandaloneCtx {
    /// Create a `StandaloneCtx` from its components.
    ///
    /// # Parameters
    ///
    /// - `caches`: The [`ThreadedNSNameCaches`] to use.
    ///
    /// - `unsafe_mode`: Whether to run in unsafe mode.
    #[inline]
    pub fn new(
        caches: ThreadedNSNameCaches,
        unsafe_mode: bool
    ) -> StandaloneCtx {
        StandaloneCtx {
            caches: caches,
            unsafe_mode: unsafe_mode
        }
    }
}

impl NSNameCachesCtx for StandaloneCtx {
    /// Exact type of name caches.
    type NameCaches = ThreadedNSNameCaches;

    #[inline]
    fn name_caches(&mut self) -> &mut Self::NameCaches {
        &mut self.caches
    }
}

impl UnsafeModeCtx for StandaloneCtx {
    #[inline]
    fn unsafe_mode(&self) -> bool {
        self.unsafe_mode
    }
}
