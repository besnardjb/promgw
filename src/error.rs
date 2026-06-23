// This file is part of promgw.
//
// promgw is free software: you can redistribute it and/or modify
// it under the terms of the GNU Lesser General Public License as published by
// the Free Software Foundation, either version 2.1 of the License, or
// (at your option) any later version.
//
// promgw is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
// GNU Lesser General Public License for more details.
//
// You should have received a copy of the GNU Lesser General Public License
// along with promgw.  If not, see <https://www.gnu.org/licenses/>.

//! Application-wide error types.
//!
//! This module re-exports [`anyhow::Result`] as the application error type.
//! All functions that can fail now return `anyhow::Result<T>` which provides
//! flexible, context-rich error messages without boilerplate.

pub use anyhow::Result;
