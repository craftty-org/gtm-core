// Shared core for gtm (TUI client) and gtmd (daemon).
// Contains shared types, audio backends, mpris integration, and provider types.

pub mod audio;
#[cfg(any(test, feature = "test-support"))]
pub mod dst;
#[cfg(feature = "mpris")]
pub mod mpris;
pub mod providers;
pub mod shared;
