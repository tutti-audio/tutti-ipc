//! The OS layer: the memory object, its mapping and its inheritance. Every `unsafe` of the
//! crate that is not an atomic cell view lives in this module.

#[cfg(any(target_os = "macos", windows))]
mod touch;

#[cfg(unix)]
mod unix;
#[cfg(unix)]
pub use unix::OwnedHandle;
#[cfg(unix)]
pub(crate) use unix::{
    Inherited, Mapping, ObjectError, Share, create_object, map_object, map_owned, share_with,
};

#[cfg(windows)]
mod windows;
#[cfg(windows)]
pub use windows::OwnedHandle;
#[cfg(windows)]
pub(crate) use windows::{
    Inherited, Mapping, ObjectError, Share, create_object, map_object, map_owned, share_with,
};
