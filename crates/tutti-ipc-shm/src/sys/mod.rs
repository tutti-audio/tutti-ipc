//! The OS layer: the memory object, its mapping and its inheritance. Every `unsafe` of the
//! crate that is not an atomic cell view lives in this module.

#[cfg(unix)]
mod unix;
#[cfg(unix)]
pub(crate) use unix::{
    Mapping, Object, ObjectError, Share, create_object, open_object, share_with,
};

#[cfg(windows)]
mod windows;
#[cfg(windows)]
pub(crate) use windows::{
    Mapping, Object, ObjectError, Share, create_object, open_object, share_with,
};
