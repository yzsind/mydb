//! Database startup-configuration adapter for the independent object store.

use std::path::Path;

pub(crate) use wodenbase_object_store::{Error, Location, Store};

pub(crate) fn validate_config() -> Result<(), Error> {
    let path = crate::startup_config::var_os("WB_OBJECT_STORE_CONFIG");
    wodenbase_object_store::validate_config(path.as_deref().map(Path::new))
}

pub(crate) fn open(location: &Location) -> Result<Store, Error> {
    let path = crate::startup_config::var_os("WB_OBJECT_STORE_CONFIG");
    Store::open(location, path.as_deref().map(Path::new))
}
