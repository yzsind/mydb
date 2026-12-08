use std::fmt;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErrorKind {
    InvalidGisData,
    InvalidGeoJson,
    GeoJsonCrsNotTopLevel,
    GeoJsonMissingMember,
    DimensionUnsupported,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Error {
    kind: ErrorKind,
    message: String,
}

impl Error {
    pub(crate) fn new(kind: ErrorKind, message: String) -> Self {
        Self { kind, message }
    }
    pub fn kind(&self) -> ErrorKind {
        self.kind
    }
    pub fn message(&self) -> &str {
        &self.message
    }
    pub fn into_message(self) -> String {
        self.message
    }
}

impl fmt::Display for Error {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        out.write_str(&self.message)
    }
}
impl std::error::Error for Error {}

/// Preserve caller errors from SRS lookup without replacing their details.
#[derive(Debug, PartialEq, Eq)]
pub enum CodecError<E> {
    Geometry(Error),
    Context(E),
}

impl<E> From<Error> for CodecError<E> {
    fn from(error: Error) -> Self {
        Self::Geometry(error)
    }
}
impl<E: fmt::Display> fmt::Display for CodecError<E> {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Geometry(error) => error.fmt(out),
            Self::Context(error) => error.fmt(out),
        }
    }
}
impl<E: std::error::Error + 'static> std::error::Error for CodecError<E> {}
