use std::fmt;

/// A reservation owns its accounting until drop, including on interruption.
pub trait MemoryReservation {
    type Error;
    fn grow_to(&mut self, bytes: usize) -> Result<(), Self::Error>;
}

/// Execution policy belongs to the caller, not to the numerical algorithms.
pub trait Context {
    type Error;
    type Memory: MemoryReservation<Error = Self::Error>;
    fn checkpoint(&mut self) -> Result<(), Self::Error>;
    fn reserve(&mut self, bytes: usize) -> Result<Self::Memory, Self::Error>;
}

#[derive(Debug)]
pub enum Error<E> {
    InvalidInput(String),
    OutOfRange(String),
    Control(E),
    Annotated(Box<Self>, String),
}
impl<E> Error<E> {
    pub(crate) fn annotate(self, detail: String) -> Self {
        Self::Annotated(Box::new(self), detail)
    }
}
impl<E: fmt::Display> fmt::Display for Error<E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidInput(s) | Self::OutOfRange(s) => f.write_str(s),
            Self::Control(e) => e.fmt(f),
            Self::Annotated(e, detail) => write!(f, "{e}; {detail}"),
        }
    }
}
impl<E: std::error::Error + 'static> std::error::Error for Error<E> {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Control(e) => Some(e),
            Self::Annotated(e, _) => Some(e.as_ref()),
            _ => None,
        }
    }
}

/// Unrestricted execution for applications that do not need resource controls.
#[derive(Default)]
pub struct Unrestricted;
impl MemoryReservation for Unrestricted {
    type Error = std::convert::Infallible;
    fn grow_to(&mut self, _: usize) -> Result<(), Self::Error> {
        Ok(())
    }
}
impl Context for Unrestricted {
    type Error = std::convert::Infallible;
    type Memory = Self;
    fn checkpoint(&mut self) -> Result<(), Self::Error> {
        Ok(())
    }
    fn reserve(&mut self, _: usize) -> Result<Self::Memory, Self::Error> {
        Ok(Self)
    }
}
