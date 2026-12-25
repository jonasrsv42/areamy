use core::any::Any;
use core::convert::Infallible;
use std::backtrace::Backtrace;

/// [`Location`] in the code of an error.
#[derive(Debug)]
pub struct Location {
    pub file: &'static str,
    pub line: u32,
}

impl core::fmt::Display for Location {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        write!(f, "{}:{}", self.file, self.line)
    }
}

/// [`AnyErr`] is an error type and [Any] type to support reflection
/// and propagating user defined errors via Areamy.
///
/// Since third-parties may implement nodes for Areamy and need to propagate
/// custom errors through Areamy we support this via the [AnyErr] using reflection.
///
/// Every `'static` [std::error::Error] that is [Send] is an [AnyErr].
pub trait AnyErr: Any + core::error::Error + Send {}

impl<ErrorType: Any + core::error::Error + Send> AnyErr for ErrorType {}

#[derive(Debug)]
pub enum ErrorKind {
    /// For fatal errors that are not recoverable.
    /// These should just bubble up to the main binary
    /// and provide a helpful error message.
    Fatal(String),
    /// Other kinds of errors, could be user-defined.
    /// To handle these users have to try to runtime cast
    /// it to types they can handle and then handle it.
    /// We leverage `Any` because we cannot possibly
    /// enumerate all possible error types users may define.
    Any(Box<dyn AnyErr>),
    /// The connection is closed. This is how a graph normally shuts down.
    ///
    /// Pushes fail right away, but reads keep going until the connection is empty. So what was
    /// pushed before the close can still be read.
    Closed,
}

impl Error {
    /// Get a user defined error back. If it is of another type we get `self` back, so that we can
    /// try the next one.
    ///
    /// ```
    /// # use areamy::Error;
    /// # fn handle(error: Error) -> Result<(), Error> {
    /// match error.downcast_any::<std::io::Error>() {
    ///     Ok(io_error) => println!("lost the microphone: {io_error}"),
    ///     Err(error) => return Err(error),
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub fn downcast_any<T: AnyErr>(self) -> Result<Box<T>, Self> {
        if !self.is::<T>() {
            return Err(self);
        }

        match self.kind {
            ErrorKind::Any(any_err) => {
                // Can't fail, we checked the type above.
                match (any_err as Box<dyn Any>).downcast::<T>() {
                    Ok(boxed) => Ok(boxed),
                    Err(_) => unreachable!("The type was already checked with `self.is::<T>()`"),
                }
            }
            _ => unreachable!("The type was already checked with `self.is::<T>()`"),
        }
    }

    /// Is this a user defined error of type `T`? Use [Self::downcast_any] to take it out.
    pub fn is<T: AnyErr + 'static>(&self) -> bool {
        match &self.kind {
            ErrorKind::Any(any_err) => (any_err.as_ref() as &dyn Any).downcast_ref::<T>().is_some(),
            _ => false,
        }
    }

    /// Whether this is [ErrorKind::Closed]: the normal end of a connection, not a failure.
    pub fn is_closed(&self) -> bool {
        matches!(self.kind, ErrorKind::Closed)
    }
}

impl core::fmt::Display for ErrorKind {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            ErrorKind::Fatal(message) => {
                write!(f, "Fatal")?;
                write!(f, "\n\n{}", message)
            }
            ErrorKind::Any(any_err) => any_err.fmt(f),
            ErrorKind::Closed => write!(f, "Closed"),
        }
    }
}

/// Produces an [ErrorKind::Fatal] error, takes arguments like `println!`.
///
/// ```
/// # use areamy::fatal;
/// # let node = "encoder";
/// let error = fatal!("{node} has no input");
/// ```
#[macro_export]
macro_rules! fatal {
    ($($arg:tt)*) => {
        $crate::error::Error {
            kind: $crate::error::ErrorKind::Fatal(format!($($arg)*)),
            location: $crate::error::Location {
                file: file!(),
                line: line!(),
            },
            backtrace: std::backtrace::Backtrace::capture(),
        }
    };
}

/// Produces an [ErrorKind::Any] error from an error type of your own. We have to box it as an
/// [AnyErr] ourselves.
///
/// ```
/// # use areamy::{any_err, error::AnyErr};
/// # let io_error = std::io::Error::other("unplugged");
/// let error = any_err!(Box::new(io_error) as Box<dyn AnyErr>);
/// # assert!(error.is::<std::io::Error>());
/// ```
#[macro_export]
macro_rules! any_err {
    ($any:expr) => {
        $crate::error::Error {
            kind: $crate::error::ErrorKind::Any($any.into()),
            location: $crate::error::Location {
                file: file!(),
                line: line!(),
            },
            backtrace: std::backtrace::Backtrace::capture(),
        }
    };
}

/// Produces an [ErrorKind::Closed] error.
#[macro_export]
macro_rules! closed {
    () => {
        $crate::error::Error {
            kind: $crate::error::ErrorKind::Closed,
            location: $crate::error::Location {
                file: file!(),
                line: line!(),
            },
            backtrace: std::backtrace::Backtrace::capture(),
        }
    };
}

/// [`Error`] is the error type typically returned in [std::result::Result]. it supports user defined errors, backtraces and storing error
/// locations.
pub struct Error {
    pub kind: ErrorKind,
    pub location: Location,
    /// Empty unless backtraces are enabled, e.g. with `RUST_BACKTRACE=1`.
    pub backtrace: Backtrace,
}

impl core::fmt::Debug for Error {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        write!(f, "{}", self)
    }
}

impl core::fmt::Display for Error {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        write!(f, "{}", self.kind)?;
        write!(f, "\n\nAt: {}", self.location)?;
        write!(f, "\n\nTrace: ")?;
        write!(f, "\n\n{}", self.backtrace)
    }
}

impl core::error::Error for Error {
    fn source(&self) -> Option<&(dyn core::error::Error + 'static)> {
        match &self.kind {
            ErrorKind::Any(any_err) => Some(any_err.as_ref()),
            ErrorKind::Fatal(_) => None,
            ErrorKind::Closed => None,
        }
    }
}

impl<T> From<Error> for Result<T, Box<dyn core::error::Error>> {
    fn from(value: Error) -> Self {
        Err(Box::new(value))
    }
}

impl<T> From<Error> for Result<T, Error> {
    fn from(value: Error) -> Self {
        Err(value)
    }
}

impl From<Infallible> for Error {
    fn from(_: Infallible) -> Self {
        unreachable!("Infallible errors can never occur")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use alloc::fmt;

    // Define some test error types for our tests
    #[derive(Debug)]
    struct TestErrorA {
        message: String,
    }

    impl fmt::Display for TestErrorA {
        fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
            write!(f, "TestErrorA: {}", self.message)
        }
    }

    impl core::error::Error for TestErrorA {}

    #[derive(Debug)]
    struct TestErrorB {
        code: i32,
    }

    impl fmt::Display for TestErrorB {
        fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
            write!(f, "TestErrorB: {}", self.code)
        }
    }

    impl core::error::Error for TestErrorB {}

    fn inside_a_fn() {
        let error: Result<(), Box<dyn core::error::Error>> = fatal!("Invalid").into();
        error.unwrap()
    }

    #[ignore]
    #[test]
    fn error_make_stacktrace() {
        inside_a_fn()
    }

    #[test]
    fn test_downcast_any_success() {
        let test_err = TestErrorA {
            message: "test message".to_string(),
        };
        let error = any_err!(Box::new(test_err) as Box<dyn AnyErr>);

        match error.downcast_any::<TestErrorA>() {
            Ok(downcasted) => {
                assert_eq!(downcasted.message, "test message");
            }
            Err(_) => panic!("Should have successfully downcasted to TestErrorA"),
        }
    }

    #[test]
    fn test_downcast_any_failure() {
        let test_err = TestErrorA {
            message: "test message".to_string(),
        };
        let error = any_err!(Box::new(test_err) as Box<dyn AnyErr>);

        match error.downcast_any::<TestErrorB>() {
            Ok(_) => panic!("Should not have downcasted to TestErrorB"),
            Err(original_error) => {
                // Should get back the original error
                assert!(original_error.is::<TestErrorA>());
            }
        }
    }

    #[test]
    fn test_downcast_any_chaining() {
        let test_err = TestErrorB { code: 42 };
        let error = any_err!(Box::new(test_err) as Box<dyn AnyErr>);

        // Chain multiple downcast attempts
        match error.downcast_any::<TestErrorA>() {
            Ok(_) => panic!("Should not have downcasted to TestErrorA"),
            Err(e) => match e.downcast_any::<TestErrorB>() {
                Ok(downcasted) => {
                    assert_eq!(downcasted.code, 42);
                }
                Err(_) => panic!("Should have successfully downcasted to TestErrorB in chain"),
            },
        }
    }

    #[test]
    fn test_downcast_any_fatal_error() {
        let error = fatal!("This is a fatal error");

        match error.downcast_any::<TestErrorA>() {
            Ok(_) => panic!("Should not downcast fatal error"),
            Err(original_error) => {
                // Should get back the original fatal error
                match original_error.kind {
                    ErrorKind::Fatal(ref msg) => {
                        assert_eq!(msg, "This is a fatal error");
                    }
                    _ => panic!("Should be a fatal error"),
                }
            }
        }
    }

    #[test]
    fn test_is_method() {
        let test_err_a = TestErrorA {
            message: "test".to_string(),
        };
        let error = any_err!(Box::new(test_err_a) as Box<dyn AnyErr>);

        assert!(error.is::<TestErrorA>());
        assert!(!error.is::<TestErrorB>());

        let fatal_error = fatal!("fatal");
        assert!(!fatal_error.is::<TestErrorA>());
        assert!(!fatal_error.is::<TestErrorB>());
    }

    #[test]
    fn test_fatal_macro_formatting() {
        // Test simple message
        let error = fatal!("Simple message");
        match error.kind {
            ErrorKind::Fatal(ref msg) => {
                assert_eq!(msg, "Simple message");
            }
            _ => panic!("Should be a fatal error"),
        }

        // Test format arguments
        let user_id = 42;
        let error = fatal!("User {} not found", user_id);
        match error.kind {
            ErrorKind::Fatal(ref msg) => {
                assert_eq!(msg, "User 42 not found");
            }
            _ => panic!("Should be a fatal error"),
        }

        // Test a captured argument
        let error = fatal!("User {user_id} not found");
        match error.kind {
            ErrorKind::Fatal(ref msg) => {
                assert_eq!(msg, "User 42 not found");
            }
            _ => panic!("Should be a fatal error"),
        }

        // Test multiple format arguments
        let host = "localhost";
        let port = 8080;
        let attempts = 3;
        let error = fatal!(
            "Failed to connect to {}:{} after {} attempts",
            host,
            port,
            attempts
        );
        match error.kind {
            ErrorKind::Fatal(ref msg) => {
                assert_eq!(msg, "Failed to connect to localhost:8080 after 3 attempts");
            }
            _ => panic!("Should be a fatal error"),
        }
    }

    #[test]
    fn test_error_source() {
        use core::error::Error as StdError;

        // Test Fatal error has no source
        let fatal_error = fatal!("A fatal error");
        assert!(fatal_error.source().is_none());

        // Test Any error returns the wrapped error as source
        let test_err = TestErrorA {
            message: "inner error".to_string(),
        };
        let any_error = any_err!(Box::new(test_err) as Box<dyn AnyErr>);

        let source = any_error.source().expect("Any error should have a source");
        assert_eq!(source.to_string(), "TestErrorA: inner error");

        // Verify the source is the correct type by downcasting
        assert!(source.downcast_ref::<TestErrorA>().is_some());
    }
}
