use std::borrow::Cow;

use magnus::{Error as RbErr, Ruby};

macro_rules! create_builtin_exception {
    ($type:ident, $method:ident) => {
        pub struct $type {}

        impl $type {
            pub fn new_err<T>(message: T) -> RbErr
            where
                T: Into<Cow<'static, str>>,
            {
                let ruby = Ruby::get().unwrap();
                RbErr::new(ruby.$method(), message)
            }
        }
    };
}

create_builtin_exception!(RbException, exception_runtime_error);
create_builtin_exception!(RbIOError, exception_io_error);
create_builtin_exception!(RbNotImplementedError, exception_not_imp_error);
create_builtin_exception!(RbRuntimeError, exception_runtime_error);
create_builtin_exception!(RbValueError, exception_arg_error);
