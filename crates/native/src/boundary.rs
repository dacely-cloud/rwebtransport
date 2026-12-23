// SPDX-License-Identifier: Apache-2.0
//! The one way native code of this addon enters JavaScript.
//!
//! A worker thread can be stopped from outside at any moment, also in the middle of a callback
//! from here. From then on every Node-API call that needs JavaScript is refused. neon meets a
//! failure in such an environment by building an `Error` to report it, and when that is refused
//! too it ends the whole process with `napi_fatal_error`: every other thread dies with the one
//! worker that was being stopped.
//!
//! So nothing that fails may reach neon. Failures are caught here and reported with calls whose
//! refusal is accepted: in a running environment they surface to JavaScript as before, and in one
//! that is ending there is nobody left to tell, so the event is dropped.

use std::any::Any;
use std::mem::MaybeUninit;
use std::panic::{catch_unwind, AssertUnwindSafe};

use neon::prelude::*;
use neon::result::Throw;
use neon::sys::bindings as napi;

type Panic = Box<dyn Any + Send + 'static>;

/// Runs a callback scheduled by a native thread.
///
/// An exception or panic becomes an unhandled rejection, which is how neon reports one as well.
/// This never fails, so neon's own reporting is not reached.
pub(crate) fn deliver<'cx>(
    cx: &mut Cx<'cx>,
    callback: impl FnOnce(&mut Cx<'cx>) -> NeonResult<()>,
) {
    let outcome = catch_unwind(AssertUnwindSafe(|| callback(cx)));
    let env = cx.to_raw();
    // SAFETY: `env` belongs to the context of this callback, on its own thread and in its scope.
    unsafe {
        let thrown = take_exception(env);
        let error = match outcome {
            Ok(_) => thrown,
            Err(panic) => error_from_panic(env, &panic),
        };
        if let Some(error) = error {
            reject_unhandled(env, error);
        }
    }
}

/// Runs the body of a function exported to JavaScript.
///
/// neon turns a panic into an exception, but panics again across the C boundary when the
/// environment refuses that exception. Here the refusal is accepted.
pub(crate) fn guard<'cx, T: Value>(
    mut cx: FunctionContext<'cx>,
    body: impl FnOnce(&mut FunctionContext<'cx>) -> JsResult<'cx, T>,
) -> JsResult<'cx, T> {
    let outcome = catch_unwind(AssertUnwindSafe(|| body(&mut cx)));
    match outcome {
        Ok(result) => result,
        Err(panic) => {
            let env = cx.to_raw();
            // SAFETY: as in `deliver`. The function returns without a value, which Node-API
            // allows both after a throw and in an environment that is ending.
            unsafe {
                take_exception(env);
                if let Some(error) = error_from_panic(env, &panic) {
                    let _ = napi::throw(env, error);
                }
                Err(Throw::new())
            }
        }
    }
}

unsafe fn take_exception(env: napi::Env) -> Option<napi::Value> {
    let mut pending = false;
    if napi::is_exception_pending(env, &mut pending).is_err() || !pending {
        return None;
    }
    let mut error = MaybeUninit::uninit();
    napi::get_and_clear_last_exception(env, error.as_mut_ptr()).ok()?;
    Some(error.assume_init())
}

unsafe fn error_from_panic(env: napi::Env, panic: &Panic) -> Option<napi::Value> {
    let detail = panic
        .downcast_ref::<String>()
        .map(String::as_str)
        .or_else(|| panic.downcast_ref::<&str>().copied())
        .unwrap_or("unknown panic");
    let text = format!("internal error in rwebtransport: {detail}");
    let mut message = MaybeUninit::uninit();
    napi::create_string_utf8(env, text.as_ptr().cast(), text.len(), message.as_mut_ptr()).ok()?;
    let mut error = MaybeUninit::uninit();
    napi::create_error(
        env,
        std::ptr::null_mut(),
        message.assume_init(),
        error.as_mut_ptr(),
    )
    .ok()?;
    Some(error.assume_init())
}

unsafe fn reject_unhandled(env: napi::Env, error: napi::Value) {
    let mut deferred = MaybeUninit::uninit();
    let mut promise = MaybeUninit::uninit();
    if napi::create_promise(env, deferred.as_mut_ptr(), promise.as_mut_ptr()).is_ok() {
        let _ = napi::reject_deferred(env, deferred.assume_init(), error);
    }
}
