// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! A share consumer of Kafka, as far as `deras-compare` needs one: it polls,
//! and each message is acknowledged by itself.

use std::ffi::{CStr, CString, c_char, c_int};
use std::ptr;
use std::slice;

use rdkafka_sys as sys;

/// How long a poll waits for messages, in milliseconds.
const POLL_MS: c_int = 100;

/// A member of a share group. It leaves the group when it drops.
#[derive(Debug)]
pub struct ShareConsumer {
    handle: *mut sys::rd_kafka_share_t,
}

// SAFETY: librdkafka's handles may be used from any thread, and `&mut self` keeps two from using
// this one at the same time.
unsafe impl Send for ShareConsumer {}

impl ShareConsumer {
    /// Joins the group that `config` names and subscribes to `topic`.
    ///
    /// # Errors
    ///
    /// What librdkafka says is wrong.
    pub fn new(config: &[(&str, &str)], topic: &str) -> Result<Self, String> {
        let text = |text: &str| CString::new(text).map_err(|e| e.to_string());
        let mut why: [c_char; 512] = [0; 512];
        // SAFETY: it takes nothing and returns a configuration that is ours.
        let conf = unsafe { sys::rd_kafka_conf_new() };
        for (name, value) in config {
            let (name, value) = (text(name)?, text(value)?);
            // SAFETY: `conf` is valid until a consumer takes it, both texts end with a zero, and
            // `why` is as long as it says.
            let set = unsafe {
                let (name, value) = (name.as_ptr(), value.as_ptr());
                sys::rd_kafka_conf_set(conf, name, value, why.as_mut_ptr(), why.len())
            };
            if set != sys::rd_kafka_conf_res_t::RD_KAFKA_CONF_OK {
                // SAFETY: nobody took `conf`.
                unsafe { sys::rd_kafka_conf_destroy(conf) };
                return Err(said(&why));
            }
        }
        // SAFETY: as above. The consumer owns `conf` if there is one.
        let handle = unsafe { sys::rd_kafka_share_consumer_new(conf, why.as_mut_ptr(), why.len()) };
        if handle.is_null() {
            // SAFETY: a call that fails leaves `conf` to the caller.
            unsafe { sys::rd_kafka_conf_destroy(conf) };
            return Err(said(&why));
        }
        let consumer = Self { handle };
        let topic = text(topic)?;
        // SAFETY: the list is made, used and destroyed here, and `handle` is valid.
        let code = unsafe {
            let topics = sys::rd_kafka_topic_partition_list_new(1);
            sys::rd_kafka_topic_partition_list_add(topics, topic.as_ptr(), -1);
            let code = sys::rd_kafka_share_subscribe(consumer.handle, topics);
            sys::rd_kafka_topic_partition_list_destroy(topics);
            code
        };
        if code == sys::rd_kafka_resp_err_t::RD_KAFKA_RESP_ERR_NO_ERROR {
            Ok(consumer)
        } else {
            Err(format!("cannot subscribe: {code:?}"))
        }
    }

    /// Takes the next messages, if there are any soon, and acknowledges each
    /// after `work` is done with its value. The broker hears of that with the
    /// next poll, as it does from the Java client.
    ///
    /// # Errors
    ///
    /// What librdkafka says went wrong.
    pub fn poll(&mut self, mut work: impl FnMut(&[u8])) -> Result<usize, String> {
        let mut batch = ptr::null_mut();
        // SAFETY: `handle` is valid, and `batch` is written before the call returns.
        check(unsafe { sys::rd_kafka_share_poll(self.handle, POLL_MS, &raw mut batch) })?;
        if batch.is_null() {
            return Ok(0);
        }
        // SAFETY: `batch` is valid until it is destroyed below.
        let count = unsafe { sys::rd_kafka_messages_count(batch) };
        let mut done = Ok(count);
        for index in 0..count {
            // SAFETY: `index` is below the count, and the message lives as long as its batch.
            let message = unsafe { &*sys::rd_kafka_messages_get(batch, index) };
            if message.err != sys::rd_kafka_resp_err_t::RD_KAFKA_RESP_ERR_NO_ERROR {
                done = Err(format!("a message is broken: {:?}", message.err));
                continue;
            }
            if !message.payload.is_null() {
                // SAFETY: a payload is as long as the message says.
                work(unsafe { slice::from_raw_parts(message.payload.cast(), message.len) });
            }
            // SAFETY: both are valid.
            let code = unsafe { sys::rd_kafka_share_acknowledge(self.handle, message) };
            if code != sys::rd_kafka_resp_err_t::RD_KAFKA_RESP_ERR_NO_ERROR {
                done = Err(format!("cannot acknowledge a message: {code:?}"));
            }
        }
        // SAFETY: nothing refers to the batch any more.
        unsafe { sys::rd_kafka_messages_destroy(batch) };
        done
    }
}

impl Drop for ShareConsumer {
    fn drop(&mut self) {
        // SAFETY: `handle` is valid and not used again. Both calls return an error to destroy, or
        // nothing.
        let _ = check(unsafe { sys::rd_kafka_share_consumer_close(self.handle) });
        // SAFETY: as above.
        let _ = check(unsafe { sys::rd_kafka_share_destroy(self.handle) });
    }
}

/// The text librdkafka left in `why`.
fn said(why: &[c_char]) -> String {
    // SAFETY: it ends what it writes with a zero, and the array began as zeros.
    let text = unsafe { CStr::from_ptr(why.as_ptr()) };
    text.to_string_lossy().into_owned()
}

/// Turns an error of librdkafka into its text.
fn check(error: *mut sys::rd_kafka_error_t) -> Result<(), String> {
    if error.is_null() {
        return Ok(());
    }
    // SAFETY: `error` is valid until it is destroyed, and its text is copied before.
    let text = unsafe {
        let text = CStr::from_ptr(sys::rd_kafka_error_string(error));
        let text = text.to_string_lossy().into_owned();
        sys::rd_kafka_error_destroy(error);
        text
    };
    Err(text)
}
