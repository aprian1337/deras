// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The W3C trace context of the caller, as message headers.

/// The headers that carry the current span's context: none unless a tracer
/// is installed and a span is active, so an application without tracing
/// pays for one check.
pub(crate) fn headers() -> Vec<(&'static str, String)> {
    #[cfg(feature = "opentelemetry")]
    return current();
    #[cfg(not(feature = "opentelemetry"))]
    Vec::new()
}

#[cfg(feature = "opentelemetry")]
fn current() -> Vec<(&'static str, String)> {
    use opentelemetry::Context;
    use opentelemetry::trace::TraceContextExt;

    Context::map_current(|context| {
        let span = context.span();
        let context = span.span_context();
        if !context.is_valid() {
            return Vec::new();
        }
        // Version 00 of https://www.w3.org/TR/trace-context/.
        let mut headers = vec![(
            "traceparent",
            format!(
                "00-{}-{}-{:02x}",
                context.trace_id(),
                context.span_id(),
                context.trace_flags().to_u8()
            ),
        )];
        let state = context.trace_state().header();
        if !state.is_empty() {
            headers.push(("tracestate", state));
        }
        headers
    })
}

#[cfg(all(test, feature = "opentelemetry"))]
mod tests {
    use std::str::FromStr;

    use opentelemetry::Context;
    use opentelemetry::trace::{
        SpanContext, SpanId, TraceContextExt, TraceFlags, TraceId, TraceState,
    };

    use super::headers;

    #[test]
    fn a_span_is_sent_as_trace_context_and_no_span_as_nothing() {
        assert_eq!(headers(), []);
        let span = |state: &str| {
            Context::new().with_remote_span_context(SpanContext::new(
                TraceId::from_hex("0af7651916cd43dd8448eb211c80319c").unwrap(),
                SpanId::from_hex("b7ad6b7169203331").unwrap(),
                TraceFlags::SAMPLED,
                true,
                TraceState::from_str(state).unwrap(),
            ))
        };
        let parent = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01".to_owned();
        {
            let _active = span("").attach();
            assert_eq!(headers(), [("traceparent", parent.clone())]);
        }
        {
            let _active = span("vendor=1").attach();
            assert_eq!(
                headers(),
                [("traceparent", parent), ("tracestate", "vendor=1".into())]
            );
        }
        assert_eq!(headers(), []);
    }
}
