//! Request-body gate: drains the request body ahead of the selection
//! and delivers each chunk to the instances that declare a body mode.

use std::time::Duration;

use bytes::Bytes;
use http_body::Body;
use http_body_util::BodyExt;

use gateway_config::extension::FailureMode;

use crate::extension::{Action, BodyMode, Cx, Instance, LocalResponse};
use crate::proxy::body::BoxError;

/// Longest wait for the next body frame. Per-frame rather
/// than a whole-body deadline, so a large upload that keeps moving is
/// never failed for being large.
pub(super) const REQUEST_BODY_IDLE_TIMEOUT: Duration = Duration::from_secs(15);

/// What the drain does with the bytes it reads.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum DrainMode {
    /// Accumulate and park in [`Cx::request_buffer`]; the selection
    /// phase decides what to forward.
    RetainForSelection,
    /// Deliver chunks to the hooks and retain nothing. The selector
    /// supplies the forwarded body itself.
    DeliverOnly,
}

/// How a drain ended.
pub(super) enum GateOutcome {
    /// Body fully drained and delivered; selection decides next.
    Drained,
    Halt(Halt),
}

/// A body phase that ends the request instead of forwarding it. The
/// caller maps each variant to its status and metrics reason.
/// The response is boxed: `Halt` travels as a `Result` error, and a
/// large `Err` variant fails `clippy::result_large_err`.
pub(super) enum Halt {
    Respond(Box<LocalResponse>),
    Failed,
    TooLarge,
    TimedOut,
}

/// What one round of hook delivery decided.
enum Delivery {
    Continue,
    Respond(LocalResponse),
    Failed,
}

/// Drain the whole body, delivering each chunk to the body instances.
/// A retaining mode accumulates the body into [`Cx::request_buffer`].
/// `cap` is the largest body in bytes. Generic over the body so tests
/// can drive it with synthetic frames.
pub(super) async fn run<B>(
    instances: &mut [Instance],
    parts: &http::request::Parts,
    mut body: B,
    cx: &mut Cx,
    mode: DrainMode,
    cap: u64,
) -> GateOutcome
where
    B: Body<Data = Bytes> + Unpin,
    B::Error: Into<BoxError>,
{
    // A declared length past the cap needs no reading to reject.
    if content_length(parts).is_some_and(|len| len > cap) {
        return GateOutcome::Halt(Halt::TooLarge);
    }

    let retain = mode != DrainMode::DeliverOnly;
    if retain {
        // `Some` from the first hook call on, empty body included —
        // the accessor's contract is "Some exactly when a buffering
        // drain ran".
        cx.append_request_buffer(&[]);
    }

    let mut total: u64 = 0;
    loop {
        let Ok(polled) = tokio::time::timeout(REQUEST_BODY_IDLE_TIMEOUT, body.frame()).await else {
            return GateOutcome::Halt(Halt::TimedOut);
        };
        let frame = match polled {
            // The stream is exhausted without having signalled
            // end-of-stream on a data frame (chunked bodies end
            // here): the terminal call carries an empty chunk.
            None => {
                return match deliver(instances, &Bytes::new(), true, cx).await {
                    Delivery::Continue => GateOutcome::Drained,
                    Delivery::Respond(resp) => GateOutcome::Halt(Halt::Respond(Box::new(resp))),
                    Delivery::Failed => GateOutcome::Halt(Halt::Failed),
                };
            }
            Some(Err(e)) => {
                tracing::warn!(error = %e.into(), "reading request body failed");
                return GateOutcome::Halt(Halt::Failed);
            }
            Some(Ok(frame)) => frame,
        };
        // Trailer frames are dropped: the buffered body is re-sent as
        // a plain `Full`, which cannot carry them.
        let Ok(data) = frame.into_data() else {
            continue;
        };
        total += data.len() as u64;
        if total > cap {
            return GateOutcome::Halt(Halt::TooLarge);
        }
        if retain {
            cx.append_request_buffer(&data);
        }
        // A content-length body ends here, right after its last data
        // frame; its terminal `None` is never polled. Chunked bodies
        // stay `false` and end at the `None` arm above — between the
        // two, the end-of-stream call fires exactly once.
        let end_of_stream = body.is_end_stream();
        match deliver(instances, &data, end_of_stream, cx).await {
            Delivery::Continue => {}
            Delivery::Respond(resp) => return GateOutcome::Halt(Halt::Respond(Box::new(resp))),
            Delivery::Failed => return GateOutcome::Halt(Halt::Failed),
        }
        if end_of_stream {
            return GateOutcome::Drained;
        }
    }
}

/// One chunk through every body-mode instance, in list order.
async fn deliver(
    instances: &mut [Instance],
    chunk: &Bytes,
    end_of_stream: bool,
    cx: &mut Cx,
) -> Delivery {
    for instance in instances
        .iter_mut()
        .filter(|m| m.decl.request_body != BodyMode::None)
    {
        match instance
            .ext
            .on_request_body(chunk.clone(), end_of_stream, cx)
            .await
        {
            Ok(Action::Continue) => {}
            Ok(Action::Respond(resp)) => return Delivery::Respond(resp),
            // Open skips this instance for this chunk and moves on;
            // it stays in the list for later chunks. Closed fails
            // the request.
            Err(e) if instance.failure_mode == FailureMode::Open => {
                tracing::warn!(error = %e, "body hook failed; failureMode Open continues");
            }
            Err(e) => {
                tracing::warn!(error = %e, "request body hook failed");
                return Delivery::Failed;
            }
        }
    }
    Delivery::Continue
}

fn content_length(parts: &http::request::Parts) -> Option<u64> {
    parts
        .headers
        .get(http::header::CONTENT_LENGTH)?
        .to_str()
        .ok()?
        .parse()
        .ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    use async_trait::async_trait;
    use futures::stream;
    use http_body::Frame;
    use http_body_util::{Full, StreamBody};

    use crate::extension::Error;

    /// Records every chunk its body hook saw; optionally responds or
    /// errors at a given call index.
    struct Recorder {
        calls: Vec<(Vec<u8>, bool)>,
        buffer_seen: Vec<Option<usize>>,
        respond_at: Option<usize>,
        error_at: Option<usize>,
    }

    struct Handle(std::sync::Arc<std::sync::Mutex<Recorder>>);

    #[async_trait]
    impl crate::extension::Extension for Handle {
        async fn on_request_body(
            &mut self,
            chunk: Bytes,
            end_of_stream: bool,
            cx: &mut Cx,
        ) -> Result<Action, Error> {
            let mut rec = self.0.lock().unwrap();
            rec.calls.push((chunk.to_vec(), end_of_stream));
            rec.buffer_seen.push(cx.request_buffer().map(<[u8]>::len));
            if rec.error_at == Some(rec.calls.len() - 1) {
                return Err("hook failed".into());
            }
            if rec.respond_at == Some(rec.calls.len() - 1) {
                return Ok(Action::Respond(LocalResponse {
                    status: http::StatusCode::TOO_MANY_REQUESTS,
                    headers: http::HeaderMap::new(),
                    body: Bytes::new(),
                }));
            }
            Ok(Action::Continue)
        }
    }

    fn instance(
        mode: BodyMode,
        respond_at: Option<usize>,
    ) -> (Instance, std::sync::Arc<std::sync::Mutex<Recorder>>) {
        let rec = std::sync::Arc::new(std::sync::Mutex::new(Recorder {
            calls: Vec::new(),
            buffer_seen: Vec::new(),
            respond_at,
            error_at: None,
        }));
        let instance = Instance {
            decl: crate::extension::Declarations {
                request_body: mode,
                ..Default::default()
            },
            failure_mode: gateway_config::extension::FailureMode::Closed,
            ext: Box::new(Handle(std::sync::Arc::clone(&rec))),
        };
        (instance, rec)
    }

    fn failing_instance(
        mode: BodyMode,
        error_at: usize,
        failure_mode: FailureMode,
    ) -> (Instance, std::sync::Arc<std::sync::Mutex<Recorder>>) {
        let (mut instance, rec) = self::instance(mode, None);
        rec.lock().unwrap().error_at = Some(error_at);
        instance.failure_mode = failure_mode;
        (instance, rec)
    }

    fn parts() -> http::request::Parts {
        let (parts, ()) = http::Request::new(()).into_parts();
        parts
    }

    fn parts_with_len(len: u64) -> http::request::Parts {
        let mut p = parts();
        p.headers.insert(http::header::CONTENT_LENGTH, len.into());
        p
    }

    /// A body that yields the given data frames and ends at the
    /// terminal `None` — `is_end_stream` stays false throughout, like
    /// a chunked upload.
    const CAP: u64 = 1024;

    fn chunked(frames: &[&[u8]]) -> impl Body<Data = Bytes, Error = BoxError> + Unpin {
        let frames: Vec<Result<Frame<Bytes>, BoxError>> = frames
            .iter()
            .map(|c| Ok(Frame::data(Bytes::copy_from_slice(c))))
            .collect();
        StreamBody::new(stream::iter(frames))
    }

    #[tokio::test]
    async fn empty_body_delivers_one_terminal_call() {
        let (m, rec) = instance(BodyMode::Buffer, None);
        let mut instances = [m];
        let mut cx = Cx::new();
        let out = run(
            &mut instances,
            &parts(),
            chunked(&[]),
            &mut cx,
            DrainMode::RetainForSelection,
            CAP,
        )
        .await;
        assert!(matches!(out, GateOutcome::Drained));

        let rec = rec.lock().unwrap();
        assert_eq!(rec.calls, vec![(vec![], true)]);
        // The buffer exists (empty) even for an empty body.
        assert_eq!(rec.buffer_seen, vec![Some(0)]);
    }

    #[tokio::test]
    async fn chunked_body_accumulates_and_flags_the_terminal_call() {
        let (m, rec) = instance(BodyMode::Buffer, None);
        let mut instances = [m];
        let mut cx = Cx::new();
        let out = run(
            &mut instances,
            &parts(),
            chunked(&[b"hel", b"lo"]),
            &mut cx,
            DrainMode::RetainForSelection,
            CAP,
        )
        .await;

        assert!(matches!(out, GateOutcome::Drained));
        assert_eq!(cx.request_buffer(), Some(&b"hello"[..]));

        let rec = rec.lock().unwrap();
        // Chunked bodies end at the terminal None: an empty final call.
        assert_eq!(
            rec.calls,
            vec![
                (b"hel".to_vec(), false),
                (b"lo".to_vec(), false),
                (vec![], true),
            ]
        );
        // The buffer includes the current chunk at every call.
        assert_eq!(rec.buffer_seen, vec![Some(3), Some(5), Some(5)]);
    }

    #[tokio::test]
    async fn content_length_body_ends_on_its_last_frame_exactly_once() {
        // `Full` reports end-of-stream right after its single frame;
        // its terminal `None` must never produce a second call.
        let (m, rec) = instance(BodyMode::Buffer, None);
        let mut instances = [m];
        let mut cx = Cx::new();
        let body = Full::new(Bytes::from_static(b"payload"));
        let out = run(
            &mut instances,
            &parts_with_len(7),
            body,
            &mut cx,
            DrainMode::RetainForSelection,
            CAP,
        )
        .await;
        assert!(matches!(out, GateOutcome::Drained));

        let rec = rec.lock().unwrap();
        assert_eq!(rec.calls, vec![(b"payload".to_vec(), true)]);
    }

    #[tokio::test]
    async fn the_cap_bounds_the_body() {
        let (m, _rec) = instance(BodyMode::Buffer, None);
        let mut instances = [m];
        let mut cx = Cx::new();
        let out = run(
            &mut instances,
            &parts(),
            chunked(&[b"12345"]),
            &mut cx,
            DrainMode::RetainForSelection,
            4,
        )
        .await;
        assert!(matches!(out, GateOutcome::Halt(Halt::TooLarge)));

        let (m, _rec) = instance(BodyMode::Buffer, None);
        let mut instances = [m];
        let mut cx = Cx::new();
        let out = run(
            &mut instances,
            &parts(),
            chunked(&[b"1234"]),
            &mut cx,
            DrainMode::RetainForSelection,
            4,
        )
        .await;
        assert!(matches!(out, GateOutcome::Drained));
    }

    #[tokio::test]
    async fn over_cap_rejects_on_both_paths() {
        // Declared up front: rejected before a single hook call.
        let (m, rec) = instance(BodyMode::Buffer, None);
        let mut instances = [m];
        let mut cx = Cx::new();
        let out = run(
            &mut instances,
            &parts_with_len(CAP + 1),
            chunked(&[b"never read"]),
            &mut cx,
            DrainMode::RetainForSelection,
            CAP,
        )
        .await;
        assert!(matches!(out, GateOutcome::Halt(Halt::TooLarge)));
        assert!(
            rec.lock().unwrap().calls.is_empty(),
            "{:?}",
            rec.lock().unwrap().calls
        );

        // Undeclared: rejected from the running total mid-body.
        let (m, _rec) = instance(BodyMode::Buffer, None);
        let mut instances = [m];
        let mut cx = Cx::new();
        let big = vec![0u8; usize::try_from(CAP).unwrap() + 1];
        let out = run(
            &mut instances,
            &parts(),
            chunked(&[&big]),
            &mut cx,
            DrainMode::RetainForSelection,
            CAP,
        )
        .await;
        assert!(matches!(out, GateOutcome::Halt(Halt::TooLarge)));
    }

    #[tokio::test(start_paused = true)]
    async fn stalled_client_times_out() {
        let (m, _rec) = instance(BodyMode::Buffer, None);
        let mut instances = [m];
        let mut cx = Cx::new();
        let body = StreamBody::new(stream::pending::<Result<Frame<Bytes>, BoxError>>());
        let out = run(
            &mut instances,
            &parts(),
            body,
            &mut cx,
            DrainMode::RetainForSelection,
            CAP,
        )
        .await;
        assert!(matches!(out, GateOutcome::Halt(Halt::TimedOut)));
    }

    #[tokio::test]
    async fn respond_mid_body_stops_the_drain() {
        let (m, rec) = instance(BodyMode::Buffer, Some(0));
        let mut instances = [m];
        let mut cx = Cx::new();
        let out = run(
            &mut instances,
            &parts(),
            chunked(&[b"a", b"b"]),
            &mut cx,
            DrainMode::RetainForSelection,
            CAP,
        )
        .await;
        let GateOutcome::Halt(Halt::Respond(resp)) = out else {
            panic!("expected the extension's response");
        };
        assert_eq!(resp.status, http::StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(rec.lock().unwrap().calls.len(), 1);
    }

    #[tokio::test]
    async fn mixed_rule_delivers_to_stream_members_too() {
        let (buffered, rec_b) = instance(BodyMode::Buffer, None);
        let (streaming, rec_s) = instance(BodyMode::Stream, None);
        let (none, rec_n) = instance(BodyMode::None, None);
        let mut instances = [buffered, streaming, none];
        let mut cx = Cx::new();
        let out = run(
            &mut instances,
            &parts(),
            chunked(&[b"x"]),
            &mut cx,
            DrainMode::RetainForSelection,
            CAP,
        )
        .await;
        assert!(matches!(out, GateOutcome::Drained));
        assert_eq!(rec_b.lock().unwrap().calls.len(), 2);
        assert_eq!(rec_s.lock().unwrap().calls.len(), 2);
        assert!(
            rec_n.lock().unwrap().calls.is_empty(),
            "{:?}",
            rec_n.lock().unwrap().calls
        );
    }

    /// An `Open` instance's hook error is logged and skipped — the
    /// drain finishes, the other instances see every chunk, and the
    /// erroring instance stays in the list for later chunks. `Closed`
    /// halts as before.
    #[tokio::test]
    async fn open_instance_errors_do_not_halt_the_drain() {
        let (failing, rec_failing) = failing_instance(BodyMode::Buffer, 0, FailureMode::Open);
        let (recorder, rec_ok) = instance(BodyMode::Buffer, None);
        let mut instances = [failing, recorder];
        let mut cx = Cx::new();
        let out = run(
            &mut instances,
            &parts(),
            chunked(&[b"a", b"b"]),
            &mut cx,
            DrainMode::RetainForSelection,
            CAP,
        )
        .await;
        assert!(matches!(out, GateOutcome::Drained));
        // Both instances saw all three calls; the error was one
        // chunk's answer, not a removal.
        assert_eq!(rec_failing.lock().unwrap().calls.len(), 3);
        assert_eq!(rec_ok.lock().unwrap().calls.len(), 3);

        let (failing, _) = failing_instance(BodyMode::Buffer, 0, FailureMode::Closed);
        let mut instances = [failing];
        let mut cx = Cx::new();
        let out = run(
            &mut instances,
            &parts(),
            chunked(&[b"a", b"b"]),
            &mut cx,
            DrainMode::RetainForSelection,
            CAP,
        )
        .await;
        assert!(matches!(out, GateOutcome::Halt(Halt::Failed)));
    }
}
