use proptest::prelude::*;
use yummy_core::{
    Bytes, ErrorCode, JobError, JobEvent, JobState, Quality, Selection, Stage, WaitReason,
};

fn quality() -> impl Strategy<Value = Quality> {
    (144u16..=4320).prop_map(|height| Quality::new(height).unwrap())
}

fn selection() -> impl Strategy<Value = Selection> {
    (quality(), quality()).prop_map(|(asked, actual)| Selection { asked, actual })
}

fn stage() -> impl Strategy<Value = Stage> {
    prop_oneof![
        Just(Stage::Resolve),
        Just(Stage::Download),
        Just(Stage::Mux)
    ]
}

fn wait_reason() -> impl Strategy<Value = WaitReason> {
    prop_oneof![
        Just(WaitReason::Network),
        Just(WaitReason::Server),
        Just(WaitReason::RateLimit),
        Just(WaitReason::LinksExpired)
    ]
}

fn error_code() -> impl Strategy<Value = ErrorCode> {
    prop_oneof![
        Just(ErrorCode::Network),
        Just(ErrorCode::Http),
        Just(ErrorCode::Parse),
        Just(ErrorCode::Unsupported),
        Just(ErrorCode::Io),
        Just(ErrorCode::Internal)
    ]
}

fn error() -> impl Strategy<Value = JobError> {
    (stage(), error_code(), "[a-z ]{0,40}")
        .prop_map(|(stage, code, message)| JobError::new(stage, code, message))
}

fn event() -> impl Strategy<Value = JobEvent> {
    prop_oneof![
        Just(JobEvent::Start),
        selection().prop_map(JobEvent::Resolved),
        Just(JobEvent::DownloadStarted),
        Just(JobEvent::DownloadFinished),
        ("[a-z/]{1,20}", 0u64..1_000_000).prop_map(|(output, bytes)| JobEvent::MuxFinished {
            output,
            bytes: Bytes(bytes)
        }),
        (stage(), wait_reason()).prop_map(|(stage, reason)| JobEvent::Wait { stage, reason }),
        Just(JobEvent::Wake),
        (error(), any::<bool>()).prop_map(|(error, retryable)| JobEvent::Fail {
            error,
            retryable
        }),
    ]
}

proptest! {
    #[test]
    fn random_sequences_never_break_invariants(events in prop::collection::vec(event(), 0..40)) {
        let mut state = JobState::Queued;

        for event in events {
            let was_terminal = state.is_terminal();
            if let Ok(next) = state.clone().advance(event.clone()) {
                prop_assert!(!was_terminal, "a terminal state accepted an event");
                if matches!(state, JobState::Waiting { .. }) && matches!(event, JobEvent::Wake) {
                    prop_assert!(!matches!(next, JobState::Waiting { .. }), "Wake left the job waiting");
                }
                state = next;
            }
        }
    }

    #[test]
    fn terminal_states_are_absorbing(events in prop::collection::vec(event(), 1..10)) {
        for event in events {
            let completed = JobState::Completed { output: "x/EP01.mp4".into(), bytes: Bytes(1) };
            prop_assert!(completed.advance(event.clone()).is_err());

            for retryable in [false, true] {
                let failed = JobState::Failed {
                    error: JobError::new(Stage::Mux, ErrorCode::Internal, "boom"),
                    retryable,
                };
                prop_assert!(failed.advance(event.clone()).is_err());
            }
        }
    }
}
