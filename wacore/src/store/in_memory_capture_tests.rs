use super::*;

#[tokio::test]
async fn retained_capture_and_receipts_are_reported_even_after_reset_and_retry_does_not_grow() {
    let backend = InMemoryBackend::with_app_state_journal();
    let before = backend.resource_report().await.memory_bytes.unwrap();
    let commit = AppStateCommitV1 {
        collection: "regular".into(),
        expected: backend.app_state_checkpoint_v1("regular").await.unwrap(),
        write: AppStateWriteV1::Replace {
            reason: AppStateReplaceReasonV1::Snapshot,
            state: HashState::default(),
            macs: vec![],
            mutations: vec![],
            source: AppStateSourceV1::SnapshotProto(vec![7; 32 * 1024]),
            complete: false,
        },
    };
    let receipt = commit_app_state_checked_v1(&backend, &commit)
        .await
        .unwrap();
    let captured = backend.resource_report().await.memory_bytes.unwrap();
    assert!(
        captured >= before + 32 * 1024,
        "journal payload must contribute even with no MAC rows"
    );
    assert_eq!(
        backend.commit_app_state_v1(&commit).await.unwrap().token,
        receipt.token
    );
    assert_eq!(
        backend.resource_report().await.memory_bytes.unwrap(),
        captured,
        "identical receipt retry allocates no retained capture"
    );
    commit_app_state_checked_v1(
        &backend,
        &AppStateCommitV1 {
            collection: "regular".into(),
            expected: receipt,
            write: AppStateWriteV1::Reset,
        },
    )
    .await
    .unwrap();
    assert!(backend.get_version("regular").await.unwrap().is_none());
    assert!(
        backend.resource_report().await.memory_bytes.unwrap() >= before + 32 * 1024,
        "reset must still report retained custody/receipt buffers"
    );
}

#[tokio::test]
async fn atomic_reset_receipt_is_stable_and_old_token_cannot_pass_cas() {
    let backend = InMemoryBackend::with_app_state_journal();
    let initial = backend.app_state_checkpoint_v1("regular").await.unwrap();
    let commit = AppStateCommitV1 {
        collection: "regular".into(),
        expected: initial.clone(),
        write: AppStateWriteV1::Reset,
    };
    let receipt = commit_app_state_checked_v1(&backend, &commit)
        .await
        .unwrap();
    assert_ne!(receipt.token, initial.token);
    assert_eq!(
        backend.commit_app_state_v1(&commit).await.unwrap().token,
        receipt.token
    );
    let changed = AppStateCommitV1 {
        write: AppStateWriteV1::PageEnd {
            state: HashState::default(),
            at_head: true,
        },
        ..commit
    };
    assert!(matches!(
        backend.commit_app_state_v1(&changed).await,
        Err(crate::store::error::StoreError::AppStateCaptureConflict)
    ));
    assert_eq!(backend.state.lock().await.capture_journal.len(), 1);
    let other = InMemoryBackend::with_app_state_journal();
    assert_ne!(
        initial.token,
        other
            .app_state_checkpoint_v1("regular")
            .await
            .unwrap()
            .token
    );
    assert_ne!(
        initial.token,
        backend
            .app_state_checkpoint_v1("critical")
            .await
            .unwrap()
            .token
    );
}

#[tokio::test]
async fn page_end_cannot_invent_baseline_and_raw_writes_are_rejected() {
    let backend = InMemoryBackend::with_app_state_journal();
    let initial = backend.app_state_checkpoint_v1("regular").await.unwrap();
    let commit = AppStateCommitV1 {
        collection: "regular".into(),
        expected: initial.clone(),
        write: AppStateWriteV1::PageEnd {
            state: HashState::default(),
            at_head: true,
        },
    };
    assert!(matches!(
        backend.commit_app_state_v1(&commit).await,
        Err(crate::store::error::StoreError::AppStateCaptureInvalidEnvelope)
    ));
    assert!(matches!(
        backend.set_version("regular", HashState::default()).await,
        Err(crate::store::error::StoreError::AppStateCaptureUnsupported)
    ));
    assert_eq!(
        backend
            .app_state_checkpoint_v1("regular")
            .await
            .unwrap()
            .token,
        initial.token
    );
    assert!(backend.state.lock().await.capture_journal.is_empty());
}
