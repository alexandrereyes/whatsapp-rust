// Included inside appstate_sync::tests to share the protocol fixture backend.
mod atomic_capture_tests {
    use super::*;
    use std::collections::BTreeMap;
    use wacore::store::error::StoreError;
    use wacore::store::traits::{
        AppStateCheckpointV1, AppStateCommitV1, AppStateReplaceReasonV1, AppStateSourceV1,
        AppStateStoreTokenV1, AppStateWriteV1, commit_app_state_checked_v1,
    };

    /// One mutex is the transaction boundary. Faults occur AFTER staging all
    /// effects but BEFORE publishing them, not before the code under test runs.
    /// This is a contract fake, not a production storage implementation.
    #[derive(Default, Clone)]
    pub(super) struct AtomicState {
        pub(super) versions: HashMap<String, HashState>,
        pub(super) macs: HashMap<(String, Vec<u8>), Vec<u8>>,
        revisions: HashMap<String, u64>,
        epochs: HashMap<String, u64>,
        known: HashMap<String, bool>,
        head: HashMap<String, bool>,
        journal: Vec<AppStateCommitV1>,
        receipts: HashMap<(String, Vec<u8>), (Vec<u8>, AppStateCheckpointV1)>,
        fail_on: Option<usize>,
        lose_reply: bool,
        unsupported: bool,
    }

    fn io_fault() -> StoreError {
        StoreError::Io(std::io::Error::other("injected atomic capture failure"))
    }

    fn state_value(state: &Option<HashState>) -> serde_json::Value {
        state.as_ref().map_or(serde_json::Value::Null, |s| {
            let sorted: BTreeMap<_, _> = s.index_value_map.iter().collect();
            serde_json::json!([
                s.version,
                s.hash.to_vec(),
                sorted,
                s.bootstrapped,
                s.mac_mismatch_fatal
            ])
        })
    }

    fn mutation_values(mutations: &[Mutation]) -> serde_json::Value {
        serde_json::Value::Array(
            mutations
                .iter()
                .map(|m| {
                    serde_json::json!([
                        m.index,
                        m.operation as i32,
                        m.action_value.as_ref().map(|value| value.encode_to_vec())
                    ])
                })
                .collect(),
        )
    }

    fn source_value(source: &AppStateSourceV1) -> serde_json::Value {
        match source {
            AppStateSourceV1::None => serde_json::json!([0]),
            AppStateSourceV1::SnapshotProto(bytes) => serde_json::json!([1, bytes]),
            AppStateSourceV1::PatchProto(bytes) => serde_json::json!([2, bytes]),
            AppStateSourceV1::PeerRecoveryProto(bytes) => serde_json::json!([3, bytes]),
        }
    }

    fn fingerprint(commit: &AppStateCommitV1) -> Vec<u8> {
        let write = match &commit.write {
            AppStateWriteV1::Reset => serde_json::json!([0]),
            AppStateWriteV1::Replace {
                reason,
                state,
                macs,
                mutations,
                source,
                complete,
            } => {
                let reason = match reason {
                    AppStateReplaceReasonV1::Snapshot => 0,
                    AppStateReplaceReasonV1::PeerRecovery => 1,
                    AppStateReplaceReasonV1::Genesis => 2,
                    AppStateReplaceReasonV1::EmptyBootstrap => 3,
                };
                serde_json::json!([
                    1,
                    reason,
                    state_value(&Some(state.clone())),
                    macs,
                    mutation_values(mutations),
                    source_value(source),
                    complete
                ])
            }
            AppStateWriteV1::Patch {
                state,
                removed_index_macs,
                added,
                mutations,
                source,
            } => {
                serde_json::json!([
                    2,
                    state_value(&Some(state.clone())),
                    removed_index_macs,
                    added,
                    mutation_values(mutations),
                    source_value(source)
                ])
            }
            AppStateWriteV1::PageEnd { state, at_head } => {
                serde_json::json!([3, state_value(&Some(state.clone())), at_head])
            }
        };
        serde_json::to_vec(&serde_json::json!([
            commit.collection,
            commit.expected.token.as_ref().map(|t| &t.0),
            state_value(&commit.expected.state),
            write
        ]))
        .unwrap()
    }

    impl AtomicState {
        pub(super) fn checkpoint(&self, name: &str) -> AppStateCheckpointV1 {
            AppStateCheckpointV1 {
                state: self.versions.get(name).cloned(),
                token: Some(AppStateStoreTokenV1(
                    self.revisions
                        .get(name)
                        .copied()
                        .unwrap_or(0)
                        .to_be_bytes()
                        .to_vec(),
                )),
            }
        }

        pub(super) fn commit(
            &mut self,
            commit: &AppStateCommitV1,
        ) -> StoreResult<AppStateCheckpointV1> {
            if self.unsupported {
                return Err(StoreError::AppStateCaptureUnsupported);
            }
            commit.expected.require_atomic_token()?;
            let token = commit.expected.token.as_ref().unwrap().0.clone();
            let key = (commit.collection.clone(), token);
            let digest = fingerprint(commit);
            if let Some((old, receipt)) = self.receipts.get(&key) {
                return if old == &digest {
                    Ok(receipt.clone())
                } else {
                    Err(StoreError::AppStateCaptureConflict)
                };
            }
            let current = self.checkpoint(&commit.collection);
            if current.token != commit.expected.token
                || state_value(&current.state) != state_value(&commit.expected.state)
            {
                return Err(StoreError::AppStateCaptureConflict);
            }
            let name = &commit.collection;
            let mut staged = self.clone();
            match &commit.write {
                AppStateWriteV1::Reset => {
                    staged.versions.remove(name);
                    staged.macs.retain(|(collection, _), _| collection != name);
                    *staged.epochs.entry(name.clone()).or_default() += 1;
                    staged.known.insert(name.clone(), false);
                    staged.head.insert(name.clone(), false);
                }
                AppStateWriteV1::Replace {
                    state,
                    macs,
                    complete,
                    ..
                } => {
                    staged.macs.retain(|(collection, _), _| collection != name);
                    for mac in macs {
                        staged
                            .macs
                            .insert((name.clone(), mac.index_mac.clone()), mac.value_mac.clone());
                    }
                    staged.versions.insert(name.clone(), state.clone());
                    *staged.epochs.entry(name.clone()).or_default() += 1;
                    staged.known.insert(name.clone(), true);
                    staged.head.insert(name.clone(), *complete);
                }
                AppStateWriteV1::Patch {
                    state,
                    removed_index_macs,
                    added,
                    ..
                } => {
                    for mac in removed_index_macs {
                        staged.macs.remove(&(name.clone(), mac.clone()));
                    }
                    for mac in added {
                        staged
                            .macs
                            .insert((name.clone(), mac.index_mac.clone()), mac.value_mac.clone());
                    }
                    staged.versions.insert(name.clone(), state.clone());
                    staged.head.insert(name.clone(), false);
                }
                AppStateWriteV1::PageEnd { state, at_head } => {
                    staged.versions.insert(name.clone(), state.clone());
                    staged.head.insert(
                        name.clone(),
                        *at_head && staged.known.get(name) == Some(&true),
                    );
                }
            }
            *staged.revisions.entry(name.clone()).or_default() += 1;
            staged.journal.push(commit.clone());
            let receipt = staged.checkpoint(name);
            staged.receipts.insert(key, (digest, receipt.clone()));
            if self.fail_on == Some(staged.journal.len()) {
                return Err(io_fault());
            }
            let lose_reply = staged.lose_reply;
            staged.lose_reply = false;
            *self = staged;
            if lose_reply {
                Err(io_fault())
            } else {
                Ok(receipt)
            }
        }
    }

    fn setup() -> (Arc<MockBackend>, AppStateProcessor) {
        let backend = Arc::new(MockBackend {
            atomic: Some(Arc::new(Mutex::new(AtomicState::default()))),
            ..Default::default()
        });
        let processor =
            AppStateProcessor::new(backend.clone(), Arc::new(crate::runtime_impl::TokioRuntime));
        (backend, processor)
    }

    async fn seed(backend: &MockBackend, version: u64) {
        let mut db = backend.atomic.as_ref().unwrap().lock().await;
        db.versions.insert(
            "regular".into(),
            HashState {
                version,
                hash: [7; 128],
                bootstrapped: true,
                ..Default::default()
            },
        );
        db.known.insert("regular".into(), true);
        db.head.insert("regular".into(), true);
        db.macs.insert(("regular".into(), vec![9; 32]), vec![8; 32]);
    }

    fn patch(version: u64) -> wa::SyncdPatch {
        waproto::proto!(wa::SyncdPatch {
            version: buffa::MessageField::some(waproto::proto!(wa::SyncdVersion {
                version: Some(version),
            })),
            ..Default::default()
        })
    }

    fn snapshot(version: u64) -> wa::SyncdSnapshot {
        waproto::proto!(wa::SyncdSnapshot {
            version: buffa::MessageField::some(waproto::proto!(wa::SyncdVersion {
                version: Some(version),
            })),
            ..Default::default()
        })
    }

    fn page(patches: Vec<wa::SyncdPatch>) -> PatchList {
        PatchList {
            patches,
            ..tip_answer(WAPatchName::Regular)
        }
    }

    #[tokio::test]
    async fn capture_failure_after_staging_preserves_cursor_macs_and_journal() {
        let (backend, processor) = setup();
        seed(&backend, 7).await;
        backend.atomic.as_ref().unwrap().lock().await.fail_on = Some(1);
        let err = processor
            .process_patch_list(
                PatchList {
                    snapshot: Some(snapshot(10)),
                    ..page(vec![])
                },
                false,
            )
            .await
            .unwrap_err();
        assert!(matches!(
            err.kind(),
            wacore::appstate_sync::AppStateProcessingErrorKind::Store(StoreError::Io(_))
        ));
        let db = backend.atomic.as_ref().unwrap().lock().await;
        assert_eq!(db.versions["regular"].version, 7);
        assert_eq!(db.macs[&("regular".into(), vec![9; 32])], vec![8; 32]);
        assert!(db.journal.is_empty());
        assert_eq!(
            db.checkpoint("regular").token.unwrap().0,
            0u64.to_be_bytes()
        );
    }

    #[tokio::test]
    async fn partial_incremental_page_does_not_certify_previously_bootstrapped_collection() {
        let (backend, processor) = setup();
        seed(&backend, 7).await;
        backend.atomic.as_ref().unwrap().lock().await.fail_on = Some(2);
        processor
            .process_patch_list(page(vec![patch(8), patch(9)]), false)
            .await
            .unwrap_err();
        {
            let db = backend.atomic.as_ref().unwrap().lock().await;
            assert_eq!(db.versions["regular"].version, 8);
            assert!(db.versions["regular"].bootstrapped);
            assert!(!db.head["regular"]);
            assert_eq!(db.journal.len(), 1);
            assert!(matches!(db.journal[0].write, AppStateWriteV1::Patch { .. }));
        }
        // A new processor models losing every callback/volatile accumulator.
        backend.atomic.as_ref().unwrap().lock().await.fail_on = None;
        let resumed =
            AppStateProcessor::new(backend.clone(), Arc::new(crate::runtime_impl::TokioRuntime));
        resumed
            .process_patch_list(page(vec![patch(9)]), false)
            .await
            .unwrap();
        let db = backend.atomic.as_ref().unwrap().lock().await;
        assert_eq!(db.journal.len(), 3);
        assert!(matches!(
            db.journal[2].write,
            AppStateWriteV1::PageEnd { at_head: true, .. }
        ));
        assert!(db.head["regular"]);
    }

    #[tokio::test]
    async fn snapshot_then_invalid_patch_keeps_capture_without_bootstrap_completion() {
        let (backend, processor) = setup();
        processor
            .process_patch_list(
                PatchList {
                    snapshot: Some(snapshot(10)),
                    ..page(vec![patch(12)])
                },
                false,
            )
            .await
            .unwrap_err();
        let db = backend.atomic.as_ref().unwrap().lock().await;
        assert_eq!(db.versions["regular"].version, 10);
        assert!(!db.versions["regular"].bootstrapped);
        assert!(!db.head["regular"]);
        assert_eq!(db.journal.len(), 1);
        assert!(matches!(
            db.journal[0].write,
            AppStateWriteV1::Replace {
                reason: AppStateReplaceReasonV1::Snapshot,
                complete: false,
                ..
            }
        ));
    }

    #[tokio::test]
    async fn snapshot_pages_complete_only_after_the_terminal_marker() {
        let (backend, processor) = setup();
        processor
            .process_patch_list(
                PatchList {
                    snapshot: Some(snapshot(10)),
                    has_more_patches: true,
                    ..page(vec![])
                },
                false,
            )
            .await
            .unwrap();
        {
            let db = backend.atomic.as_ref().unwrap().lock().await;
            assert!(!db.head["regular"]);
            assert!(!db.versions["regular"].bootstrapped);
            assert!(matches!(
                db.journal[1].write,
                AppStateWriteV1::PageEnd { at_head: false, .. }
            ));
        }
        processor
            .process_patch_list(page(vec![patch(11)]), false)
            .await
            .unwrap();
        let db = backend.atomic.as_ref().unwrap().lock().await;
        assert!(db.head["regular"]);
        assert!(db.versions["regular"].bootstrapped);
        assert_eq!(db.journal.len(), 4);
    }

    #[tokio::test]
    async fn reset_changes_token_even_when_cursor_returns_to_absent_and_rejects_aba() {
        let (backend, _) = setup();
        let old = backend.app_state_checkpoint_v1("regular").await.unwrap();
        let reset = AppStateCommitV1 {
            collection: "regular".into(),
            expected: old.clone(),
            write: AppStateWriteV1::Reset,
        };
        let new = commit_app_state_checked_v1(backend.as_ref(), &reset)
            .await
            .unwrap();
        assert!(new.state.is_none());
        assert_ne!(new.token, old.token);
        let stale = AppStateCommitV1 {
            collection: "regular".into(),
            expected: old,
            write: AppStateWriteV1::PageEnd {
                state: HashState::default(),
                at_head: true,
            },
        };
        assert!(matches!(
            backend.commit_app_state_v1(&stale).await,
            Err(StoreError::AppStateCaptureConflict)
        ));
        let db = backend.atomic.as_ref().unwrap().lock().await;
        assert_eq!(db.journal.len(), 1);
        assert!(!db.head["regular"]);
    }

    #[tokio::test]
    async fn lost_commit_response_retries_identically_without_duplicate_capture() {
        let (backend, _) = setup();
        let commit = AppStateCommitV1 {
            collection: "regular".into(),
            expected: backend.app_state_checkpoint_v1("regular").await.unwrap(),
            write: AppStateWriteV1::Replace {
                reason: AppStateReplaceReasonV1::EmptyBootstrap,
                state: HashState::default(),
                macs: vec![],
                mutations: vec![],
                source: AppStateSourceV1::None,
                complete: false,
            },
        };
        backend.atomic.as_ref().unwrap().lock().await.lose_reply = true;
        assert!(matches!(
            backend.commit_app_state_v1(&commit).await,
            Err(StoreError::Io(_))
        ));
        let receipt = commit_app_state_checked_v1(backend.as_ref(), &commit)
            .await
            .unwrap();
        assert_eq!(
            receipt.token,
            backend
                .app_state_checkpoint_v1("regular")
                .await
                .unwrap()
                .token
        );
        let db = backend.atomic.as_ref().unwrap().lock().await;
        assert_eq!(db.journal.len(), 1);
        assert_eq!(db.revisions["regular"], 1);
        assert!(!db.head["regular"]);
    }

    #[tokio::test]
    async fn atomic_failure_never_falls_back() {
        let (backend, processor) = setup();
        backend.atomic.as_ref().unwrap().lock().await.unsupported = true;
        let err = processor
            .process_patch_list(page(vec![patch(1)]), false)
            .await
            .unwrap_err();
        assert!(matches!(
            err.kind(),
            wacore::appstate_sync::AppStateProcessingErrorKind::Store(StoreError::AppStateCaptureUnsupported)
        ));
        assert!(backend.get_version("regular").await.unwrap().is_none());
        assert!(
            backend
                .atomic
                .as_ref()
                .unwrap()
                .lock()
                .await
                .journal
                .is_empty()
        );
    }

    #[tokio::test]
    async fn unknown_feature_mutation_is_captured_before_dispatch_with_source_proto() {
        use wacore::appstate::encode::encode_record;
        let (backend, processor) = setup();
        let key_id = vec![4; 4];
        let key_data = vec![6; 32];
        backend
            .set_sync_key(
                &key_id,
                AppStateSyncKey {
                    key_data: key_data.clone(),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let keys = expand_app_state_keys(&key_data);
        let value = waproto::proto!(wa::SyncActionValue {
            timestamp: None,
            ..Default::default()
        });
        let (encoded, _) = encode_record(
            wa::syncd_mutation::SyncdOperation::SET,
            br#"["future_unknown_feature","7"]"#,
            &value,
            &keys,
            &key_id,
            &[1; 16],
            1,
        );
        let mut incoming = patch(1);
        incoming.mutations.push(encoded);
        let original = incoming.encode_to_vec();
        let (decoded, _, _) = processor
            .process_patch_list(page(vec![incoming]), false)
            .await
            .unwrap();
        assert_eq!(decoded[0].index, vec!["future_unknown_feature", "7"]);
        let db = backend.atomic.as_ref().unwrap().lock().await;
        let AppStateWriteV1::Replace {
            mutations,
            source,
            reason,
            ..
        } = &db.journal[0].write
        else {
            panic!("genesis replacement")
        };
        assert_eq!(*reason, AppStateReplaceReasonV1::Genesis);
        assert_eq!(mutations[0].index, decoded[0].index);
        assert!(
            mutations[0]
                .action_value
                .as_ref()
                .unwrap()
                .timestamp
                .is_none()
        );
        assert!(matches!(source, AppStateSourceV1::PatchProto(bytes) if bytes == &original));
        assert_eq!(db.macs.len(), 1);
        assert!(db.head["regular"]);
    }

    #[tokio::test]
    async fn recovery_captures_full_baseline_in_one_commit_and_failure_is_atomic() {
        let recovery = waproto::proto!(wa::SyncdSnapshotRecovery {
            collection_name: Some("regular".into()),
            version: buffa::MessageField::some(waproto::proto!(wa::SyncdVersion { version: Some(10) })),
            collection_lthash: Some(vec![0; 128]),
            ..Default::default()
        });
        let (backend, processor) = setup();
        seed(&backend, 7).await;
        backend.atomic.as_ref().unwrap().lock().await.fail_on = Some(1);
        processor
            .apply_snapshot_recovery(recovery.clone(), "regular", &|| true)
            .await
            .unwrap_err();
        assert_eq!(
            backend
                .get_version("regular")
                .await
                .unwrap()
                .unwrap()
                .version,
            7
        );
        backend.atomic.as_ref().unwrap().lock().await.fail_on = None;
        processor
            .apply_snapshot_recovery(recovery, "regular", &|| true)
            .await
            .unwrap();
        let db = backend.atomic.as_ref().unwrap().lock().await;
        assert_eq!(db.journal.len(), 1);
        assert!(db.macs.is_empty());
        assert!(db.head["regular"]);
        assert!(matches!(
            db.journal[0].write,
            AppStateWriteV1::Replace {
                reason: AppStateReplaceReasonV1::PeerRecovery,
                complete: true,
                ..
            }
        ));
    }

    #[tokio::test]
    async fn empty_bootstrap_requires_marker_and_missing_or_refused_pages_do_not_certify() {
        let (backend, processor) = setup();
        backend.atomic.as_ref().unwrap().lock().await.fail_on = Some(2);
        processor
            .process_patch_list(page(vec![]), false)
            .await
            .unwrap_err();
        {
            let db = backend.atomic.as_ref().unwrap().lock().await;
            assert_eq!(db.journal.len(), 1);
            assert!(!db.head["regular"]);
            assert!(!db.versions["regular"].bootstrapped);
        }
        backend.atomic.as_ref().unwrap().lock().await.fail_on = None;
        // A persisted empty baseline can be completed by a later empty answer.
        processor
            .process_patch_list(page(vec![]), false)
            .await
            .unwrap();
        assert!(backend.atomic.as_ref().unwrap().lock().await.head["regular"]);
        let mut first = page(vec![patch(1)]);
        first.has_more_patches = true;
        processor.process_patch_list(first, false).await.unwrap();
        {
            let db = backend.atomic.as_ref().unwrap().lock().await;
            assert_eq!(db.versions["regular"].version, 1);
            assert!(!db.versions["regular"].bootstrapped);
            assert!(!db.head["regular"]);
        }
        for missing in [false, true] {
            let (backend, processor) = setup();
            let mut answer = page(vec![]);
            if missing {
                answer.snapshot_ref = Some(wa::ExternalBlobReference::default());
            } else {
                answer.error = Some(CollectionSyncError::Retry {
                    code: 500,
                    text: String::new(),
                });
            }
            let _ = processor.process_patch_list(answer, false).await;
            assert!(
                backend
                    .atomic
                    .as_ref()
                    .unwrap()
                    .lock()
                    .await
                    .journal
                    .is_empty()
            );
        }
    }
}
