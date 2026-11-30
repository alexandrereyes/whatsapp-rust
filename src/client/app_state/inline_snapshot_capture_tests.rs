use super::*;

#[tokio::test]
async fn conflict_absorbs_inline_only_snapshot_without_network_fallback() {
    use wacore::appstate::patch_decode::{PatchList, WAPatchName};
    use wacore::appstate::{expand_app_state_keys, hash::HashState};
    use wacore::store::traits::AppStateSyncKey;
    use waproto::whatsapp as wa;

    let (client, _transport) = crate::test_utils::create_iq_test_client_with_backend(Arc::new(
        wacore::store::InMemoryBackend::with_app_state_journal(),
    ))
    .await;
    let backend = client.persistence_manager.backend();
    let key_id = vec![3; 4];
    let key_data = vec![5; 32];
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
    let events = Arc::new(crate::test_utils::TestEventCollector::default());
    let _subscription = client.core.event_bus.subscribe_handler(events.clone());
    let value = waproto::proto!(wa::SyncActionValue {
        timestamp: Some(1_700_000_000_000),
        archive_chat_action: Some(waproto::proto!(wa::sync_action_value::ArchiveChatAction {
            archived: Some(true)
        }))
        .into(),
    });
    let (mutation, mac) = wacore::appstate::encode::encode_record(
        wa::syncd_mutation::SyncdOperation::Set,
        br#"["archive","123@lid"]"#,
        &value,
        &keys,
        &key_id,
        &[2; 16],
        3,
    );
    let mut state = HashState {
        version: 10,
        ..Default::default()
    };
    wacore::appstate::WAPATCH_INTEGRITY.subtract_then_add_in_place(
        &mut state.hash,
        &[] as &[&[u8]],
        &[mac],
    );
    let list = PatchList {
        name: WAPatchName::RegularLow,
        has_more_patches: false,
        patches: vec![],
        snapshot_ref: None,
        snapshot: Some(waproto::proto!(wa::SyncdSnapshot {
            records: vec![mutation.record.unwrap()],
            version: buffa::MessageField::some(waproto::proto!(wa::SyncdVersion {
                version: Some(10)
            })),
            key_id: buffa::MessageField::some(waproto::proto!(wa::KeyId { id: Some(key_id) })),
            mac: Some(state.generate_snapshot_mac("regular_low", &keys.snapshot_mac)),
            ..Default::default()
        })),
        error: None,
    };
    // No fallback collection: the old inline-only predicate returns Failed
    // immediately instead of hiding the missed snapshot behind another IQ.
    let outcome = client
        .absorb_conflicting_patches("regular_low", None, list, false, false)
        .await;
    assert!(matches!(outcome, Recovery::Recovered));
    assert_eq!(
        backend
            .get_version("regular_low")
            .await
            .unwrap()
            .unwrap()
            .version,
        10
    );
    assert!(
        matches!(events.events().as_slice(), [event] if matches!(event.as_ref(), Event::ArchiveUpdate(a) if a.jid.to_string() == "123@lid" && a.action.archived == Some(true)))
    );
}
