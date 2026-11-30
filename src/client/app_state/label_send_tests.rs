use super::*;
use crate::features::LabelSendOutcome;
use wacore::store::app_state_fixture::AppStateFixture;

async fn client() -> (
    Arc<Client>,
    Arc<crate::transport::mock::CapturingMockTransport>,
) {
    crate::test_utils::create_iq_test_client_with_backend(Arc::new(
        wacore::store::InMemoryBackend::with_app_state_journal(),
    ))
    .await
}

#[test]
fn label_verdict_does_not_invent_acceptance_for_malformed_or_mismatched_collection() {
    let result = NodeBuilder::new("iq").attr("type", "result").build();
    assert_eq!(label_send_verdict(&result), LabelSendOutcome::Accepted);
    for name in ["regular_low", ""] {
        let result = NodeBuilder::new("iq")
            .attr("type", "result")
            .children([NodeBuilder::new("sync")
                .children([NodeBuilder::new("collection").attr("name", name).build()])
                .build()])
            .build();
        assert_eq!(label_send_verdict(&result), LabelSendOutcome::Uncertain);
    }
    let malformed = NodeBuilder::new("iq")
        .attr("type", "result")
        .children([NodeBuilder::new("sync")
            .children([NodeBuilder::new("collection")
                .attr("name", "regular")
                .children([NodeBuilder::new("patch").bytes(vec![255]).build()])
                .build()])
            .build()])
        .build();
    assert_eq!(label_send_verdict(&malformed), LabelSendOutcome::Uncertain);
    for code in ["", "garbage", "0", "400", "404", "500", "503", "599", "999"] {
        let malformed = NodeBuilder::new("iq")
            .attr("type", "result")
            .children([NodeBuilder::new("sync")
                .children([NodeBuilder::new("collection")
                    .attr("name", "regular")
                    .attr("type", "error")
                    .children([NodeBuilder::new("error").attr("code", code).build()])
                    .build()])
                .build()])
            .build();
        assert_eq!(label_send_verdict(&malformed), LabelSendOutcome::Uncertain);
    }
}

fn value() -> wa::SyncActionValue {
    waproto::proto!(wa::SyncActionValue {
        timestamp: Some(10),
        label_edit_action: Some(waproto::proto!(wa::sync_action_value::LabelEditAction {
            name: Some("test".into()),
            color: Some(1),
            ..Default::default()
        }))
        .into(),
        ..Default::default()
    })
}

async fn seed(client: &Client) {
    let backend = client.persistence_manager.backend();
    backend
        .set_sync_key(
            b"label-key",
            wacore::store::traits::AppStateSyncKey {
                key_data: vec![5; 32],
                ..Default::default()
            },
        )
        .await
        .unwrap();
    backend
        .fixture_set_version(
            "regular",
            wacore::appstate::hash::HashState {
                version: 7,
                bootstrapped: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    client.set_logged_in_for_test(true, Ordering::Relaxed);
    client.authenticated_generation.store(
        client.connection_generation.load(Ordering::SeqCst),
        Ordering::SeqCst,
    );
}

#[tokio::test]
async fn label_checkpoint_drift_does_not_authorize_dispatch() {
    let (client, transport) = client().await;
    seed(&client).await;
    let backend = client.persistence_manager.backend();
    let expected = backend.app_state_checkpoint_v1("regular").await.unwrap();
    backend
        .fixture_set_version(
            "regular",
            wacore::appstate::hash::HashState {
                version: 8,
                bootstrapped: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let result = client
        .send_label_action_once(
            &expected,
            &crate::schemas::LABEL_EDIT,
            &["1"],
            &value(),
            || async { panic!("drift must stop before dispatch") },
        )
        .await;
    assert_eq!(result, LabelSendOutcome::NotSent);
    assert_eq!(transport.sent_count(), 0);
}

#[tokio::test]
async fn label_conflict_is_one_send_without_reapply_or_resync() {
    let (client, transport) = client().await;
    seed(&client).await;
    let expected = client
        .persistence_manager
        .backend()
        .app_state_checkpoint_v1("regular")
        .await
        .unwrap();
    let sender = client.clone();
    let send = tokio::spawn(async move {
        sender
            .send_label_action_once(
                &expected,
                &crate::schemas::LABEL_EDIT,
                &["1"],
                &value(),
                || async { true },
            )
            .await
    });
    let node = crate::test_utils::decode_sent_iq(&transport, 0).await;
    let id = node
        .get()
        .attrs()
        .optional_string("id")
        .unwrap()
        .into_owned();
    let response = NodeBuilder::new("iq")
        .attr("type", "result")
        .attr("id", &id)
        .attr("from", "s.whatsapp.net")
        .children([NodeBuilder::new("sync")
            .children([NodeBuilder::new("collection")
                .attr("name", "regular")
                .attr("type", "error")
                .children([NodeBuilder::new("error").attr("code", "409").build()])
                .build()])
            .build()])
        .build();
    crate::test_utils::answer_iq(&client, &id, &response).await;
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), send)
            .await
            .unwrap()
            .unwrap(),
        LabelSendOutcome::Rejected
    );
    assert!(
        tokio::time::timeout(
            Duration::from_millis(20),
            crate::test_utils::decode_sent_iq(&transport, 1)
        )
        .await
        .is_err()
    );
}

#[tokio::test]
async fn label_shutdown_after_frame_is_uncertain() {
    let (client, transport) = client().await;
    seed(&client).await;
    let expected = client
        .persistence_manager
        .backend()
        .app_state_checkpoint_v1("regular")
        .await
        .unwrap();
    let sender = client.clone();
    let send = tokio::spawn(async move {
        sender
            .send_label_action_once(
                &expected,
                &crate::schemas::LABEL_EDIT,
                &["1"],
                &value(),
                || async { true },
            )
            .await
    });
    crate::test_utils::decode_sent_iq(&transport, 0).await;
    client.signal_shutdown_sync();
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), send)
            .await
            .unwrap()
            .unwrap(),
        LabelSendOutcome::Uncertain
    );
}

#[tokio::test]
async fn label_acceptance_finishes_without_waiting_for_resync() {
    let (client, transport) = client().await;
    seed(&client).await;
    let expected = client
        .persistence_manager
        .backend()
        .app_state_checkpoint_v1("regular")
        .await
        .unwrap();
    let sender = client.clone();
    let send = tokio::spawn(async move {
        sender
            .send_label_action_once(
                &expected,
                &crate::schemas::LABEL_EDIT,
                &["1"],
                &value(),
                || async { true },
            )
            .await
    });
    let node = crate::test_utils::decode_sent_iq(&transport, 0).await;
    let id = node
        .get()
        .attrs()
        .optional_string("id")
        .unwrap()
        .into_owned();
    let response = NodeBuilder::new("iq")
        .attr("type", "result")
        .attr("id", &id)
        .attr("from", "s.whatsapp.net")
        .build();
    crate::test_utils::answer_iq(&client, &id, &response).await;
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), send)
            .await
            .unwrap()
            .unwrap(),
        LabelSendOutcome::Accepted
    );
    assert!(
        tokio::time::timeout(
            Duration::from_millis(20),
            crate::test_utils::decode_sent_iq(&transport, 1)
        )
        .await
        .is_err()
    );
}
