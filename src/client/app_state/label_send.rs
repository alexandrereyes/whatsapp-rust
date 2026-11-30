use super::*;

#[cfg(test)]
#[path = "label_send_tests.rs"]
mod label_send_tests;

fn label_send_verdict(node: &Node) -> crate::features::LabelSendOutcome {
    use crate::features::LabelSendOutcome as Outcome;
    if node.tag != "iq" || node.attrs.get("type").is_none_or(|v| v != "result") {
        return Outcome::Uncertain;
    }
    // Explicit protocol rule: a valid IQ result without collection verdict is
    // accepted. A present but unreadable/mismatched verdict is never success.
    let Some(collection) = node.get_optional_child_by_tag(&["sync", "collection"]) else {
        return Outcome::Accepted;
    };
    if collection.attrs().optional_string("name").as_deref() != Some("regular") {
        return Outcome::Uncertain;
    }
    if collection.attrs().optional_string("type").as_deref() == Some("error") {
        let code = collection
            .get_optional_child_by_tag(&["error"])
            .and_then(|error| {
                error
                    .attrs()
                    .optional_string("code")
                    .and_then(|code| code.parse::<u16>().ok())
            });
        // Only 409 has a demonstrated collection-conflict/no-apply contract.
        // Other codes (including 400 and 5xx) retain the reservation as uncertain.
        return if code == Some(409) {
            Outcome::Rejected
        } else {
            Outcome::Uncertain
        };
    }
    // The general sync parser ignores unknown child shapes. A send verdict must
    // not turn ignored/malformed content into an empty successful collection.
    if collection.attrs().optional_string("type").is_some() {
        return Outcome::Uncertain;
    }
    if let Some(content) = &collection.content {
        let wacore_binary::NodeContent::Nodes(children) = content else {
            return Outcome::Uncertain;
        };
        for child in children {
            match child.tag.as_ref() {
                "snapshot" => {} // decoder below validates its bytes
                "patches" => {
                    let Some(patches) = child.children() else {
                        return Outcome::Uncertain;
                    };
                    if patches.iter().any(|patch| {
                        patch.tag != "patch"
                            || !matches!(&patch.content, Some(wacore_binary::NodeContent::Bytes(_)))
                    }) {
                        return Outcome::Uncertain;
                    }
                }
                _ => return Outcome::Uncertain,
            }
        }
    }
    match wacore::appstate::patch_decode::parse_patch_list(node) {
        Ok(list) if list.name == WAPatchName::Regular => {
            if list.error.is_some() {
                Outcome::Uncertain
            } else {
                Outcome::Accepted
            }
        }
        _ => Outcome::Uncertain,
    }
}

impl Client {
    /// One label attempt against exactly the certified base supplied by the
    /// application. The callback validates its binding and durably authorizes
    /// dispatch while send -> collection locks are held; no TX spans send_iq.
    pub async fn send_label_action_once<F, Fut>(
        &self,
        expected: &wacore::store::traits::AppStateCheckpointV1,
        schema: &crate::schemas::Schema,
        index_args: &[&str],
        value: &wa::SyncActionValue,
        before_send: F,
    ) -> crate::features::LabelSendOutcome
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = bool>,
    {
        use crate::features::LabelSendOutcome as Outcome;
        use crate::features::chat_actions::build_action_index;
        use rand::Rng;
        let edit = schema.key == crate::schemas::LABEL_EDIT.key;
        let link = schema.key == crate::schemas::LABEL_JID.key;
        if (!edit && !link)
            || (edit && value.label_edit_action.is_unset())
            || (link && value.label_association_action.is_unset())
        {
            return Outcome::NotSent;
        }
        let schema = if edit {
            &crate::schemas::LABEL_EDIT
        } else {
            &crate::schemas::LABEL_JID
        };
        let Ok(index) = build_action_index(schema, index_args) else {
            return Outcome::NotSent;
        };
        let Ok(authoritative) = self.authoritative_app_state() else {
            return Outcome::NotSent;
        };
        let scope = self.sync_scope(None);
        let _send = self.app_state_send_lock.lock().await;
        let _collection = self
            .app_state_syncing
            .begin(WAPatchName::Regular, SyncHolder::PatchSend)
            .await;
        let proc = self.get_app_state_processor();
        let prepared = async {
            self.admits(scope).map_err(|_| ())?;
            expected.require_atomic_token().map_err(|_| ())?;
            let current = proc
                .backend
                .app_state_checkpoint_v1("regular")
                .await
                .map_err(|_| ())?;
            current.require_atomic_token().map_err(|_| ())?;
            if current.token != expected.token
                || serde_json::to_value(&current.state).map_err(|_| ())?
                    != serde_json::to_value(&expected.state).map_err(|_| ())?
                || !current.state.as_ref().is_some_and(|s| s.bootstrapped)
            {
                return Err(());
            }
            let key_id = proc
                .backend
                .get_latest_sync_key_id()
                .await
                .map_err(|_| ())?
                .ok_or(())?;
            let keys = proc.get_app_state_key(&key_id).await.map_err(|_| ())?;
            let mut iv = [0u8; 16];
            rand::make_rng::<rand::rngs::StdRng>().fill_bytes(&mut iv);
            let (mutation, _) = wacore::appstate::encode::encode_record(
                wa::syncd_mutation::SyncdOperation::SET,
                &index,
                value,
                &keys,
                &key_id,
                &iv,
                schema.version as i32,
            );
            proc.build_patch("regular", vec![mutation])
                .await
                .map_err(|_| ())
        }
        .await;
        let Ok((patch, version)) = prepared else {
            return Outcome::NotSent;
        };
        let Ok(iq) = app_state_patch_iq("regular", version, patch, authoritative) else {
            return Outcome::NotSent;
        };
        if !before_send().await || self.admits(scope).is_err() {
            return Outcome::NotSent;
        }
        // No error from inside send_iq proves non-transmission, including
        // NotConnected during shutdown. No catch/rebuild/resend branch.
        match self.send_iq(iq).await {
            Ok(response) => label_send_verdict(&response.get().to_owned()),
            Err(_) => Outcome::Uncertain,
        }
    }
}
