use super::*;

pub(super) fn memory_checkpoint(s: &InMemoryState, name: &str) -> AppStateCheckpointV1 {
    let mut token = s.capture_namespace.to_be_bytes().to_vec();
    token.extend_from_slice(name.as_bytes());
    token.extend_from_slice(
        &s.capture_revisions
            .get(name)
            .copied()
            .unwrap_or(0)
            .to_be_bytes(),
    );
    AppStateCheckpointV1 {
        state: s.versions.get(name).cloned(),
        token: Some(AppStateStoreTokenV1(token)),
    }
}

pub(super) fn memory_insert_mac(s: &mut InMemoryState, name: &str, mac: &AppStateMutationMAC) {
    s.mutation_macs.insert(
        MutationMacKey {
            collection: name.into(),
            index_mac: mac.index_mac.as_slice().into(),
        },
        mac.value_mac.as_slice().into(),
    );
}

pub(super) fn memory_state_value(state: &Option<HashState>) -> serde_json::Value {
    // JSON object equality is independent of HashMap iteration order.
    serde_json::to_value(state).expect("HashState contains only JSON-representable fields")
}

// Local accounting for the capture buffers introduced by AtomicJournalV1.
// Capacities count owned storage; protobuf dynamic payload uses encoded length
// as an estimate (not allocator-exact), like the existing SDK message metric.
pub(super) fn capture_memory(s: &InMemoryState) -> (usize, u64) {
    fn state_heap(s: &HashState) -> usize {
        table_bytes(&s.index_value_map)
            + s.index_value_map
                .iter()
                .map(|(k, v)| k.capacity() + v.capacity())
                .sum::<usize>()
    }
    fn checkpoint_heap(c: &AppStateCheckpointV1) -> usize {
        c.state.as_ref().map_or(0, state_heap) + c.token.as_ref().map_or(0, |t| t.0.capacity())
    }
    fn json_heap(v: &serde_json::Value) -> usize {
        match v {
            serde_json::Value::String(s) => s.capacity(),
            serde_json::Value::Array(v) => {
                v.capacity() * size_of::<serde_json::Value>()
                    + v.iter().map(json_heap).sum::<usize>()
            }
            serde_json::Value::Object(m) => {
                m.len() * size_of::<(String, serde_json::Value)>()
                    + m.iter()
                        .map(|(k, v)| k.capacity() + json_heap(v))
                        .sum::<usize>()
            }
            _ => 0,
        }
    }
    fn mac_heap(m: &Vec<AppStateMutationMAC>) -> usize {
        m.capacity() * size_of::<AppStateMutationMAC>()
            + m.iter()
                .map(|m| m.index_mac.capacity() + m.value_mac.capacity())
                .sum::<usize>()
    }
    fn mutation_heap(m: &Vec<crate::appstate::Mutation>) -> usize {
        use buffa::Message;
        m.capacity() * size_of::<crate::appstate::Mutation>()
            + m.iter()
                .map(|m| {
                    m.index.capacity() * size_of::<String>()
                        + m.index.iter().map(String::capacity).sum::<usize>()
                        + m.action_value
                            .as_ref()
                            .map_or(0, |a| a.encoded_len() as usize)
                })
                .sum::<usize>()
    }
    fn source_heap(s: &AppStateSourceV1) -> usize {
        match s {
            AppStateSourceV1::None => 0,
            AppStateSourceV1::SnapshotProto(v)
            | AppStateSourceV1::PatchProto(v)
            | AppStateSourceV1::PeerRecoveryProto(v) => v.capacity(),
        }
    }
    let rows = (s.capture_revisions.len()
        + s.capture_known.len()
        + s.capture_head.len()
        + s.capture_journal.len()
        + s.capture_receipts.len()) as u64;
    let mut bytes = table_bytes(&s.capture_revisions)
        + s.capture_revisions
            .keys()
            .map(String::capacity)
            .sum::<usize>()
        + table_bytes(&s.capture_known)
        + s.capture_known.keys().map(String::capacity).sum::<usize>()
        + table_bytes(&s.capture_head)
        + s.capture_head.keys().map(String::capacity).sum::<usize>()
        + s.capture_journal.capacity() * size_of::<AppStateCommitV1>()
        + table_bytes(&s.capture_receipts);
    for commit in &s.capture_journal {
        bytes += commit.collection.capacity() + checkpoint_heap(&commit.expected);
        bytes += match &commit.write {
            AppStateWriteV1::Reset => 0,
            AppStateWriteV1::Replace {
                state,
                macs,
                mutations,
                source,
                ..
            } => {
                state_heap(state) + mac_heap(macs) + mutation_heap(mutations) + source_heap(source)
            }
            AppStateWriteV1::Patch {
                state,
                removed_index_macs,
                added,
                mutations,
                source,
            } => {
                state_heap(state)
                    + removed_index_macs.capacity() * size_of::<Vec<u8>>()
                    + removed_index_macs.iter().map(Vec::capacity).sum::<usize>()
                    + mac_heap(added)
                    + mutation_heap(mutations)
                    + source_heap(source)
            }
            AppStateWriteV1::PageEnd { state, .. } => state_heap(state),
        };
    }
    for ((collection, token), (fingerprint, receipt)) in &s.capture_receipts {
        bytes += collection.capacity()
            + token.capacity()
            + json_heap(fingerprint)
            + checkpoint_heap(receipt);
    }
    (bytes, rows)
}

pub(super) fn memory_capture_value(commit: &AppStateCommitV1) -> serde_json::Value {
    use serde_json::json;
    fn mutations(ms: &[crate::appstate::Mutation]) -> serde_json::Value {
        json!(
            ms.iter()
                .map(|m| json!([
                    m.index,
                    m.operation as i32,
                    m.action_value
                        .as_ref()
                        .map(waproto::codec::sync_action_value_to_vec)
                ]))
                .collect::<Vec<_>>()
        )
    }
    fn source(s: &AppStateSourceV1) -> serde_json::Value {
        match s {
            AppStateSourceV1::None => json!([0]),
            AppStateSourceV1::SnapshotProto(b) => json!([1, b]),
            AppStateSourceV1::PatchProto(b) => json!([2, b]),
            AppStateSourceV1::PeerRecoveryProto(b) => json!([3, b]),
        }
    }
    let write = match &commit.write {
        AppStateWriteV1::Reset => json!([0]),
        AppStateWriteV1::Replace {
            reason,
            state,
            macs,
            mutations: ms,
            source: s,
            complete,
        } => json!([
            1,
            *reason as u8,
            memory_state_value(&Some(state.clone())),
            macs,
            mutations(ms),
            source(s),
            complete
        ]),
        AppStateWriteV1::Patch {
            state,
            removed_index_macs,
            added,
            mutations: ms,
            source: s,
        } => json!([
            2,
            memory_state_value(&Some(state.clone())),
            removed_index_macs,
            added,
            mutations(ms),
            source(s)
        ]),
        AppStateWriteV1::PageEnd { state, at_head } => {
            json!([3, memory_state_value(&Some(state.clone())), at_head])
        }
    };
    json!([
        commit.collection,
        commit.expected.token.as_ref().map(|t| &t.0),
        memory_state_value(&commit.expected.state),
        write
    ])
}
