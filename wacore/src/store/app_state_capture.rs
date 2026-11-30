//! Versioned, opt-in atomic app-state capture contract.
//!
//! A backend advertising `AtomicJournalV1` must commit the protocol state,
//! mutation MACs and replayable envelope in ONE durability boundary. This is
//! not an event callback: a capture error must leave all three unchanged.
//! No application projection or application identifiers belong in this API.

use super::error::{Result, StoreError};
use crate::appstate::{Mutation, hash::HashState, processor::AppStateMutationMAC};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AppStateCaptureCapabilityV1 {
    /// The backend uses the original cursor/MAC protocol without a capture journal.
    Unsupported,
    /// Every protocol write is coupled to a replayable journal entry.
    AtomicJournalV1,
}

/// Opaque backend revision, scoped to its account and collection. It MUST
/// change on reset, including a reset of a missing version (ABA protection).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AppStateStoreTokenV1(pub Vec<u8>);

/// Read atomically with the token, including when the version is absent.
#[derive(Debug, Clone)]
pub struct AppStateCheckpointV1 {
    pub state: Option<HashState>,
    /// Required and nonempty. Missing tokens are invalid, including on first use.
    pub token: Option<AppStateStoreTokenV1>,
}

impl AppStateCheckpointV1 {
    pub fn require_atomic_token(&self) -> Result<()> {
        if self.token.as_ref().is_none_or(|token| token.0.is_empty()) {
            return Err(StoreError::AppStateCaptureInvalidEnvelope);
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AppStateReplaceReasonV1 {
    Snapshot,
    PeerRecovery,
    Genesis,
    EmptyBootstrap,
}

/// Re-encoded protobuf after external records have been inlined. These are
/// NOT necessarily the original network bytes. Unknown fields retained by the
/// protobuf decoder survive; fields already discarded by it cannot be restored.
#[derive(Debug, Clone)]
pub enum AppStateSourceV1 {
    SnapshotProto(Vec<u8>),
    PatchProto(Vec<u8>),
    PeerRecoveryProto(Vec<u8>),
    None,
}

/// `mutations` preserves processor order, before feature dispatch consumes it.
/// Its positions must NOT be zipped with MAC positions: cardinalities differ.
#[derive(Debug, Clone)]
pub enum AppStateWriteV1 {
    /// Atomically forget version and MACs, journal the reset and invalidate the
    /// baseline. Keep earlier journal entries available to their consumers.
    Reset,
    Replace {
        reason: AppStateReplaceReasonV1,
        state: HashState,
        macs: Vec<AppStateMutationMAC>,
        mutations: Vec<Mutation>,
        source: AppStateSourceV1,
        /// Only peer recovery completes a baseline in the replacement commit.
        /// Snapshot/genesis/empty bootstrap require a subsequent PageEnd.
        complete: bool,
    },
    Patch {
        state: HashState,
        removed_index_macs: Vec<Vec<u8>>,
        added: Vec<AppStateMutationMAC>,
        mutations: Vec<Mutation>,
        source: AppStateSourceV1,
    },
    /// Emitted only after every item in a successfully processed page. This is
    /// required even for an empty page or a previously bootstrapped collection.
    /// It certifies protocol capture, NEVER application projection.
    PageEnd { state: HashState, at_head: bool },
}

#[derive(Debug, Clone)]
pub struct AppStateCommitV1 {
    pub collection: String,
    pub expected: AppStateCheckpointV1,
    pub write: AppStateWriteV1,
}

/// Commit without permitting a capability downgrade or a missing receipt token.
/// Backends MUST compare expected.token under the SAME lock/transaction as the
/// writes. On an identical retry after a lost commit response, return the saved
/// receipt without another journal entry; a different payload for that token is
/// AppStateCaptureConflict. Retain enough receipt history for retries.
///
/// A serialization/storage failure before commit changes nothing. An uncertain
/// commit response may mean all changes committed, never only the cursor. The
/// caller can re-read or retry the identical envelope; it must not recalculate
/// an envelope using an old checkpoint after a conflict.
pub async fn commit_app_state_checked_v1<S: super::traits::AppSyncStore + ?Sized>(
    store: &S,
    commit: &AppStateCommitV1,
) -> Result<AppStateCheckpointV1> {
    checked(store, commit, None).await
}

pub(crate) async fn checked<S: super::traits::AppSyncStore + ?Sized>(
    store: &S,
    commit: &AppStateCommitV1,
    events: Option<&[Option<std::sync::Arc<crate::types::events::Event>>]>,
) -> Result<AppStateCheckpointV1> {
    if store.app_state_capture_capability_v1() != AppStateCaptureCapabilityV1::AtomicJournalV1 {
        return Err(StoreError::AppStateCaptureUnsupported);
    }
    commit.expected.require_atomic_token()?;
    if commit.collection.is_empty() {
        return Err(StoreError::AppStateCaptureInvalidEnvelope);
    }
    if let AppStateWriteV1::Replace {
        reason,
        complete,
        source,
        ..
    } = &commit.write
    {
        let valid_source = matches!(
            (reason, source),
            (
                AppStateReplaceReasonV1::Snapshot,
                AppStateSourceV1::SnapshotProto(_)
            ) | (
                AppStateReplaceReasonV1::Genesis,
                AppStateSourceV1::PatchProto(_)
            ) | (
                AppStateReplaceReasonV1::PeerRecovery,
                AppStateSourceV1::PeerRecoveryProto(_)
            ) | (
                AppStateReplaceReasonV1::EmptyBootstrap,
                AppStateSourceV1::None
            )
        );
        if !valid_source || *complete != (*reason == AppStateReplaceReasonV1::PeerRecovery) {
            return Err(StoreError::AppStateCaptureInvalidEnvelope);
        }
    }
    if let AppStateWriteV1::Patch { source, .. } = &commit.write
        && !matches!(source, AppStateSourceV1::PatchProto(_))
    {
        return Err(StoreError::AppStateCaptureInvalidEnvelope);
    }
    let receipt = match events {
        Some(events) => store.commit_app_state_events_v1(commit, events).await?,
        None => store.commit_app_state_v1(commit).await?,
    };
    receipt.require_atomic_token()?;
    if receipt.token == commit.expected.token {
        return Err(StoreError::AppStateCaptureInvalidEnvelope);
    }
    Ok(receipt)
}
