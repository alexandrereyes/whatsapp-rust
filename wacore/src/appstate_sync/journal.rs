use crate::appstate::hash::HashState;
use crate::store::error::Result;
use crate::store::traits::*;

/// Per-page writer. Once a store opts in, a failed read, CAS or receipt never
/// selects the cursor-only path. Carry the receipt (not a fresh read) forward.
pub(super) struct Journal {
    projector: Option<Box<dyn super::JournalProjector>>,
    collection: String,
    checkpoint: AppStateCheckpointV1,
    pub(super) genesis: bool,
}

impl Journal {
    pub(super) async fn open(
        store: &dyn Backend,
        name: &str,
        persistence: Option<&dyn super::AppStateMutationPersistence>,
        full_sync: bool,
    ) -> Result<(HashState, Option<Box<Self>>)> {
        if store.app_state_capture_capability_v1() == AppStateCaptureCapabilityV1::Unsupported {
            if store.journals_app_state_events() {
                return Err(crate::store::error::StoreError::AppStateCaptureUnsupported);
            }
            return Ok((store.get_version(name).await?.unwrap_or_default(), None));
        }
        let projector = if store.journals_app_state_events() {
            Some(
                persistence
                    .ok_or(crate::store::error::StoreError::AppStateCaptureUnsupported)?
                    .journal_projector(full_sync)?,
            )
        } else {
            None
        };
        let checkpoint = store.app_state_checkpoint_v1(name).await?;
        checkpoint.require_atomic_token()?;
        Ok((
            checkpoint.state.clone().unwrap_or_default(),
            Some(Box::new(Self {
                projector,
                collection: name.into(),
                checkpoint,
                genesis: false,
            })),
        ))
    }

    pub(super) async fn commit(
        &mut self,
        store: &dyn Backend,
        write: AppStateWriteV1,
    ) -> Result<Vec<crate::appstate::Mutation>> {
        let commit = AppStateCommitV1 {
            collection: self.collection.clone(),
            expected: self.checkpoint.clone(),
            write,
        };
        let events = self.projector.as_mut().map(|p| match &commit.write {
            AppStateWriteV1::Replace { mutations, .. }
            | AppStateWriteV1::Patch { mutations, .. } => {
                mutations.iter().map(|m| p.project(m)).collect::<Vec<_>>()
            }
            _ => Vec::new(),
        });
        self.checkpoint =
            crate::store::app_state_capture::checked(store, &commit, events.as_deref()).await?;
        // Move the decoded batch directly from the confirmed envelope to dispatch.
        Ok(match commit.write {
            AppStateWriteV1::Replace { mutations, .. }
            | AppStateWriteV1::Patch { mutations, .. } => mutations,
            AppStateWriteV1::Reset | AppStateWriteV1::PageEnd { .. } => Vec::new(),
        })
    }

    pub(super) async fn finish(
        &mut self,
        store: &dyn Backend,
        state: &mut HashState,
        at_head: bool,
    ) -> Result<()> {
        if self.genesis && at_head && !state.bootstrapped {
            self.commit(
                store,
                AppStateWriteV1::Replace {
                    reason: AppStateReplaceReasonV1::EmptyBootstrap,
                    state: state.clone(),
                    macs: vec![],
                    mutations: vec![],
                    source: AppStateSourceV1::None,
                    complete: false,
                },
            )
            .await?;
        }
        // An empty intermediate page with no baseline cannot certify anything.
        if self.checkpoint.state.is_some() || at_head {
            state.bootstrapped |= at_head;
            self.commit(
                store,
                AppStateWriteV1::PageEnd {
                    state: state.clone(),
                    at_head,
                },
            )
            .await?;
        }
        Ok(())
    }
}
