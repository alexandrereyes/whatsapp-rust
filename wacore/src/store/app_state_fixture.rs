//! Protocol fixture setup through the current atomic commit, without retries.
//! Empty proto payloads here represent synthetic fixtures, not captured traffic.
use super::error::Result;
use super::traits::*;
use crate::appstate::{hash::HashState, processor::AppStateMutationMAC};

#[cfg_attr(target_arch = "wasm32", async_trait::async_trait(?Send))]
#[cfg_attr(not(target_arch = "wasm32"), async_trait::async_trait)]
pub trait AppStateFixture: AppSyncStore {
    async fn fixture_set_version(&self, name: &str, state: HashState) -> Result<()> {
        let expected = self.app_state_checkpoint_v1(name).await?;
        let complete = state.bootstrapped;
        let mut baseline = state.clone();
        baseline.bootstrapped = false;
        let expected = commit_app_state_checked_v1(
            self,
            &AppStateCommitV1 {
                collection: name.into(),
                expected,
                write: AppStateWriteV1::Replace {
                    reason: AppStateReplaceReasonV1::Snapshot,
                    state: baseline,
                    macs: vec![],
                    mutations: vec![],
                    source: AppStateSourceV1::SnapshotProto(vec![]),
                    complete: false,
                },
            },
        )
        .await?;
        if complete {
            commit_app_state_checked_v1(
                self,
                &AppStateCommitV1 {
                    collection: name.into(),
                    expected,
                    write: AppStateWriteV1::PageEnd {
                        state,
                        at_head: true,
                    },
                },
            )
            .await?;
        }
        Ok(())
    }
    async fn fixture_put_macs(
        &self,
        name: &str,
        version: u64,
        macs: &[AppStateMutationMAC],
    ) -> Result<()> {
        if self.app_state_checkpoint_v1(name).await?.state.is_none() {
            self.fixture_set_version(
                name,
                HashState {
                    version,
                    ..Default::default()
                },
            )
            .await?;
        }
        let expected = self.app_state_checkpoint_v1(name).await?;
        let state = expected.state.clone().unwrap();
        commit_app_state_checked_v1(
            self,
            &AppStateCommitV1 {
                collection: name.into(),
                expected,
                write: AppStateWriteV1::Patch {
                    state,
                    removed_index_macs: vec![],
                    added: macs.to_vec(),
                    mutations: vec![],
                    source: AppStateSourceV1::PatchProto(vec![]),
                },
            },
        )
        .await?;
        Ok(())
    }
    async fn fixture_delete_macs(&self, name: &str, macs: &[Vec<u8>]) -> Result<()> {
        let expected = self.app_state_checkpoint_v1(name).await?;
        let state = expected.state.clone().unwrap_or_default();
        commit_app_state_checked_v1(
            self,
            &AppStateCommitV1 {
                collection: name.into(),
                expected,
                write: AppStateWriteV1::Patch {
                    state,
                    removed_index_macs: macs.to_vec(),
                    added: vec![],
                    mutations: vec![],
                    source: AppStateSourceV1::PatchProto(vec![]),
                },
            },
        )
        .await?;
        Ok(())
    }
    async fn fixture_clear_macs(&self, name: &str) -> Result<()> {
        let state = self
            .app_state_checkpoint_v1(name)
            .await?
            .state
            .unwrap_or_default();
        self.fixture_set_version(name, state).await
    }
}
impl<T: AppSyncStore + ?Sized> AppStateFixture for T {}
