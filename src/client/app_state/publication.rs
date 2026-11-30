//! The same event builders serve live bus delivery and pre-commit journal projection.
use super::*;
use wacore::appstate_sync::JournalProjector;
use wacore::types::events::{ChannelEventHandler, CoreEventBus, Subscription};

pub(super) fn push_name_event(old: &str, new: &str) -> Event {
    Event::SelfPushNameUpdated(
        crate::types::events::SelfPushNameUpdated::builder()
            .from_server(true)
            .old_name(old.to_owned())
            .new_name(new.to_owned())
            .build(),
    )
}

pub(super) struct Projector {
    client: Arc<Client>,
    old_name: String,
    full: bool,
    bus: CoreEventBus,
    events: async_channel::Receiver<Arc<Event>>,
    _lease: Subscription,
}
impl Projector {
    pub(super) fn new(client: Arc<Client>, full: bool) -> Self {
        let bus = CoreEventBus::new();
        // All public mutation dispatchers emit at most one event, synchronously.
        let (handler, events) = ChannelEventHandler::with_capacity(1);
        let lease = bus.subscribe_handler(handler);
        Self {
            old_name: client.push_name(),
            client,
            full,
            bus,
            events,
            _lease: lease,
        }
    }
}
impl JournalProjector for Projector {
    fn project(&mut self, m: &crate::appstate_sync::Mutation) -> Option<Arc<Event>> {
        let name = m.index.first()?.as_str();
        if name == "setting_pushName" && m.operation == wa::syncd_mutation::SyncdOperation::Set {
            let next = m
                .action_value
                .as_ref()?
                .push_name_setting
                .as_option()?
                .name
                .as_ref()?;
            if next == &self.old_name {
                return None;
            }
            let event = push_name_event(&self.old_name, next);
            self.old_name.clone_from(next);
            return Some(Arc::new(event));
        }
        project_public_mutation(
            &self.bus,
            &mut m.clone(),
            self.full,
            || self.client.runtime.wall_time_utc(),
            |jid| self.client.is_own_jid(jid),
        );
        self.events.try_recv().ok()
    }
}

pub(super) fn project_public_mutation(
    bus: &CoreEventBus,
    m: &mut crate::appstate_sync::Mutation,
    event_full_sync: bool,
    now: impl Fn() -> wacore::time::Timestamp + Copy,
    is_own: impl FnOnce(&Jid) -> bool,
) -> (&'static str, AppStateDispatchOutcome) {
    // Delegate chat-related mutations (mute, pin, archive, star, contact, etc.).
    // Runs before the Set-only gate below because contact deletion arrives as
    // a `Remove`; the handler claims nothing else on that operation.
    // Event provenance, never the logging mode: what the event claims
    // about `from_full_sync` must not change because the replay was
    // logged at TRACE volume.
    let chat_outcome = crate::features::chat_actions::dispatch_chat_mutation_outcome_with_clock(
        now,
        bus,
        m,
        event_full_sync,
    );
    if chat_outcome != AppStateDispatchOutcome::Unclaimed {
        return ("chat_actions", chat_outcome);
    }

    // Labels have their own index shape. Sublist deletion is a Remove,
    // so this handler must also run before the Set-only gate.
    let outcome = crate::features::labels::dispatch_label_mutation_outcome_with_clock(
        now,
        bus,
        m,
        event_full_sync,
    );
    if outcome != AppStateDispatchOutcome::Unclaimed {
        return ("labels", outcome);
    }

    // All remaining mutations only care about Set operations
    if m.operation != wa::syncd_mutation::SyncdOperation::Set {
        return ("none", AppStateDispatchOutcome::Unclaimed);
    }

    if m.index[0] == wacore::appstate::schemas::PN_FOR_LID_CHAT.name {
        // The processor's mutation hook already made these pairs durable
        // before committing the cursor. Dispatch only reports their effect.
        let outcome = if wacore::appstate_sync::pn_for_lid_chat_pair(m).is_some() {
            AppStateDispatchOutcome::Event("LidPnMappingStored")
        } else {
            AppStateDispatchOutcome::Malformed("LidPnMappingStored")
        };
        return ("pn_for_lid_chat", outcome);
    }

    // WA Web's WAWebStatusPrivacySettingSync (whatspec .wa-cache,
    // 1N0AcCuvvZU.js, build 2.3000.1044770897) applies only a single
    // Set with a present mode. Keep the full action rather than guessing
    // an audience from the three legacy status_setting wire values.
    if m.index.len() == 1 && m.index[0] == wacore::appstate::schemas::STATUS_PRIVACY.name {
        let outcome = if wacore::appstate_sync::status_privacy_action(m).is_some() {
            let action_timestamp = m
                .action_value
                .as_ref()
                .and_then(|v| v.timestamp)
                .and_then(wacore::time::Timestamp::from_millis);
            let action = m
                .action_value
                .as_mut()
                .and_then(|v| v.status_privacy.take())
                .expect("validated status privacy action");
            bus.dispatch(Event::StatusPrivacyUpdate(
                wacore::types::events::StatusPrivacyUpdate::builder()
                    .timestamp(action_timestamp.unwrap_or_else(now))
                    .maybe_action_timestamp(action_timestamp)
                    .action(Box::new(action))
                    .from_full_sync(event_full_sync)
                    .build(),
            ));
            AppStateDispatchOutcome::Event("StatusPrivacyUpdate")
        } else {
            AppStateDispatchOutcome::Malformed("StatusPrivacyUpdate")
        };
        return ("status_privacy", outcome);
    }

    // A call's direction is its creator compared against this account; the
    // predicate is only consulted once the mutation is known to be a call
    // log, so the other mutation kinds do not pay for the snapshot.
    let outcome = crate::features::call_log::dispatch_call_log_mutation_outcome_with_clock(
        now,
        bus,
        m,
        event_full_sync,
        is_own,
    );
    if outcome != AppStateDispatchOutcome::Unclaimed {
        return ("call_log", outcome);
    }

    // Quick replies and account-level syncd settings key on their own index
    // shapes (an opaque id, or no argument at all).
    let outcome = crate::features::quick_replies::dispatch_quick_reply_mutation_outcome_with_clock(
        now,
        bus,
        m,
        event_full_sync,
    );
    if outcome != AppStateDispatchOutcome::Unclaimed {
        return ("quick_replies", outcome);
    }
    let outcome = crate::features::stickers::dispatch_sticker_mutation_outcome_with_clock(
        now,
        bus,
        m,
        event_full_sync,
    );
    if outcome != AppStateDispatchOutcome::Unclaimed {
        return ("stickers", outcome);
    }
    let outcome = crate::features::favorites::dispatch_favorites_mutation_outcome_with_clock(
        now,
        bus,
        m,
        event_full_sync,
    );
    if outcome != AppStateDispatchOutcome::Unclaimed {
        return ("favorites", outcome);
    }
    let outcome =
        crate::features::app_state_settings::dispatch_app_state_setting_mutation_outcome_with_clock(
            now,
            bus,
            m,
            event_full_sync,
        );
    if outcome != AppStateDispatchOutcome::Unclaimed {
        return ("app_state_settings", outcome);
    }

    ("none", AppStateDispatchOutcome::Unclaimed)
}
