use std::collections::VecDeque;
use std::sync::Mutex;
use std::time::Duration;

use grammers_session::types::{PeerAuth, PeerId};

use super::*;

fn peer(bare_id: i64) -> PeerRef {
    PeerRef {
        id: PeerId::channel_unchecked(bare_id),
        auth: PeerAuth::from_hash(0),
    }
}

// Stands in for Telegram: serves canned groups and messages, replays scripted
// delete errors, then succeeds, and records every batch it receives.
#[derive(Default)]
struct FakeMessenger {
    groups: Vec<(i64, &'static str)>,
    messages: Vec<i32>,
    script: Mutex<VecDeque<DeleteError>>,
    calls: Mutex<Vec<usize>>,
}

impl FakeMessenger {
    fn failing_with(errors: Vec<DeleteError>) -> Self {
        Self {
            script: Mutex::new(errors.into()),
            ..Default::default()
        }
    }

    fn calls(&self) -> Vec<usize> {
        self.calls.lock().unwrap().clone()
    }
}

impl Messenger for FakeMessenger {
    async fn supergroups(&self) -> Result<Vec<GroupInfo>> {
        Ok(self
            .groups
            .iter()
            .map(|&(id, title)| GroupInfo {
                peer: peer(id),
                title: title.to_string(),
            })
            .collect())
    }

    async fn own_message_ids(&self, _peer: PeerRef) -> Result<Vec<i32>> {
        Ok(self.messages.clone())
    }

    async fn delete(&self, _peer: PeerRef, ids: &[i32]) -> Result<usize, DeleteError> {
        self.calls.lock().unwrap().push(ids.len());
        match self.script.lock().unwrap().pop_front() {
            Some(e) => Err(e),
            None => Ok(ids.len()),
        }
    }
}

#[tokio::test]
async fn lists_supergroups_from_messenger() {
    let fake = FakeMessenger {
        groups: vec![(1, "one"), (2, "two")],
        ..Default::default()
    };
    let groups = list_supergroups(&fake, false).await.unwrap();
    let titles: Vec<_> = groups.iter().map(|g| g.title.as_str()).collect();
    assert_eq!(titles, ["one", "two"]);
}

#[tokio::test]
async fn no_supergroups_is_an_error() {
    let fake = FakeMessenger::default();
    let err = list_supergroups(&fake, false).await.unwrap_err();
    assert!(err.to_string().contains("no supergroups"));
}

#[tokio::test]
async fn collects_own_message_ids() {
    let fake = FakeMessenger {
        messages: vec![3, 2, 1],
        ..Default::default()
    };
    assert_eq!(
        own_message_ids(&fake, peer(1), false).await.unwrap(),
        vec![3, 2, 1]
    );
}

#[test]
fn find_group_by_either_id_form() {
    let groups = vec![
        GroupInfo {
            peer: peer(111),
            title: "a".into(),
        },
        GroupInfo {
            peer: peer(222),
            title: "b".into(),
        },
    ];
    assert_eq!(find_group(&groups, 222).unwrap().title, "b");
    let bot_api_id = peer(111).id.bot_api_dialog_id().unwrap();
    assert_eq!(find_group(&groups, bot_api_id).unwrap().title, "a");
    assert!(find_group(&groups, 333).is_err());
}

#[tokio::test]
async fn deletes_in_batches() {
    let fake = FakeMessenger::default();
    let ids: Vec<i32> = (1..=250).collect();
    delete_all(&fake, peer(1), &ids, false).await.unwrap();
    assert_eq!(fake.calls(), vec![100, 100, 50]);
}

#[tokio::test(start_paused = true)]
async fn retries_after_flood_wait() {
    let fake = FakeMessenger::failing_with(vec![DeleteError::FloodWait(Some(5))]);
    delete_all(&fake, peer(1), &[1, 2, 3], false).await.unwrap();
    assert_eq!(fake.calls(), vec![3, 3]);
}

#[tokio::test(start_paused = true)]
async fn gives_up_after_retry_cap() {
    let errors = (0..=MAX_FLOOD_RETRIES)
        .map(|_| DeleteError::FloodWait(Some(1)))
        .collect();
    let fake = FakeMessenger::failing_with(errors);
    let err = delete_all(&fake, peer(1), &[1], false).await.unwrap_err();
    assert!(err.to_string().contains("rate limited"));
    assert_eq!(fake.calls().len(), MAX_FLOOD_RETRIES as usize + 1);
}

#[tokio::test]
async fn other_errors_are_not_retried_and_stop_remaining_batches() {
    let fake = FakeMessenger::failing_with(vec![DeleteError::Other(anyhow!("boom"))]);
    let ids: Vec<i32> = (1..=150).collect();
    let err = delete_all(&fake, peer(1), &ids, false).await.unwrap_err();
    assert_eq!(err.to_string(), "boom");
    assert_eq!(fake.calls(), vec![100]);
}
#[test]
fn chat_id_absent_means_interactive() {
    assert_eq!(parse_chat_id(None).unwrap(), None);
}

#[test]
fn chat_id_parses_bot_api_form() {
    assert_eq!(
        parse_chat_id(Some("-1001234567890")).unwrap(),
        Some(-1001234567890)
    );
}

#[test]
fn chat_id_rejects_garbage() {
    assert!(parse_chat_id(Some("abc")).is_err());
}

#[test]
fn id_matches_either_form() {
    assert!(id_matches(Some(-100123), Some(123), -100123));
    assert!(id_matches(Some(-100123), Some(123), 123));
    assert!(!id_matches(Some(-100123), Some(123), 456));
    assert!(!id_matches(None, None, 0));
}

#[test]
fn selection_is_one_based() {
    assert_eq!(parse_selection("1", 3).unwrap(), 0);
    assert_eq!(parse_selection(" 3\n", 3).unwrap(), 2);
}

#[test]
fn selection_rejects_invalid_input() {
    assert!(parse_selection("0", 3).is_err());
    assert!(parse_selection("4", 3).is_err());
    assert!(parse_selection("-1", 3).is_err());
    assert!(parse_selection("x", 3).is_err());
    assert!(parse_selection("1", 0).is_err());
}

#[test]
fn confirmation_is_case_insensitive_and_strict() {
    assert!(is_confirmation("yes"));
    assert!(is_confirmation(" YES "));
    assert!(!is_confirmation("y"));
    assert!(!is_confirmation(""));
}

#[test]
fn username_falls_back_to_collectible_list() {
    assert_eq!(pick_username(Some("main"), &["other"]), Some("main"));
    assert_eq!(pick_username(None, &["first", "second"]), Some("first"));
    assert_eq!(pick_username(None, &[]), None);
}

#[test]
fn flood_wait_adds_margin_and_has_default() {
    assert_eq!(flood_wait_delay(Some(10)), Duration::from_secs(11));
    assert_eq!(
        flood_wait_delay(None),
        Duration::from_secs(u64::from(DEFAULT_FLOOD_WAIT_SECS) + 1)
    );
}
