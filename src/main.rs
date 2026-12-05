use std::io::{self, Write as _};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, anyhow, bail};
use grammers_client::peer::Peer;
use grammers_client::tl;
use grammers_client::{Client, InvocationError, SignInError};
use grammers_mtsender::SenderPool;
use grammers_session::storages::SqliteSession;
use grammers_session::types::PeerRef;
use indicatif::ProgressBar;

// Prefixes every status line with a local millisecond timestamp.
macro_rules! log {
    ($($arg:tt)*) => {
        println!("[{}] {}", chrono::Local::now().format("%H:%M:%S%.3f"), format!($($arg)*))
    };
}

const SESSION_FILE: &str = "cleangram.session";
const BATCH_SIZE: usize = 100;
const MAX_FLOOD_RETRIES: u32 = 5;
const DEFAULT_FLOOD_WAIT_SECS: u32 = 30;

#[cfg(test)]
mod tests;

#[tokio::main]
async fn main() -> Result<()> {
    let _ = dotenvy::dotenv();
    tokio::select! {
        r = run() => r,
        _ = tokio::signal::ctrl_c() => {
            println!();
            log!("Interrupted, exiting.");
            // A blocked stdin read would otherwise keep the runtime from shutting down.
            std::process::exit(0);
        }
    }
}

async fn run() -> Result<()> {
    // Validate all local input before touching the network.
    let api_id: i32 = std::env::var("TG_ID").context("TG_ID not set")?.parse()?;
    let api_hash = std::env::var("TG_HASH").context("TG_HASH not set")?;
    let chat_id = chat_id_arg()?;
    // Passing a chat ID means non-interactive use: no spinner, menu or confirmation.
    let interactive = chat_id.is_none();
    let session = Arc::new(SqliteSession::open(SESSION_FILE).await?);
    let SenderPool { runner, handle, .. } = SenderPool::new(session, api_id);
    let client = Client::new(handle.clone());
    let pool = tokio::spawn(runner.run());

    login(&client, &api_hash).await?;
    log_me(&client).await?;

    let messenger = TelegramMessenger { client: &client };
    let groups = list_supergroups(&messenger, interactive).await?;
    let group = match chat_id {
        Some(id) => find_group(&groups, id)?,
        None => choose_group(&groups).await?,
    };

    let ids = own_message_ids(&messenger, group.peer, interactive).await?;
    log!("Found {} messages.", ids.len());
    if ids.is_empty() {
        return Ok(());
    }

    // An explicit chat ID means non-interactive use, so no confirmation.
    if interactive && !confirm_deletion(&group.title).await? {
        log!("Aborted.");
        return Ok(());
    }

    delete_all(&messenger, group.peer, &ids, interactive).await?;

    handle.quit();
    let _ = pool.await;
    Ok(())
}

async fn prompt(message: &str) -> Result<String> {
    print!("{message}");
    io::stdout().flush()?;
    tokio::task::spawn_blocking(|| {
        let mut line = String::new();
        io::stdin().read_line(&mut line)?;
        Ok(line.trim().to_string())
    })
    .await?
}

async fn prompt_password(message: &str) -> Result<String> {
    print!("{message}");
    io::stdout().flush()?;
    Ok(tokio::task::spawn_blocking(rpassword::read_password).await??)
}

fn chat_id_arg() -> Result<Option<i64>> {
    parse_chat_id(std::env::args().nth(1).as_deref())
}

fn parse_chat_id(arg: Option<&str>) -> Result<Option<i64>> {
    arg.map(|a| a.trim().parse())
        .transpose()
        .context("chat ID must be a number")
}

fn has_left(raw: &tl::enums::Chat) -> bool {
    match raw {
        tl::enums::Chat::Chat(c) => c.left,
        tl::enums::Chat::Channel(c) => c.left,
        _ => true,
    }
}

fn spinner(enabled: bool, message: &'static str) -> ProgressBar {
    if !enabled {
        return ProgressBar::hidden();
    }
    let pb = ProgressBar::new_spinner().with_message(message);
    pb.enable_steady_tick(Duration::from_millis(100));
    pb
}

async fn log_me(client: &Client) -> Result<()> {
    let me = client.get_me().await?;
    let username = pick_username(me.username(), &me.usernames());
    log!(
        "Logged in as {} (@{}, id {})",
        me.full_name(),
        username.unwrap_or("no username"),
        me.id().bare_id().unwrap_or_default()
    );
    Ok(())
}

fn pick_username<'a>(primary: Option<&'a str>, others: &[&'a str]) -> Option<&'a str> {
    primary.or_else(|| others.first().copied())
}

async fn login(client: &Client, api_hash: &str) -> Result<()> {
    if client.is_authorized().await? {
        log!("Logged in with saved session.");
        return Ok(());
    }
    let phone = prompt("Phone number (international format): ").await?;
    let token = client.request_login_code(&phone, api_hash).await?;
    let code = prompt("Login code: ").await?;
    match client.sign_in(&token, &code).await {
        Ok(_) => log!("Login successful."),
        Err(SignInError::PasswordRequired(pw)) => {
            let hint = pw.hint().unwrap_or("none").to_string();
            let password = prompt_password(&format!("2FA password (hint: {hint}): ")).await?;
            client.check_password(pw, password.as_bytes()).await?;
            log!("Login successful.");
        }
        Err(e) => bail!(e),
    }
    Ok(())
}

async fn list_supergroups(messenger: &impl Messenger, interactive: bool) -> Result<Vec<GroupInfo>> {
    let pb = spinner(interactive, "Loading your groups...");
    let groups = messenger.supergroups().await;
    pb.finish_and_clear();
    let groups = groups?;
    if groups.is_empty() {
        bail!("no supergroups found");
    }
    Ok(groups)
}

fn find_group(groups: &[GroupInfo], id: i64) -> Result<&GroupInfo> {
    groups
        .iter()
        .find(|g| id_matches(g.peer.id.bot_api_dialog_id(), g.peer.id.bare_id(), id))
        .context("chat ID not found among your supergroups")
}

// Accepts either the Bot API form (-100...) or the bare ID.
fn id_matches(bot_api_id: Option<i64>, bare_id: Option<i64>, wanted: i64) -> bool {
    bot_api_id == Some(wanted) || bare_id == Some(wanted)
}

async fn choose_group(groups: &[GroupInfo]) -> Result<&GroupInfo> {
    for (i, g) in groups.iter().enumerate() {
        let id = g.peer.id.bot_api_dialog_id().unwrap_or_default();
        println!("{:>3}. {} ({id})", i + 1, g.title);
    }
    let input = prompt("Select group number: ").await?;
    Ok(&groups[parse_selection(&input, groups.len())?])
}

// Converts a 1-based menu choice into a 0-based index.
fn parse_selection(input: &str, len: usize) -> Result<usize> {
    let n: usize = input.trim().parse().context("not a number")?;
    n.checked_sub(1)
        .filter(|&i| i < len)
        .context("out of range")
}

async fn own_message_ids(
    messenger: &impl Messenger,
    peer: PeerRef,
    interactive: bool,
) -> Result<Vec<i32>> {
    log!("Collecting your messages...");
    let pb = spinner(interactive, "Searching messages...");
    let ids = messenger.own_message_ids(peer).await;
    pb.finish_and_clear();
    ids
}

async fn confirm_deletion(title: &str) -> Result<bool> {
    let answer = prompt(&format!(
        "Permanently delete them from '{title}'?\nType 'yes': "
    ))
    .await?;
    Ok(is_confirmation(&answer))
}

fn is_confirmation(answer: &str) -> bool {
    answer.trim().eq_ignore_ascii_case("yes")
}

// Everything that talks to Telegram's chat data, so the logic around it can be tested with a fake.
enum DeleteError {
    FloodWait(Option<u32>),
    Other(anyhow::Error),
}

#[derive(Debug)]
struct GroupInfo {
    peer: PeerRef,
    title: String,
}

trait Messenger {
    async fn supergroups(&self) -> Result<Vec<GroupInfo>>;
    async fn own_message_ids(&self, peer: PeerRef) -> Result<Vec<i32>>;
    async fn delete(&self, peer: PeerRef, ids: &[i32]) -> Result<usize, DeleteError>;
}

struct TelegramMessenger<'a> {
    client: &'a Client,
}

impl Messenger for TelegramMessenger<'_> {
    async fn supergroups(&self) -> Result<Vec<GroupInfo>> {
        let mut groups = Vec::new();
        let mut dialogs = self.client.iter_dialogs();
        while let Some(dialog) = dialogs.next().await? {
            if let Peer::Group(g) = dialog.peer()
                && g.is_megagroup()
                && !has_left(&g.raw)
                && let Some(peer) = g.to_ref().await.map_err(|e| anyhow!(e))?
            {
                groups.push(GroupInfo {
                    peer,
                    title: g.title().unwrap_or("<unnamed>").to_string(),
                });
            }
        }
        Ok(groups)
    }

    async fn own_message_ids(&self, peer: PeerRef) -> Result<Vec<i32>> {
        let mut ids = Vec::new();
        let mut it = self.client.search_messages(peer).sent_by_self();
        while let Some(m) = it.next().await? {
            ids.push(m.id());
        }
        Ok(ids)
    }

    async fn delete(&self, peer: PeerRef, ids: &[i32]) -> Result<usize, DeleteError> {
        match self.client.delete_messages(peer, ids).await {
            Ok(n) => Ok(n),
            Err(InvocationError::Rpc(e)) if e.name == "FLOOD_WAIT" => {
                Err(DeleteError::FloodWait(e.value))
            }
            Err(e) => Err(DeleteError::Other(e.into())),
        }
    }
}

async fn delete_all(
    messenger: &impl Messenger,
    peer: PeerRef,
    ids: &[i32],
    interactive: bool,
) -> Result<()> {
    let pb = spinner(interactive, "Deleting messages...");
    let mut deleted = 0;
    for chunk in ids.chunks(BATCH_SIZE) {
        deleted += delete_batch(messenger, peer, chunk, &pb).await?;
        pb.suspend(|| log!("Deleted {deleted}/{}", ids.len()));
    }
    pb.finish_and_clear();
    Ok(())
}

// Sleeps and retries when Telegram asks us to slow down, up to MAX_FLOOD_RETRIES times.
async fn delete_batch(
    messenger: &impl Messenger,
    peer: PeerRef,
    ids: &[i32],
    pb: &ProgressBar,
) -> Result<usize> {
    let mut retries = 0;
    loop {
        match messenger.delete(peer, ids).await {
            Ok(n) => return Ok(n),
            Err(DeleteError::FloodWait(secs)) if retries < MAX_FLOOD_RETRIES => {
                retries += 1;
                let delay = flood_wait_delay(secs);
                pb.suspend(|| {
                    log!(
                        "Rate limited, waiting {}s (retry {retries}/{MAX_FLOOD_RETRIES})...",
                        delay.as_secs()
                    )
                });
                tokio::time::sleep(delay).await;
            }
            Err(DeleteError::FloodWait(_)) => {
                bail!("still rate limited after {MAX_FLOOD_RETRIES} retries")
            }
            Err(DeleteError::Other(e)) => return Err(e),
        }
    }
}

// Waits the requested time plus one second of margin.
fn flood_wait_delay(requested_secs: Option<u32>) -> Duration {
    Duration::from_secs(u64::from(requested_secs.unwrap_or(DEFAULT_FLOOD_WAIT_SECS)) + 1)
}
