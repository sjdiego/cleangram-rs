use std::io::{self, Write as _};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, anyhow, bail};
use grammers_client::peer::{Group, Peer};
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

    let groups = list_supergroups(&client, interactive).await?;
    let group = match chat_id {
        Some(id) => find_group(&groups, id)?,
        None => choose_group(&groups).await?,
    };
    let title = group.title().unwrap_or("<unnamed>");
    let peer = group
        .to_ref()
        .await
        .map_err(|e| anyhow!(e))?
        .context("peer not resolvable")?;

    let ids = own_message_ids(&client, peer, interactive).await?;
    log!("Found {} messages.", ids.len());
    if ids.is_empty() {
        return Ok(());
    }

    // An explicit chat ID means non-interactive use, so no confirmation.
    if interactive && !confirm_deletion(title).await? {
        log!("Aborted.");
        return Ok(());
    }

    delete_all(&client, peer, &ids, interactive).await?;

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
    std::env::args()
        .nth(1)
        .map(|a| a.parse())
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
    let usernames = me.usernames();
    let username = me.username().or(usernames.first().copied());
    log!(
        "Logged in as {} (@{}, id {})",
        me.full_name(),
        username.unwrap_or("no username"),
        me.id().bare_id().unwrap_or_default()
    );
    Ok(())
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

async fn list_supergroups(client: &Client, interactive: bool) -> Result<Vec<Group>> {
    let pb = spinner(interactive, "Loading your groups...");
    let mut groups = Vec::new();
    let mut dialogs = client.iter_dialogs();
    while let Some(dialog) = dialogs.next().await? {
        if let Peer::Group(g) = dialog.peer()
            && g.is_megagroup()
            && !has_left(&g.raw)
        {
            groups.push(g.clone());
        }
    }
    pb.finish_and_clear();
    if groups.is_empty() {
        bail!("no supergroups found");
    }
    Ok(groups)
}

fn find_group(groups: &[Group], id: i64) -> Result<&Group> {
    groups
        .iter()
        .find(|g| g.id().bot_api_dialog_id() == Some(id) || g.id().bare_id() == Some(id))
        .context("chat ID not found among your supergroups")
}

async fn choose_group(groups: &[Group]) -> Result<&Group> {
    for (i, g) in groups.iter().enumerate() {
        let id = g.id().bot_api_dialog_id().unwrap_or_default();
        println!("{:>3}. {} ({id})", i + 1, g.title().unwrap_or("<unnamed>"));
    }
    let n: usize = prompt("Select group number: ").await?.parse().context("not a number")?;
    n.checked_sub(1)
        .and_then(|i| groups.get(i))
        .context("out of range")
}

async fn own_message_ids(client: &Client, peer: PeerRef, interactive: bool) -> Result<Vec<i32>> {
    log!("Collecting your messages...");
    let pb = spinner(interactive, "Searching messages...");
    let mut ids = Vec::new();
    let mut it = client.search_messages(peer).sent_by_self();
    while let Some(m) = it.next().await? {
        ids.push(m.id());
    }
    pb.finish_and_clear();
    Ok(ids)
}

async fn confirm_deletion(title: &str) -> Result<bool> {
    let answer = prompt(&format!("Permanently delete them from '{title}'?\nType 'yes': ")).await?;
    Ok(answer.eq_ignore_ascii_case("yes"))
}

async fn delete_all(client: &Client, peer: PeerRef, ids: &[i32], interactive: bool) -> Result<()> {
    let pb = spinner(interactive, "Deleting messages...");
    let mut deleted = 0;
    for chunk in ids.chunks(BATCH_SIZE) {
        deleted += delete_batch(client, peer, chunk, &pb).await?;
        pb.suspend(|| log!("Deleted {deleted}/{}", ids.len()));
    }
    pb.finish_and_clear();
    Ok(())
}

// Sleeps and retries when Telegram asks us to slow down.
async fn delete_batch(
    client: &Client,
    peer: PeerRef,
    ids: &[i32],
    pb: &ProgressBar,
) -> Result<usize> {
    loop {
        match client.delete_messages(peer, ids).await {
            Err(InvocationError::Rpc(e)) if e.name == "FLOOD_WAIT" => {
                let secs = u64::from(e.value.unwrap_or(30));
                pb.suspend(|| log!("Rate limited, waiting {secs}s..."));
                tokio::time::sleep(Duration::from_secs(secs + 1)).await;
            }
            other => return Ok(other?),
        }
    }
}
