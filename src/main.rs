use std::io::{self, Write as _};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, bail};
use grammers_client::peer::Peer;
use grammers_session::types::PeerRef;
use grammers_client::tl;
use grammers_client::{Client, InvocationError, SignInError};
use grammers_mtsender::SenderPool;
use grammers_session::storages::SqliteSession;

const SESSION_FILE: &str = "cleangram.session";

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

fn has_left(raw: &tl::enums::Chat) -> bool {
    match raw {
        tl::enums::Chat::Chat(c) => c.left,
        tl::enums::Chat::Channel(c) => c.left,
        _ => true,
    }
}

async fn login(client: &Client, api_hash: &str) -> Result<()> {
    if client.is_authorized().await? {
        return Ok(());
    }
    let phone = prompt("Phone number (international format): ").await?;
    let token = client.request_login_code(&phone, api_hash).await?;
    let code = prompt("Login code: ").await?;
    match client.sign_in(&token, &code).await {
        Ok(_) => {}
        Err(SignInError::PasswordRequired(pw)) => {
            let hint = pw.hint().unwrap_or("none").to_string();
            let password = prompt(&format!("2FA password (hint: {hint}): ")).await?;
            client.check_password(pw, password.as_bytes()).await?;
        }
        Err(e) => bail!(e),
    }
    Ok(())
}

// Sleeps and retries when Telegram asks us to slow down.
async fn delete_batch(client: &Client, peer: PeerRef, ids: &[i32]) -> Result<usize> {
    loop {
        match client.delete_messages(peer, ids).await {
            Err(InvocationError::Rpc(e)) if e.name == "FLOOD_WAIT" => {
                let secs = u64::from(e.value.unwrap_or(30));
                println!("Rate limited, waiting {secs}s...");
                tokio::time::sleep(Duration::from_secs(secs + 1)).await;
            }
            other => return Ok(other?),
        }
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let _ = dotenvy::dotenv();
    tokio::select! {
        r = run() => r,
        _ = tokio::signal::ctrl_c() => {
            println!("\nInterrupted, exiting.");
            // A blocked stdin read would otherwise keep the runtime from shutting down.
            std::process::exit(0);
        }
    }
}

async fn run() -> Result<()> {
    let api_id: i32 = std::env::var("TG_ID").context("TG_ID not set")?.parse()?;
    let api_hash = std::env::var("TG_HASH").context("TG_HASH not set")?;

    let session = Arc::new(SqliteSession::open(SESSION_FILE).await?);
    let SenderPool { runner, handle, .. } = SenderPool::new(Arc::clone(&session), api_id);
    let client = Client::new(handle.clone());
    let pool = tokio::spawn(runner.run());

    login(&client, &api_hash).await?;

    let mut groups = Vec::new();
    let mut dialogs = client.iter_dialogs();
    while let Some(dialog) = dialogs.next().await? {
        if let Peer::Group(g) = dialog.peer() {
            if !g.is_megagroup() || has_left(&g.raw) {
                continue;
            }
            groups.push(g.clone());
        }
    }
    if groups.is_empty() {
        bail!("no groups found");
    }
    for (i, g) in groups.iter().enumerate() {
        println!("{:>3}. {}", i + 1, g.title().unwrap_or("<unnamed>"));
    }

    let n: usize = prompt("Select group number: ").await?.parse().context("not a number")?;
    let group = groups.get(n.wrapping_sub(1)).context("out of range")?;
    let title = group.title().unwrap_or("<unnamed>").to_string();
    let peer = group
        .to_ref()
        .await
        .map_err(|e| anyhow::anyhow!(e))?
        .context("peer not resolvable")?;

    println!("Collecting your messages...");
    let mut ids = Vec::new();
    let mut it = client.search_messages(peer).sent_by_self();
    while let Some(m) = it.next().await? {
        ids.push(m.id());
    }
    println!("Found {} messages.", ids.len());
    if ids.is_empty() {
        return Ok(());
    }
    if !prompt(&format!("Permanently delete them from '{title}'?\nType 'yes': ")).await?
        .eq_ignore_ascii_case("yes")
    {
        println!("Aborted.");
        return Ok(());
    }

    let mut deleted = 0;
    for chunk in ids.chunks(100) {
        deleted += delete_batch(&client, peer, chunk).await?;
        println!("Deleted {deleted}/{}", ids.len());
    }

    handle.quit();
    let _ = pool.await;
    Ok(())
}
