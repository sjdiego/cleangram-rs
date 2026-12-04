# 🧹 Cleangram

A small Rust userbot that logs in to your **Telegram user account** (not the Bot API) and deletes **all your own messages** in a supergroup you choose.

Built with [grammers](https://github.com/Lonami/grammers). Works on Windows 🪟, Linux 🐧 and macOS 🍎.

## 🔧 Build

You need [Rust](https://rustup.rs) and a C compiler (`build-essential` on Debian/Ubuntu, Xcode tools on macOS, MSVC on Windows).

```sh
cargo build --release
```

## 🔑 Setup

1. Get an **API ID** and **API hash** at <https://my.telegram.org> → *API development tools*.
2. Create a `.env` file next to the project:

```env
TG_ID=123456
TG_HASH=your_api_hash
```

## ▶️ Usage

```sh
cargo run --release
```

1. 📱 First run: enter your phone number, login code and 2FA password (if set). The session is saved in `cleangram.session`.
2. 📋 Pick a supergroup from the list (groups you left are hidden).
3. ✅ Type `yes` to confirm.
4. 🗑️ Your messages are deleted in batches; rate limits are handled automatically.

🤖 **No prompts:** pass the chat ID (shown in the list, e.g. `-1001234567890`) to skip the menu and the confirmation:

```sh
cargo run --release -- -1001234567890
```

Press `Ctrl+C` any time to exit.

## ⚠️ Warning

Deletion is **permanent**. Keep your `.env` and `*.session` files private: the session gives full access to your account.
