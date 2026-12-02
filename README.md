# Telegram Chat History Downloader → Google Drive (NotebookLM)

A Telegram bot and CLI utility built with **aiogram 3 + Telethon** for incrementally exporting text history from public Telegram chats and channels (excluding media files), converting archives into `.md` files formatted for **Google NotebookLM**, automatically organizing them into subfolders on **Google Drive**, and running scheduled syncs.

## Key Features

- **Manage chat list directly in the bot:** add and remove public `@username` / `t.me/username` chats via inline buttons or `/add`, `/remove` commands (the list is stored in `STORAGE_DIR/chats_list.json`; the initial seed is loaded from `chats.txt`).
- **Sync a single chat or all chats at once:** the first run downloads the full available text history; subsequent runs fetch only new messages (`min_id > last_message_id`) without duplicates.
- **Text-only export (no media):** downloads only message text, hyperlinks, timestamps, authors, replies (`reply_to_message_id`), and direct post links; photos, videos, voice messages, and documents are skipped.
- **`.md` format tailored for Google NotebookLM:**
  - Clean Markdown hierarchy (`# Channel Title`, `## YYYY-MM` by month, `### #ID · Date · Author`) with preserved `[text](url)` links.
  - Automatic splitting of large chats into parts (`_part1_of_N.md`, ...) so every file stays safely within Google NotebookLM limits (≤ 350,000 words vs. the 500,000-word limit) and Drive upload limits (≤ 30 MiB).
- **Direct delivery to Google Drive (no file uploads to Telegram):**
  - Connect a personal Google account via `/gdrive` using the narrow, non-sensitive OAuth scope `drive.file` (the bot can only see the folder it created and subfolders `<folder>/<username>/*.md`).
  - Idempotent sync: existing `.md` files are updated in place (`PATCH`), obsolete extra parts are moved to trash, and Telegram receives only a concise report with links.
- **Interval auto-sync schedule (`/schedule`):**
  - Unified schedule for all chats: choose a run interval every N hours (presets `1 h`, `2 h`, `4 h`, `6 h`, `8 h`, `12 h`, `24 h`, `48 h`, `168 h`, or a custom number of hours) and a display timezone (default: `America/Montevideo`).
- **Public digest channel (`/digest`):**
  - Runs in a **single pass** alongside the Google Drive sync (no duplicate Telegram downloads): analyzes recent messages from all tracked **public** channels and chats (private chats and the digest channel itself are automatically excluded).
  - Powered by **Gemini API** (`gemini-flash-latest` with automatic fallback `gemini-3.5-flash-lite`) or any OpenAI-/Anthropic-compatible LLM API: threads reply chains, filters noise and ads, validates all citation links in code (bullet points without valid links are dropped), and supports dry-run previews in DM.
- **In-Telegram Telethon authorization (`/auth`):** sign in by phone number (with an inline PIN pad and 2FA support) or via QR code, persisting `StringSession` to the Railway Volume (`/app/storage/telethon_session.txt`).

## Bot Commands

- `/start`, `/menu` — main menu, Telegram / Google Drive / schedule / digest statuses, and sync buttons
- `/download [username]` — sync all chats (or a specific chat) to Google Drive
- `/digest` — manage the public digest channel (bind channel, DM dry-run, publish, ad filter, instructions)
- `/passport_news` — open Uruguay passport news settings
- `/passport_news_test` — test today's passport news report in DM
- `/add [username]` — add a public chat/channel to the list
- `/remove [username]` — remove a chat from the list
- `/gdrive` — connect Google Drive and inspect the root export folder
- `/schedule` — configure the auto-sync interval (every N hours) and timezone
- `/auth` — connect or switch the Telegram account (Telethon)
- `/cancel` — cancel the current action

## Environment Variables

Copy `.env.example` to `.env`:

- `TELEGRAM_BOT_TOKEN` — bot token from `@BotFather` (required to run the bot)
- `ALLOWED_USER_IDS` / `ADMIN_USER_ID` — allowed Telegram `user_id`s (or owner ID) for private-chat access to the bot; if unset, access is denied for everyone (fail-closed)
- `TG_API_ID` and `TG_API_HASH` — Telegram Client API credentials from https://my.telegram.org
- `GOOGLE_CLIENT_ID` and `GOOGLE_CLIENT_SECRET` — OAuth 2.0 credentials (**Desktop app** type) from Google Cloud Console for Google Drive integration
- `GOOGLE_DRIVE_SCOPES` — OAuth scope (defaults to the narrow `https://www.googleapis.com/auth/drive.file`)
- `GOOGLE_DRIVE_FOLDER_NAME` — root folder name on Google Drive (default: `tg-sum-bot`)
- `BOT_TIMEZONE` — default IANA timezone for schedules (default: `America/Montevideo`)
- `STORAGE_DIR` — persistent storage directory (locally `storage`, on Railway Volume `/app/storage`)
- `TG_SESSION_STRING` — optional pre-generated Telethon `StringSession` (alternative to signing in via `/auth`)
- `GEMINI_API_KEY` (or `GOOGLE_API_KEY`) — Google AI Studio key for generating digests in `/digest` (used by default)
- `LLM_PROVIDER`, `LLM_API_URL`, `LLM_API_KEY`, `LLM_MODEL` — optional configuration for any other LLM API (OpenAI, OpenRouter, DeepSeek, Groq, Anthropic, Ollama, custom proxy) via environment variables; also supports `LLM_FALLBACK_API_KEY`, `LLM_FALLBACK_MODELS`, `LLM_AUTH_HEADER`, `LLM_AUTH_PREFIX`, `LLM_EXTRA_HEADERS_JSON`, and standard `OPENAI_API_KEY` / `OPENAI_BASE_URL` / `OPENROUTER_API_KEY` / `ANTHROPIC_API_KEY`
- `DIGEST_MODEL` / `DIGEST_FALLBACK_MODEL` — primary and fallback models for digest generation

## Uruguay Passport News

1. Enable the Google Docs API in your Google Cloud project. The bot reuses the `/gdrive` connection and defaults to the digest channel. For a manually created document, the app needs access to that file. Reading via OAuth also supports the `https://www.googleapis.com/auth/documents.readonly` scope alongside `drive.file` after re-authorization.
2. In a DM with the bot, open **Passport News → Document** and send the document URL or ID.
3. Instruct Gemini to start each report with a standalone line `Дата отчёта: YYYY-MM-DD` using the Montevideo release date. If the document keeps historical entries, append the latest report at the end.
4. Tap **Test in DM**. For automatic publishing, add the bot as a channel administrator with posting permissions, set the channel in the panel, and enable **Auto-publish**.

The passport news scheduler runs independently of the digest and events schedulers. By default, it runs every 14 days on Mondays at 12:00 Montevideo time, starting November 30, 2026. The cycle start date and run time can be changed via the **Schedule** button. Settings configured in the panel are saved to `STORAGE_DIR/passport_news_settings.json` and take precedence over the corresponding environment variables. If the latest report is empty or dated for another day, the scheduled check completes silently. After a restart, the bot can still pick up an unprocessed issue until the end of its release day.

## Local Development

```bash
uv sync
uv run python bot.py
```

### Tests

```bash
uv run python -W default -m unittest tests tests_events tests_passport_news -v
```

### Optional CLI for Manual Local Export

```bash
uv run python download_chats.py --config chats.txt --notebook-dir storage/exports
```
