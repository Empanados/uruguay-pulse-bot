# Telegram Chat History Downloader → Google NotebookLM

Telegram-бот и CLI-утилита на базе **aiogram 3 + Telethon** для инкрементальной выгрузки текстовой истории публичных Telegram-чатов и каналов (без медиафайлов) и преобразования архива в `.md` файлы, готовые для загрузки в **Google NotebookLM**.

## Основные возможности

- **Управление списком чатов прямо в боте:** добавление и удаление публичных `@username` / `t.me/username` кнопками или командами `/add`, `/remove` (список сохраняется в `STORAGE_DIR/chats_list.json`; начальный seed берётся из `chats.txt`).
- **Выгрузка по конкретному чату или по всем сразу:** при первом запуске скачивается вся доступная текстовая история, при повторных — докачиваются только новые сообщения (`min_id > last_message_id`) без дубликатов.
- **Полное исключение медиа:** загружаются только текст, гиперссылки, дата/время, автор, ответ (`reply_to_message_id`) и прямые ссылки на посты; фото, видео, голосовые и документы не скачиваются.
- **Формат `.md` для Google NotebookLM:**
  - Чёткая Markdown-иерархия (`# Заголовок канала`, `## YYYY-MM` по месяцам, `### #ID · Дата · Автор`), сохранение ссылок `[текст](url)`.
  - Автоматическое разбиение больших чатов на части (`_part1_of_N.md`, ...), чтобы каждый файл гарантированно укладывался в лимиты Google NotebookLM (≤ 350 000 слов при лимите 500 000) и Telegram Bot API (≤ 30 MiB при лимите 50 MB).
- **Авторизация Telethon прямо в Telegram (`/auth`):** вход по номеру телефона (с кодом и 2FA) или по QR-коду с сохранением `StringSession` на Railway Volume (`/app/storage/telethon_session.txt`).

## Команды бота

- `/start`, `/menu` — главное меню, статус аккаунта и быстрые кнопки скачивания
- `/download [username]` — выгрузить конкретный чат (или выбрать из списка) и получить `.md`
- `/add [username]` — добавить публичный чат/канал в список
- `/remove [username]` — удалить чат из списка
- `/auth` — подключить или сменить Telegram-аккаунт (Telethon)
- `/cancel` — отменить текущее действие

## Переменные окружения

Скопируйте `.env.example` в `.env`:

- `TELEGRAM_BOT_TOKEN` — токен бота от `@BotFather` (обязательно для запуска бота)
- `TG_API_ID` и `TG_API_HASH` — ключи Telegram Client API с https://my.telegram.org
- `STORAGE_DIR` — папка персистентного хранилища (локально `storage`, на Railway Volume `/app/storage`)
- `ALLOWED_USER_IDS` / `ADMIN_USER_ID` — список разрешённых Telegram `user_id` (или ID владельца) для доступа к боту в личном чате; если не заданы — доступ закрыт для всех (fail-closed)
- `TG_SESSION_STRING` — опционально, готовая строка сессии Telethon (альтернатива входу через `/auth`)

## Локальный запуск

```bash
uv sync
uv run python bot.py
```

### Тесты

```bash
uv run python -W default -m unittest tests.py -v
```

### Необязательный CLI для ручной локальной выгрузки

```bash
uv run python download_chats.py --config chats.txt --notebook-dir storage/exports
```
