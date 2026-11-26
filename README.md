# Telegram Chat History Downloader → Google Drive (NotebookLM)

Telegram-бот и CLI-утилита на базе **aiogram 3 + Telethon** для инкрементальной выгрузки текстовой истории публичных Telegram-чатов и каналов (без медиафайлов), преобразования архива в `.md` файлы для **Google NotebookLM**, автоматической раскладки по подпапкам в **Google Drive** и еженедельного запуска по расписанию.

## Основные возможности

- **Управление списком чатов прямо в боте:** добавление и удаление публичных `@username` / `t.me/username` кнопками или командами `/add`, `/remove` (список сохраняется в `STORAGE_DIR/chats_list.json`; начальный seed берётся из `chats.txt`).
- **Выгрузка по конкретному чату или по всем сразу:** при первом запуске скачивается вся доступная текстовая история, при повторных — докачиваются только новые сообщения (`min_id > last_message_id`) без дубликатов.
- **Полное исключение медиа:** загружаются только текст, гиперссылки, дата/время, автор, ответ (`reply_to_message_id`) и прямые ссылки на посты; фото, видео, голосовые и документы не скачиваются.
- **Формат `.md` для Google NotebookLM:**
  - Чёткая Markdown-иерархия (`# Заголовок канала`, `## YYYY-MM` по месяцам, `### #ID · Дата · Автор`), сохранение ссылок `[текст](url)`.
  - Автоматическое разбиение больших чатов на части (`_part1_of_N.md`, ...), чтобы каждый файл гарантированно укладывался в лимиты Google NotebookLM (≤ 350 000 слов при лимите 500 000) и загрузки в Drive (≤ 30 MiB).
- **Доставка прямо в Google Диск (без отправки файлов в Telegram):**
  - Подключение личного Google-аккаунта через `/gdrive` с узким безопасным OAuth scope `drive.file` (бот видит только созданную им папку и подпапки `<папка>/<username>/*.md`).
  - Идемпотентная синхронизация: существующие `.md` обновляются на месте (`PATCH`), устаревшие лишние части переносятся в корзину, а в Telegram приходит только подробный отчёт со ссылками.
- **Интервальное расписание автовыгрузки (`/schedule`):**
  - Единая настройка для всех чатов: выбор интервала запуска раз в N часов (пресеты `1 ч`, `2 ч`, `4 ч`, `6 ч`, `8 ч`, `12 ч`, `24 ч`, `48 ч`, `168 ч` или произвольное число часов) и часового пояса для отображения времени (по умолчанию `America/Montevideo`).
- **Публичный канал-дайджест (`/digest`):**
  - Работает в **едином проходе** с выгрузкой на Google Диск (без повторного скачивания из Telegram): анализирует свежие сообщения из всех отслеживаемых **публичных** каналов и чатов (приватные чаты и сам канал-дайджест автоматически исключаются).
  - Генерация на базе **Gemini API** (`gemini-flash-latest` + автоматический fallback `gemini-3.5-flash-lite`): строго русский язык, склейка веток ответов, фильтр шума и рекламы, проверка всех ссылок-цитат в коде (тезисы без валидных ссылок отбрасываются), режим тестового прогона в личку (dry-run).
- **Авторизация Telethon прямо в Telegram (`/auth`):** вход по номеру телефона (с кнопочным PIN-падом и 2FA) или по QR-коду с сохранением `StringSession` на Railway Volume (`/app/storage/telethon_session.txt`).

## Команды бота

- `/start`, `/menu` — главное меню, статусы Telegram/Google Диска/расписания/дайджеста и кнопки скачивания
- `/download [username]` — синхронизировать все чаты (или конкретный чат) с Google Диском
- `/digest` — управление публичным каналом-дайджестом (привязка канала, тест в личку, публикация, фильтр рекламы, инструкции)
- `/add [username]` — добавить публичный чат/канал в список
- `/remove [username]` — удалить чат из списка
- `/gdrive` — подключить Google Диск и проверить корневую папку выгрузки
- `/schedule` — настроить интервал автозапуска (раз в N часов) и часовой пояс
- `/auth` — подключить или сменить Telegram-аккаунт (Telethon)
- `/cancel` — отменить текущее действие

## Переменные окружения

Скопируйте `.env.example` в `.env`:

- `TELEGRAM_BOT_TOKEN` — токен бота от `@BotFather` (обязательно для запуска бота)
- `ALLOWED_USER_IDS` / `ADMIN_USER_ID` — список разрешённых Telegram `user_id` (или ID владельца) для доступа к боту в личном чате; если не заданы — доступ закрыт для всех (fail-closed)
- `TG_API_ID` и `TG_API_HASH` — ключи Telegram Client API с https://my.telegram.org
- `GOOGLE_CLIENT_ID` и `GOOGLE_CLIENT_SECRET` — OAuth 2.0 credentials (тип **Desktop app**) из Google Cloud Console для подключения Google Диска
- `GOOGLE_DRIVE_SCOPES` — OAuth scope (по умолчанию безопасный `https://www.googleapis.com/auth/drive.file`)
- `GOOGLE_DRIVE_FOLDER_NAME` — имя корневой папки бота на Google Диске (по умолчанию `tg-sum-bot`)
- `BOT_TIMEZONE` — IANA-часовой пояс расписания по умолчанию (по умолчанию `America/Montevideo`)
- `STORAGE_DIR` — папка персистентного хранилища (локально `storage`, на Railway Volume `/app/storage`)
- `TG_SESSION_STRING` — опционально, готовая строка сессии Telethon (альтернатива входу через `/auth`)
- `GEMINI_API_KEY` (или `GOOGLE_API_KEY`) — ключ Google AI Studio для генерации дайджестов в `/digest` (используется по умолчанию)
- `LLM_PROVIDER`, `LLM_API_URL`, `LLM_API_KEY`, `LLM_MODEL` — опциональное подключение любого другого LLM API (OpenAI, OpenRouter, DeepSeek, Groq, Anthropic, Ollama, прокси) через переменные окружения; поддерживаются также `LLM_FALLBACK_API_KEY`, `LLM_FALLBACK_MODELS`, `LLM_AUTH_HEADER`, `LLM_AUTH_PREFIX`, `LLM_EXTRA_HEADERS_JSON` и стандартные `OPENAI_API_KEY` / `OPENAI_BASE_URL` / `OPENROUTER_API_KEY` / `ANTHROPIC_API_KEY`
- `DIGEST_MODEL` / `DIGEST_FALLBACK_MODEL` — основная и резервная модели для дайджеста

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
