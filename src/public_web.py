import hmac
import html
import re
from typing import Awaitable, Callable, Optional

from aiohttp import web


_VERIFICATION_META_RE = re.compile(r'content=["\']([A-Za-z0-9_-]{8,128})["\']')
_VERIFICATION_TOKEN_RE = re.compile(r"^[A-Za-z0-9_-]{8,128}$")
_EMAIL_RE = re.compile(r"^[^@\s<>\"']+@[^@\s<>\"']+\.[^@\s<>\"']+$")

_SECURITY_HEADERS = {
    "X-Content-Type-Options": "nosniff",
    "X-Frame-Options": "DENY",
    "Referrer-Policy": "no-referrer",
    "Content-Security-Policy": "default-src 'none'; style-src 'unsafe-inline'; frame-ancestors 'none'",
}


@web.middleware
async def _security_headers_middleware(request: web.Request, handler):
    resp = await handler(request)
    for hdr, val in _SECURITY_HEADERS.items():
        resp.headers.setdefault(hdr, val)
    if request.path == "/health":
        resp.headers.setdefault("Cache-Control", "no-store")
    return resp

_BASE_STYLE = """
body {
  font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif;
  line-height: 1.6;
  color: #1f2937;
  background: #f8fafc;
  margin: 0;
  padding: 32px 16px;
}
main {
  max-width: 760px;
  margin: 0 auto;
  background: #ffffff;
  border: 1px solid #e2e8f0;
  border-radius: 12px;
  padding: 32px;
  box-shadow: 0 1px 3px rgba(15, 23, 42, 0.06);
}
h1, h2 { color: #0f172a; margin-top: 0; }
h2 { margin-top: 24px; font-size: 1.15rem; }
code {
  background: #f1f5f9;
  padding: 2px 6px;
  border-radius: 4px;
  font-size: 0.92em;
}
a { color: #2563eb; text-decoration: none; }
a:hover { text-decoration: underline; }
.badge {
  display: inline-block;
  background: #eff6ff;
  color: #1d4ed8;
  border: 1px solid #bfdbfe;
  border-radius: 999px;
  padding: 4px 12px;
  font-size: 0.85rem;
  font-weight: 600;
  margin-bottom: 12px;
}
footer {
  margin-top: 28px;
  padding-top: 16px;
  border-top: 1px solid #e2e8f0;
  font-size: 0.92rem;
  color: #475569;
}
""".strip()


def normalize_site_verification_token(raw: str) -> str:
    """Извлекает безопасный токен Google Search Console из meta-тега, имени html-файла или строки."""
    cleaned = (raw or "").strip()
    if not cleaned:
        return ""
    meta_match = _VERIFICATION_META_RE.search(cleaned)
    if meta_match:
        cleaned = meta_match.group(1)
    if cleaned.startswith("google") and cleaned.endswith(".html") and len(cleaned) > len("google.html"):
        cleaned = cleaned[len("google") : -len(".html")]
    if _VERIFICATION_TOKEN_RE.fullmatch(cleaned):
        return cleaned
    return ""


def render_home_html(site_verification: str = "", base_url: str = "") -> str:
    """Генерирует HTML главной страницы приложения uruguay-pulse-bot для Google OAuth Branding."""
    token = normalize_site_verification_token(site_verification)
    meta_tag = (
        f'\n  <meta name="google-site-verification" content="{html.escape(token, quote=True)}">'
        if token
        else ""
    )
    canonical_line = (
        f'<p>Service URL: <code>{html.escape(base_url.rstrip("/"))}</code></p>'
        if base_url.strip()
        else ""
    )
    return f"""<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">{meta_tag}
  <title>uruguay-pulse-bot — Telegram Chat Archive to Google Drive</title>
  <style>{_BASE_STYLE}</style>
</head>
<body>
  <main>
    <div class="badge">Personal Self-Hosted Automation</div>
    <h1>uruguay-pulse-bot</h1>
    <p>
      <strong>uruguay-pulse-bot</strong> is a private, single-owner Telegram bot that exports text messages from
      owner-selected public Telegram channels and chats into Markdown (<code>.md</code>) files formatted for
      Google NotebookLM and saves them directly into the owner's Google Drive.
    </p>

    <h2>How Google Drive Access Is Used</h2>
    <ul>
      <li>Requests only the narrow, non-sensitive <code>https://www.googleapis.com/auth/drive.file</code> scope.</li>
      <li>Creates and updates only its own export folder and chat subfolders on Google Drive.</li>
      <li>Cannot view, read, modify, or delete any other files in the owner's Google Drive.</li>
    </ul>

    <h2>О проекте</h2>
    <p>
      Персональный бот для автоматической выгрузки текстовой истории выбранных Telegram-чатов в
      <code>.md</code>-архивы на личный Google Диск (режим <code>drive.file</code> без доступа к остальным файлам).
    </p>
    {canonical_line}
    <footer>
      <a href="/privacy">Privacy Policy / Политика конфиденциальности</a>
      &nbsp;·&nbsp;
      <a href="/health">Service Health</a>
    </footer>
  </main>
</body>
</html>
"""


def render_privacy_html(contact_email: str = "") -> str:
    """Генерирует страницу Privacy Policy для Google OAuth Branding."""
    cleaned_email = contact_email.strip()
    safe_email = html.escape(cleaned_email, quote=True) if _EMAIL_RE.fullmatch(cleaned_email) else ""
    contact_block = (
        f'If you have any questions regarding privacy or data handling, contact the owner at '
        f'<a href="mailto:{safe_email}">{safe_email}</a>.'
        if safe_email
        else "If you have any questions regarding privacy or data handling, contact the application owner via the support email configured in Google Cloud Console."
    )
    return f"""<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>Privacy Policy — uruguay-pulse-bot</title>
  <style>{_BASE_STYLE}</style>
</head>
<body>
  <main>
    <div class="badge">Privacy Policy</div>
    <h1>Privacy Policy for uruguay-pulse-bot</h1>
    <p><em>Effective date: November 13, 2026</em></p>

    <h2>1. Overview &amp; Single-Owner Operation</h2>
    <p>
      <strong>uruguay-pulse-bot</strong> is a private, self-hosted personal automation tool operated solely by its owner.
      Access to the Telegram bot is restricted exclusively to the configured owner Telegram user ID(s).
    </p>

    <h2>2. Google User Data Accessed</h2>
    <p>
      When authorized by the owner via Google OAuth 2.0, uruguay-pulse-bot requests only the
      <code>https://www.googleapis.com/auth/drive.file</code> permission. This scope grants access strictly to the
      folder and Markdown (<code>.md</code>) archive files created by uruguay-pulse-bot itself on the owner's Google Drive.
      The application does not access, read, modify, or delete any unrelated files on the owner's Google Drive.
    </p>

    <h2>3. Storage, Retention &amp; No Third-Party Sharing</h2>
    <ul>
      <li>OAuth credentials and chat archive caches are stored exclusively in the owner's private deployment storage.</li>
      <li>No Google user data or Telegram data is sold, rented, shared with third parties, used for advertising, or used to train external AI models.</li>
      <li>The owner can disconnect Google Drive inside the bot (<code>/gdrive</code>) or revoke access at any time at <a href="https://myaccount.google.com/permissions">myaccount.google.com/permissions</a>.</li>
    </ul>

    <h2>4. Google API Services User Data Policy</h2>
    <p>
      uruguay-pulse-bot's use and transfer to any other app of information received from Google APIs will adhere to the
      <a href="https://developers.google.com/terms/api-services-user-data-policy">Google API Services User Data Policy</a>,
      including the Limited Use requirements.
    </p>

    <h2>5. Contact / Контакты</h2>
    <p>{contact_block}</p>

    <footer>
      <a href="/">&larr; Back to uruguay-pulse-bot Home</a>
    </footer>
  </main>
</body>
</html>
"""


def register_public_routes(
    app: web.Application,
    site_verification: str = "",
    contact_email: str = "",
    base_url: str = "",
    cron_secret: str = "",
    on_cron_trigger: Optional[Callable[[], Awaitable[bool]]] = None,
) -> None:
    """Регистрирует публичные маршруты `/`, `/privacy`, `/health` (и verification / cron-trigger при настройке)."""
    if _security_headers_middleware not in app.middlewares:
        app.middlewares.append(_security_headers_middleware)
    home_html = render_home_html(site_verification=site_verification, base_url=base_url)
    privacy_html = render_privacy_html(contact_email=contact_email)
    token = normalize_site_verification_token(site_verification)

    async def handle_home(_request: web.Request) -> web.Response:
        return web.Response(text=home_html, content_type="text/html", charset="utf-8")

    async def handle_privacy(_request: web.Request) -> web.Response:
        return web.Response(text=privacy_html, content_type="text/html", charset="utf-8")

    async def handle_health(_request: web.Request) -> web.Response:
        return web.json_response({"status": "ok"})

    async def handle_cron_trigger(request: web.Request) -> web.Response:
        if not cron_secret or on_cron_trigger is None:
            return web.json_response({"error": "not_configured"}, status=404)
        provided = (request.headers.get("X-Cron-Secret") or "").strip()
        if not provided:
            auth_header = (request.headers.get("Authorization") or "").strip()
            if auth_header.lower().startswith("bearer "):
                provided = auth_header[7:].strip()
        if not provided or not hmac.compare_digest(
            provided.encode("utf-8"), cron_secret.encode("utf-8")
        ):
            return web.json_response({"error": "forbidden"}, status=403)
        started = await on_cron_trigger()
        return web.json_response({"status": "accepted", "triggered": bool(started)}, status=202)

    app.router.add_get("/", handle_home)
    app.router.add_get("/privacy", handle_privacy)
    app.router.add_get("/health", handle_health)
    app.router.add_post("/internal/run-schedule", handle_cron_trigger)

    if token:
        verify_filename = f"google{token}.html"

        async def handle_site_verify(_request: web.Request) -> web.Response:
            return web.Response(
                text=f"google-site-verification: {verify_filename}\n",
                content_type="text/plain",
                charset="utf-8",
            )

        app.router.add_get(f"/{verify_filename}", handle_site_verify)


async def start_public_web_server(
    host: str,
    port: int,
    site_verification: str = "",
    contact_email: str = "",
    base_url: str = "",
    cron_secret: str = "",
    on_cron_trigger: Optional[Callable[[], Awaitable[bool]]] = None,
) -> web.AppRunner:
    """Запускает лёгкий HTTP-сервер с главной страницей и Privacy Policy поверх asyncio loop."""
    app = web.Application()
    register_public_routes(
        app,
        site_verification=site_verification,
        contact_email=contact_email,
        base_url=base_url,
        cron_secret=cron_secret,
        on_cron_trigger=on_cron_trigger,
    )
    runner = web.AppRunner(app, access_log=None)
    await runner.setup()
    try:
        site = web.TCPSite(runner, host=host, port=port, shutdown_timeout=5.0)
        await site.start()
    except Exception:
        await runner.cleanup()
        raise
    return runner
