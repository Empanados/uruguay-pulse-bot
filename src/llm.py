import logging
import time
from dataclasses import dataclass, field
from typing import Dict, List, Optional
import httpx

import src.config as cfg
from src.data_classes import TelegaMessage

logger = logging.getLogger(__name__)


@dataclass
class DialogSession:
    """Stores per-user conversation state for multi-turn Q&A."""

    previous_interaction_id: Optional[str] = None
    history: List[Dict[str, str]] = field(default_factory=list)
    last_topic_keywords: str = ""


def format_messages_for_context(messages: List[TelegaMessage]) -> str:
    """Formats retrieved Telegram posts with dates, IDs, reply links, and URLs for the LLM prompt."""
    blocks: List[str] = []
    for m in messages:
        date_str = m.msg_date.strftime("%Y-%m-%d %H:%M")
        link = m.build_post_link(fallback_username=cfg.channel_username)
        link_str = f" | Ссылка: {link}" if link else ""
        reply_str = f" | Ответ на пост #{m.reply_to_msg_id}" if m.reply_to_msg_id else ""
        role_str = "[Основной пост/ветка]" if m.is_in_family else "[Соседний пост по времени]"
        blocks.append(
            f"--- Пост #{m.msg_id} ({date_str}{reply_str}{link_str}) {role_str} ---\n{m.msg_text}"
        )
    return "\n\n".join(blocks)


def build_system_instruction(chat_description: str = "") -> str:
    desc = chat_description or cfg.chat_description
    return (
        f"Ты — точный и полезный ИИ-ассистент для поиска ответов по архиву Telegram-канала ({desc}).\n"
        "Правила ответа:\n"
        "1. Отвечай ТОЛЬКО на основе предоставленных постов из архива канала и контекста текущего диалога.\n"
        "2. Обращай внимание на хронологию (`дата поста`) и связки ответов (`Ответ на пост #ID`), "
        "так как одна мысль автора может продолжаться в нескольких соседних постах.\n"
        "3. Обязательно подкрепляй факты кликабельными ссылками на посты в формате Markdown: "
        "[Пост #ID от ДД.ММ.ГГГГ](ссылка) (если ссылка указана у поста) или просто Пост #ID.\n"
        "4. Если в найденных постах нет точного ответа на вопрос, честно скажи об этом и перечисли, "
        "какая смежная информация нашлась в канале.\n"
        "5. Отвечай на русском языке, структурированно и по делу."
    )


def build_rag_prompt(question: str, messages: List[TelegaMessage]) -> str:
    context_text = format_messages_for_context(messages)
    return (
        f"Ниже приведены наиболее релевантные посты из Telegram-канала (включая связанные ответы и соседние сообщения):\n\n"
        f"{context_text}\n\n"
        f"Вопрос пользователя: {question}"
    )


class HybridLLMClient:
    """
    Supports both:
    - Google Gemini API (`google-genai` Interactions API with `gemini-3.8-flash` and `previous_interaction_id`)
    - Local Ollama (`/api/chat` endpoint)
    """

    def __init__(self, provider: Optional[str] = None):
        self.provider = (provider or cfg.LLM_PROVIDER).lower().strip()
        self._gemini_client = None
        self.sessions: Dict[int, DialogSession] = {}

    def get_session(self, user_id: int) -> DialogSession:
        if user_id not in self.sessions:
            self.sessions[user_id] = DialogSession()
        return self.sessions[user_id]

    def reset_session(self, user_id: int):
        self.sessions[user_id] = DialogSession()

    def build_search_query(self, user_id: int, question: str) -> str:
        """
        Enriches short follow-up questions with recent user questions so hybrid search
        keeps finding posts on the active topic.
        """
        session = self.get_session(user_id)
        if not session.history:
            return question
        # If follow-up question is short or references previous context, append previous question terms
        if len(question.split()) <= 7 and session.last_topic_keywords:
            return f"{session.last_topic_keywords} {question}"
        return question

    def _get_gemini_client(self):
        if self._gemini_client is None:
            from google import genai

            if not cfg.GEMINI_API_KEY or cfg.GEMINI_API_KEY == "your_gemini_api_key_here":
                raise RuntimeError(
                    "Не задан GEMINI_API_KEY в файле .env! Получите бесплатный ключ на https://aistudio.google.com"
                )
            self._gemini_client = genai.Client(api_key=cfg.GEMINI_API_KEY)
        return self._gemini_client

    def ask(
        self,
        question: str,
        messages: List[TelegaMessage],
        user_id: int = 0,
        use_memory: bool = True,
    ) -> str:
        session = self.get_session(user_id)
        prompt = build_rag_prompt(question=question, messages=messages)
        sys_instruction = build_system_instruction(cfg.chat_description)

        if self.provider == "ollama":
            answer = self._ask_ollama(
                prompt=prompt,
                sys_instruction=sys_instruction,
                session=session if use_memory else DialogSession(),
            )
        else:
            answer = self._ask_gemini(
                prompt=prompt,
                sys_instruction=sys_instruction,
                session=session if use_memory else DialogSession(),
            )

        if use_memory:
            session.history.append({"role": "user", "content": question})
            session.history.append({"role": "assistant", "content": answer})
            # Keep last 6 turns (12 messages) to avoid unbounded growth
            if len(session.history) > 12:
                session.history = session.history[-12:]
            session.last_topic_keywords = question

        return answer

    def _ask_gemini(
        self,
        prompt: str,
        sys_instruction: str,
        session: DialogSession,
    ) -> str:
        client = self._get_gemini_client()
        primary_model = cfg.GEMINI_MODEL
        # Replace deprecated model names if accidentally configured in .env
        if any(dep in primary_model for dep in ("gemini-2.5", "gemini-2.0", "gemini-1.5")):
            primary_model = "gemini-3.8-flash"

        # Candidate models to try in case of temporary 503 / high-demand outage
        candidate_models = [primary_model]
        for alt in ("gemini-3-flash-preview", "gemini-3.1-flash-lite"):
            if alt not in candidate_models:
                candidate_models.append(alt)

        last_error = None
        for model_name in candidate_models:
            for attempt in range(2):
                kwargs = {
                    "model": model_name,
                    "input": prompt,
                    "system_instruction": sys_instruction,
                }
                if session.previous_interaction_id:
                    kwargs["previous_interaction_id"] = session.previous_interaction_id

                try:
                    logger.info(f"Запрос к Gemini API (модель: {model_name}, попытка: {attempt + 1})...")
                    interaction = client.interactions.create(**kwargs)
                    session.previous_interaction_id = interaction.id
                    return interaction.output_text or "Не удалось получить текстовый ответ от модели."
                except Exception as e:
                    last_error = e
                    err_str = str(e).lower()
                    # If previous_interaction_id expired or invalid, reset and retry without it
                    if session.previous_interaction_id and any(w in err_str for w in ("interaction", "not found", "expired", "invalid")):
                        logger.info(f"Сброс истекшего previous_interaction_id ({e}), повтор...")
                        session.previous_interaction_id = None
                        continue

                    # If temporary high demand, 503, or rate limit
                    is_overloaded = any(
                        s in err_str for s in ("503", "high demand", "service_unavailable", "429", "resource_exhausted", "deadline")
                    )
                    if is_overloaded:
                        logger.warning(
                            f"Модель {model_name} временно перегружена/недоступна ({e}). "
                            f"{'Пробую резервную модель...' if attempt == 1 else 'Повтор через 2с...'}"
                        )
                        if attempt == 0:
                            time.sleep(2.0)
                            continue
                        else:
                            break  # Move to next candidate model in list
                    else:
                        logger.error(f"Ошибка вызова модели {model_name}: {e}")
                        break  # Non-transient error for this model, try next candidate

        # If all candidates failed, raise user-friendly RuntimeError
        err_str = str(last_error).lower() if last_error else ""
        if any(s in err_str for s in ("503", "high demand", "service_unavailable")):
            raise RuntimeError(
                "Серверы Google Gemini сейчас испытывают высокую нагрузку (ошибка 503). "
                "Пожалуйста, повторите вопрос через 10–15 секунд."
            )
        elif any(s in err_str for s in ("429", "resource_exhausted")):
            raise RuntimeError(
                "Превышен лимит запросов к Gemini API (ошибка 429). "
                "Пожалуйста, подождите полминуты перед следующим вопросом."
            )
        raise last_error

    def _ask_ollama(
        self,
        prompt: str,
        sys_instruction: str,
        session: DialogSession,
    ) -> str:
        ollama_messages = [{"role": "system", "content": sys_instruction}]
        for turn in session.history[-6:]:
            ollama_messages.append(turn)
        ollama_messages.append({"role": "user", "content": prompt})

        url = f"{cfg.OLLAMA_BASE_URL}/api/chat"
        payload = {
            "model": cfg.OLLAMA_MODEL,
            "messages": ollama_messages,
            "stream": False,
        }
        with httpx.Client(timeout=180.0) as http_client:
            resp = http_client.post(url, json=payload)
            resp.raise_for_status()
            data = resp.json()
            return data.get("message", {}).get("content", "Пустой ответ от Ollama.")
