from datetime import datetime
import json
from typing import Optional, List
from pydantic import BaseModel, Field

date_time_format = "%Y-%m-%d %H:%M:%S"


def date_to_json_serialize(obj):
    if isinstance(obj, datetime):
        return obj.isoformat()
    raise TypeError(f"Type {type(obj)} not serializable")


class TelegaMessage(BaseModel):
    """Telegram message representation (extended from DmitriiK/telegram_rag_search)."""

    msg_id: int = Field(description="Telegram message id, unique for particular chat or channel")
    msg_date: datetime = Field(description="Date of message creation")
    user_id: Optional[str] = Field(description="Author/sender id", default=None)
    user_name: Optional[str] = Field(description="Author or channel name", default=None)
    chat_id: Optional[int] = Field(description="Channel or group id", default=None)
    channel_username: Optional[str] = Field(description="Public channel username without @", default=None)
    reply_to_msg_id: Optional[int] = Field(
        description="Reference to the message this post is responding to",
        default=None,
    )
    msg_text: str = Field(description="Text of the message", default="")
    is_in_family: Optional[bool] = Field(
        description="Attribute that defines whether this message belongs to context topic (family)",
        default=False,
    )
    merged_msg_ids: List[int] = Field(
        description="All message IDs merged into this post chunk (when consecutive short posts are merged)",
        default_factory=list,
    )

    def build_post_link(self, fallback_username: Optional[str] = None) -> Optional[str]:
        """Builds a clickable link to the original Telegram post."""
        username = (self.channel_username or fallback_username or "").strip().lstrip("@")
        if username:
            return f"https://t.me/{username}/{self.msg_id}"
        if self.chat_id:
            clean_id = str(abs(self.chat_id))
            if clean_id.startswith("100") and len(clean_id) > 10:
                clean_id = clean_id[3:]
            return f"https://t.me/c/{clean_id}/{self.msg_id}"
        return None

    def __str__(self) -> str:
        return f"{self.msg_date.strftime(date_time_format)}; {self.msg_text}"

    def __repr__(self) -> str:
        return f"{self.msg_id}:{self.msg_date.strftime(date_time_format)}; {self.msg_text}"

    def __eq__(self, other) -> bool:
        if isinstance(other, TelegaMessage):
            return other.msg_id == self.msg_id
        return False

    def __hash__(self) -> int:
        return self.msg_id

    def to_dict(self) -> dict:
        return self.model_dump()


class TelegaMessageByFamily(TelegaMessage):
    is_in_family: Optional[bool] = Field(
        description="Attribute that defines whether this message belongs to context topic (family)",
        default=None,
    )


def convert_to_json_list(messages: List[TelegaMessage]) -> str:
    dss = [msg.model_dump() for msg in messages]
    return json.dumps(dss, default=date_to_json_serialize, ensure_ascii=False, indent=2)
