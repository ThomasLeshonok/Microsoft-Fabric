import hmac
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime

import requests
from fabric_client.auth import credential
from fabric_client.jobs import FabricJobs

from quality_bot.bot import QualityBot
from quality_bot.results import OneLakeResults
from quality_bot.telegram_api import TelegramApi

WEBHOOK_SECRET_HEADER = "X-Telegram-Bot-Api-Secret-Token"


def parse_chat_ids(text: str) -> frozenset:
    chat_ids = frozenset(int(part) for part in text.split(",") if part.strip())
    if not chat_ids:
        raise ValueError("TELEGRAM_ALLOWED_CHAT_IDS must list at least one chat id")
    return chat_ids


def is_valid_secret(received: str | None, expected: str) -> bool:
    return bool(received) and hmac.compare_digest(received.encode(), expected.encode())


@dataclass(frozen=True)
class Settings:
    telegram_token: str
    webhook_secret: str
    allowed_chat_ids: frozenset
    workspace_id: str
    notebook_id: str
    silver_lakehouse_id: str

    @classmethod
    def from_environment(cls, environment: Mapping[str, str]) -> "Settings":
        webhook_secret = environment.get("TELEGRAM_WEBHOOK_SECRET", "")
        if not webhook_secret:
            raise ValueError("TELEGRAM_WEBHOOK_SECRET must be set")
        return cls(
            telegram_token=environment["TELEGRAM_BOT_TOKEN"],
            webhook_secret=webhook_secret,
            allowed_chat_ids=parse_chat_ids(environment.get("TELEGRAM_ALLOWED_CHAT_IDS", "")),
            workspace_id=environment["FABRIC_WORKSPACE_ID"],
            notebook_id=environment["DATA_QUALITY_NOTEBOOK_ID"],
            silver_lakehouse_id=environment["SILVER_LAKEHOUSE_ID"],
        )


def build_bot(settings: Settings, environment: Mapping[str, str]) -> QualityBot:
    token_credential = credential(environment)
    session = requests.Session()
    return QualityBot(
        telegram=TelegramApi(settings.telegram_token, session),
        jobs=FabricJobs(settings.workspace_id, token_credential, session),
        results=OneLakeResults(token_credential, settings.workspace_id, settings.silver_lakehouse_id),
        notebook_id=settings.notebook_id,
        allowed_chat_ids=settings.allowed_chat_ids,
        now=lambda: datetime.now(UTC),
    )
