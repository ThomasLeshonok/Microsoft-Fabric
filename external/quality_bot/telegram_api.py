from dataclasses import dataclass
from typing import Protocol

from quality_bot.redact import redact

TELEGRAM_API = "https://api.telegram.org"
REQUEST_TIMEOUT_SECONDS = 30


class HttpResponse(Protocol):
    ok: bool
    status_code: int


class HttpSession(Protocol):
    def post(self, url: str, **kwargs) -> HttpResponse: ...


class TelegramError(RuntimeError):
    pass


@dataclass(frozen=True)
class TelegramApi:
    token: str
    session: HttpSession

    def call(self, method: str, **request) -> None:
        try:
            response = self.session.post(f"{TELEGRAM_API}/bot{self.token}/{method}", timeout=REQUEST_TIMEOUT_SECONDS, **request)
        except OSError as error:
            raise TelegramError(f"Telegram {method} failed: {type(error).__name__}") from None
        if not response.ok:
            raise TelegramError(f"Telegram {method} failed: HTTP {response.status_code}")

    def send_message(self, chat_id: int, text: str, reply_markup: dict | None = None) -> None:
        message = {"chat_id": chat_id, "text": redact(text)}
        if reply_markup:
            message["reply_markup"] = reply_markup
        self.call("sendMessage", json=message)

    def edit_message(self, chat_id: int, message_id: int, text: str, reply_markup: dict) -> None:
        message = {"chat_id": chat_id, "message_id": message_id, "text": redact(text), "reply_markup": reply_markup}
        self.call("editMessageText", json=message)

    def send_document(self, chat_id: int, filename: str, content: bytes) -> None:
        self.call("sendDocument", data={"chat_id": chat_id}, files={"document": (filename, content, "text/html")})

    def answer_callback(self, callback_id: str) -> None:
        self.call("answerCallbackQuery", json={"callback_query_id": callback_id})

    def set_webhook(self, url: str, secret_token: str, allowed_updates: list) -> None:
        self.call("setWebhook", json={"url": url, "secret_token": secret_token, "allowed_updates": allowed_updates})
