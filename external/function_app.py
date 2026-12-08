import logging
import os
from functools import cache

import azure.functions as func
from quality_bot.bot import QualityBot
from quality_bot.settings import (
    WEBHOOK_SECRET_HEADER,
    Settings,
    build_bot,
    is_valid_secret,
)

LOGGER = logging.getLogger("quality_bot.webhook")
app = func.FunctionApp(http_auth_level=func.AuthLevel.ANONYMOUS)


@cache
def settings() -> Settings:
    return Settings.from_environment(os.environ)


@cache
def quality_bot() -> QualityBot:
    return build_bot(settings(), os.environ)


def handle_webhook(request: func.HttpRequest, expected_secret: str, bot: QualityBot) -> func.HttpResponse:
    if not is_valid_secret(request.headers.get(WEBHOOK_SECRET_HEADER), expected_secret):
        return func.HttpResponse(status_code=401)
    try:
        bot.handle(request.get_json())
    except Exception:
        LOGGER.exception("Telegram update failed")
    return func.HttpResponse(status_code=200)


@app.route(route="telegram", methods=["POST"])
def telegram_webhook(req: func.HttpRequest) -> func.HttpResponse:
    return handle_webhook(req, settings().webhook_secret, quality_bot())
