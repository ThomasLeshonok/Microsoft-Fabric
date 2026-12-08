import argparse
import os

import requests
from dotenv import find_dotenv, load_dotenv

from quality_bot.telegram_api import TelegramApi

ALLOWED_UPDATES = ["message", "callback_query"]


def parse_arguments() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Point the Telegram bot at the quality bot Azure Function.")
    parser.add_argument("--url", required=True, help="https://<function-app>.azurewebsites.net/api/telegram")
    return parser.parse_args()


def main() -> None:
    load_dotenv(find_dotenv(usecwd=True))
    arguments = parse_arguments()
    telegram = TelegramApi(os.environ["TELEGRAM_BOT_TOKEN"], requests.Session())
    telegram.set_webhook(arguments.url, os.environ["TELEGRAM_WEBHOOK_SECRET"], ALLOWED_UPDATES)
    print(f"Webhook set to {arguments.url}")


if __name__ == "__main__":
    main()
