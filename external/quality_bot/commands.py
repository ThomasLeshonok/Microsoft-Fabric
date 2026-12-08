from dataclasses import dataclass

SUITES = ("taxi", "air_quality", "weather", "fx", "worldbank", "gold")
ALL_SUITES = "all"
SUITE_BUTTONS = (
    ("weather", "Weather"),
    ("air_quality", "Air quality"),
    ("taxi", "Taxi"),
    ("fx", "Exchange (fx)"),
    ("worldbank", "World Bank"),
    ("gold", "Gold"),
)
MENU = "menu"
ARGUMENT_SEPARATOR = ":"
KEYBOARD_COLUMNS = 2


class UnknownSuite(ValueError):
    pass


@dataclass(frozen=True)
class Command:
    chat_id: int
    name: str
    arguments: tuple
    callback_id: str | None = None
    message_id: int | None = None


def _callback_command(query: dict) -> Command | None:
    data = query.get("data", "")
    message = query.get("message")
    if not data or not message:
        return None
    name, _, argument = data.partition(ARGUMENT_SEPARATOR)
    return Command(message["chat"]["id"], name, (argument,) if argument else (), query["id"], message.get("message_id"))


def _text_command(message: dict) -> Command | None:
    words = (message.get("text") or "").split()
    if not words or not words[0].startswith("/"):
        return None
    name = words[0][1:].split("@", 1)[0].lower()
    return Command(message["chat"]["id"], name, tuple(words[1:]))


def parse_update(update: dict) -> Command | None:
    if "callback_query" in update:
        return _callback_command(update["callback_query"])
    if "message" in update:
        return _text_command(update["message"])
    return None


def parse_suites(words: tuple) -> tuple:
    names = tuple(dict.fromkeys(name.strip().lower() for word in words for name in word.split(",") if name.strip()))
    if ALL_SUITES in names:
        return ()
    unknown = [name for name in names if name not in SUITES]
    if unknown:
        raise UnknownSuite(f"Unknown suite {', '.join(unknown)}. Choose from {', '.join(SUITES)} or {ALL_SUITES}.")
    return names


def _button(text: str, command: str, argument: str = "") -> dict:
    return {"text": text, "callback_data": f"{command}{ARGUMENT_SEPARATOR}{argument}" if argument else command}


def main_keyboard() -> dict:
    return {
        "inline_keyboard": [
            [_button("Last", "last"), _button("Status", "status")],
            [_button("Quality all", "quality", ALL_SUITES), _button("Quality ›", "quality")],
        ]
    }


def suite_keyboard() -> dict:
    buttons = [_button(label, "quality", name) for name, label in SUITE_BUTTONS]
    rows = [buttons[index : index + KEYBOARD_COLUMNS] for index in range(0, len(buttons), KEYBOARD_COLUMNS)]
    return {"inline_keyboard": [*rows, [_button("‹ Back", MENU)]]}
