import inspect
import json
import traceback
from datetime import UTC, datetime

import azure.functions as func
import pytest
from function_app import app, handle_webhook
from notebook_loader import load
from quality_bot.bot import HELP_TEXT, NO_JOB_YET, NO_RUN_YET, QualityBot
from quality_bot.commands import SUITE_BUTTONS, SUITES, UnknownSuite, parse_suites
from quality_bot.redact import REDACTIONS, redact
from quality_bot.settings import (
    WEBHOOK_SECRET_HEADER,
    Settings,
    is_valid_secret,
    parse_chat_ids,
)
from quality_bot.telegram_api import TelegramApi, TelegramError

ALLOWED_CHAT = 42
STRANGER_CHAT = 7
NOTEBOOK_ID = "nb-quality"
NOW = datetime(2026, 12, 1, 8, 30, tzinfo=UTC)
RUN_ID = "20261201T083000Z"
TOKEN = "123456:SECRET-TOKEN"
WEBHOOK_SECRET = "webhook-secret"


class FakeTelegram:
    def __init__(self):
        self.messages, self.edits, self.documents, self.callbacks = [], [], [], []

    def send_message(self, chat_id, text, reply_markup=None):
        self.messages.append((chat_id, text, reply_markup))

    def edit_message(self, chat_id, message_id, text, reply_markup):
        self.edits.append((chat_id, message_id, text, reply_markup))

    def send_document(self, chat_id, filename, content):
        self.documents.append((chat_id, filename, content))

    def answer_callback(self, callback_id):
        self.callbacks.append(callback_id)


class FakeFabricJobs:
    def __init__(self, *instances, error=None):
        self.instances = list(instances)
        self.error = error
        self.started = []

    def start_notebook(self, item_id, parameters):
        if self.error:
            raise self.error
        self.started.append((item_id, parameters))
        return "https://api.fabric.microsoft.com/v1/jobs/1"

    def job_instances(self, item_id):
        return self.instances


class FakeResults:
    def __init__(self, run_id=None):
        self.run_id = run_id
        self.files = {"message.txt": "✅ Data quality run old".encode(), "report.html": b"<!doctype html>"}

    def latest_run_id(self):
        return self.run_id

    def read(self, run_id, name):
        return self.files[name]


def quality_bot(jobs=None, results=None):
    telegram = FakeTelegram()
    bot = QualityBot(telegram, jobs or FakeFabricJobs(), results or FakeResults(), NOTEBOOK_ID, frozenset({ALLOWED_CHAT}), lambda: NOW)
    return bot, telegram


def message(text, chat_id=ALLOWED_CHAT):
    return {"update_id": 1, "message": {"message_id": 5, "chat": {"id": chat_id}, "text": text}}


MENU_MESSAGE_ID = 9


def callback(data, chat_id=ALLOWED_CHAT):
    return {"update_id": 2, "callback_query": {"id": "cb-1", "data": data, "message": {"message_id": MENU_MESSAGE_ID, "chat": {"id": chat_id}}}}


def texts(telegram):
    return [text for _, text, _ in telegram.messages]


def button_data(keyboard):
    return [button["callback_data"] for row in keyboard["inline_keyboard"] for button in row]


MAIN_MENU = ["last", "status", "quality:all", "quality"]
SUITE_PAGE = ["quality:weather", "quality:air_quality", "quality:taxi", "quality:fx", "quality:worldbank", "quality:gold", "menu"]


def test_quality_command_starts_the_notebook_with_the_asking_chat():
    jobs = FakeFabricJobs()
    bot, telegram = quality_bot(jobs)

    bot.handle(message("/quality weather"))

    assert jobs.started == [(NOTEBOOK_ID, {"suites": "weather", "run_id": RUN_ID, "telegram_chat_id": "42"})]
    [(chat_id, text, _)] = telegram.messages
    assert chat_id == ALLOWED_CHAT
    assert text.startswith(f"Started weather checks, run {RUN_ID}.")


def test_quality_command_addressed_to_the_bot_name_works_in_groups():
    jobs = FakeFabricJobs()
    bot, _ = quality_bot(jobs)

    bot.handle(message("/quality@nyc_quality_bot taxi,fx"))

    assert jobs.started[0][1]["suites"] == "taxi,fx"


def test_quality_without_arguments_offers_each_suite_and_back():
    jobs = FakeFabricJobs()
    bot, telegram = quality_bot(jobs)

    bot.handle(message("/quality"))

    [(_, _, keyboard)] = telegram.messages
    assert button_data(keyboard) == SUITE_PAGE
    assert jobs.started == []


def test_start_shows_the_main_menu():
    bot, telegram = quality_bot()

    bot.handle(message("/start"))

    [(_, text, keyboard)] = telegram.messages
    assert (text, button_data(keyboard)) == (HELP_TEXT, MAIN_MENU)


def test_quality_button_turns_the_menu_into_the_suite_page_and_back_returns():
    jobs = FakeFabricJobs()
    bot, telegram = quality_bot(jobs)

    bot.handle(callback("quality"))
    bot.handle(callback("menu"))

    [(_, suite_message, _, suite_keyboard), (_, menu_message, _, menu_keyboard)] = telegram.edits
    assert (suite_message, button_data(suite_keyboard)) == (MENU_MESSAGE_ID, SUITE_PAGE)
    assert (menu_message, button_data(menu_keyboard)) == (MENU_MESSAGE_ID, MAIN_MENU)
    assert (telegram.messages, jobs.started, telegram.callbacks) == ([], [], ["cb-1", "cb-1"])


def test_suite_button_runs_only_that_suite():
    jobs = FakeFabricJobs()
    bot, _ = quality_bot(jobs)

    bot.handle(callback("quality:air_quality"))

    assert jobs.started[0][1]["suites"] == "air_quality"


def test_last_and_status_buttons_answer_like_their_commands():
    bot, telegram = quality_bot(results=FakeResults(RUN_ID))

    bot.handle(callback("last"))
    bot.handle(callback("status"))

    assert texts(telegram) == ["✅ Data quality run old", NO_JOB_YET]
    assert len(telegram.documents) == 1


def test_suite_buttons_cover_every_suite_once():
    assert sorted(name for name, _ in SUITE_BUTTONS) == sorted(SUITES)


def test_keyboard_choice_all_answers_the_button_and_runs_every_suite():
    jobs = FakeFabricJobs()
    bot, telegram = quality_bot(jobs)

    bot.handle(callback("quality:all"))

    assert telegram.callbacks == ["cb-1"]
    assert jobs.started[0][1]["suites"] == ""


def test_running_job_blocks_a_second_run():
    jobs = FakeFabricJobs({"status": "Completed", "startTimeUtc": "2026-12-01T07:00:00"}, {"status": "InProgress", "startTimeUtc": "2026-12-01T08:27:41.5"})
    bot, telegram = quality_bot(jobs)

    bot.handle(message("/quality fx"))

    assert texts(telegram) == ["A data quality run is already InProgress, started 2026-12-01 08:27 UTC. Try again when it is done."]
    assert jobs.started == []


def test_unknown_suite_is_answered_without_a_run():
    jobs = FakeFabricJobs()
    bot, telegram = quality_bot(jobs)

    bot.handle(message("/quality rain"))

    assert texts(telegram)[0].startswith("Unknown suite rain.")
    assert jobs.started == []


def test_other_chats_and_non_commands_are_ignored():
    jobs = FakeFabricJobs()
    bot, telegram = quality_bot(jobs)

    for update in (message("/quality weather", STRANGER_CHAT), message("/last", STRANGER_CHAT), callback("quality:all", STRANGER_CHAT), message("hello"), {"update_id": 3}):
        bot.handle(update)

    assert (telegram.messages, telegram.callbacks, jobs.started) == ([], [], [])


def test_last_sends_the_newest_message_and_report():
    bot, telegram = quality_bot(results=FakeResults(RUN_ID))

    bot.handle(message("/last"))

    assert texts(telegram) == ["✅ Data quality run old"]
    assert telegram.documents == [(ALLOWED_CHAT, f"data_quality_{RUN_ID}.html", b"<!doctype html>")]


def test_last_without_runs_says_so():
    bot, telegram = quality_bot()

    bot.handle(message("/last"))

    assert texts(telegram) == [NO_RUN_YET]


def test_status_shows_the_latest_job_with_its_failure_reason():
    jobs = FakeFabricJobs(
        {"status": "Completed", "startTimeUtc": "2026-11-30T08:00:00", "endTimeUtc": "2026-11-30T08:06:00"},
        {
            "status": "Failed",
            "startTimeUtc": "2026-12-01T08:00:10",
            "endTimeUtc": "2026-12-01T08:03:00",
            "failureReason": {"errorCode": "JobFailed", "message": "Spark session could not start"},
        },
    )
    bot, telegram = quality_bot(jobs)

    bot.handle(message("/status"))

    assert texts(telegram) == [
        "Latest data quality job: Failed\nStarted: 2026-12-01 08:00 UTC\nEnded: 2026-12-01 08:03 UTC\nFailure: Spark session could not start"
    ]


def test_status_counts_a_job_not_started_yet_as_the_latest():
    bot, telegram = quality_bot(FakeFabricJobs({"status": "Completed", "startTimeUtc": "2026-11-30T08:00:00"}, {"status": "NotStarted"}))

    bot.handle(message("/status"))

    assert texts(telegram) == ["Latest data quality job: NotStarted\nStarted: not started yet"]


def test_status_without_jobs_says_so():
    bot, telegram = quality_bot()

    bot.handle(message("/status"))

    assert texts(telegram) == [NO_JOB_YET]


@pytest.mark.parametrize("text", ["/start", "/help", "/unknown"])
def test_start_help_and_unknown_commands_explain_the_bot(text):
    bot, telegram = quality_bot()

    bot.handle(message(text))

    assert texts(telegram) == [HELP_TEXT]


WORKSPACE_GUID = "0f6c4a1e-8b2d-4c3a-9e7f-1a2b3c4d5e6f"
NOTEBOOK_GUID = "343CC2D6-1E1D-45B9-AD09-E931448518E9"
FABRIC_URL = f"https://api.fabric.microsoft.com/v1/workspaces/{WORKSPACE_GUID}/items/{NOTEBOOK_GUID}/jobs/instances"
REDACTED_URL = "https://api.fabric.microsoft.com/v1/workspaces/(workspace_id)/items/(item_id)/jobs/instances"


def test_fabric_error_never_shows_workspace_or_item_ids():
    bot, telegram = quality_bot(FakeFabricJobs(error=RuntimeError(f"403 Client Error: Forbidden for url: {FABRIC_URL}")))

    bot.handle(message("/quality gold"))

    assert texts(telegram) == [f"❌ /quality failed: RuntimeError 403 Client Error: Forbidden for url: {REDACTED_URL}"]


@pytest.mark.parametrize(
    "text, expected",
    [
        (FABRIC_URL, REDACTED_URL),
        (f"https://onelake.dfs.fabric.microsoft.com/{WORKSPACE_GUID}/{NOTEBOOK_GUID}/Files", "https://onelake.dfs.fabric.microsoft.com/(id)/(id)/Files"),
        (f"Workspaces/{WORKSPACE_GUID}", "Workspaces/(workspace_id)"),
        ("run 20261201T083000Z, 3 failures", "run 20261201T083000Z, 3 failures"),
    ],
)
def test_redact_replaces_every_fabric_id(text, expected):
    assert redact(text) == expected


def test_telegram_api_redacts_every_text_it_sends():
    session = FakeSession()
    telegram = TelegramApi(TOKEN, session)

    telegram.send_message(ALLOWED_CHAT, f"failed: {FABRIC_URL}")
    telegram.edit_message(ALLOWED_CHAT, MENU_MESSAGE_ID, f"job {NOTEBOOK_GUID}", {"inline_keyboard": []})

    assert [request["json"]["text"] for _, request in session.posts] == [f"failed: {REDACTED_URL}", "job (id)"]


def test_bot_and_notebook_redact_the_same_ids():
    notebook = load(("nb_data_quality", slice(1, 2)))

    assert [(pattern.pattern, pattern.flags, replacement) for pattern, replacement in notebook["REDACTIONS"]] == [
        (pattern.pattern, pattern.flags, replacement) for pattern, replacement in REDACTIONS
    ]


def test_fabric_error_is_reported_to_the_chat():
    bot, telegram = quality_bot(FakeFabricJobs(error=RuntimeError("HTTP 403 InsufficientPrivileges\ndetails")))

    bot.handle(message("/quality gold"))

    assert texts(telegram) == ["❌ /quality failed: RuntimeError HTTP 403 InsufficientPrivileges"]


@pytest.mark.parametrize(
    "words, suites",
    [(("weather",), ("weather",)), (("taxi,FX", "taxi"), ("taxi", "fx")), (("gold", "all"), ())],
)
def test_parse_suites(words, suites):
    assert parse_suites(words) == suites


def test_parse_suites_rejects_unknown_names():
    with pytest.raises(UnknownSuite, match="rain"):
        parse_suites(("weather,rain",))


class FakeResponse:
    def __init__(self, status_code=200):
        self.status_code = status_code
        self.ok = status_code < 400


class FakeSession:
    def __init__(self, response=None, error=None):
        self.response, self.error = response or FakeResponse(), error
        self.posts = []

    def post(self, url, **kwargs):
        self.posts.append((url, kwargs))
        if self.error:
            raise self.error
        return self.response


def test_telegram_api_posts_bot_methods():
    session = FakeSession()
    telegram = TelegramApi(TOKEN, session)

    telegram.send_message(ALLOWED_CHAT, "hi", reply_markup={"inline_keyboard": []})
    telegram.send_document(ALLOWED_CHAT, "report.html", b"<html>")
    telegram.edit_message(ALLOWED_CHAT, MENU_MESSAGE_ID, "menu", {"inline_keyboard": []})

    (message_url, message_request), (document_url, document_request), (edit_url, edit_request) = session.posts
    assert message_url == f"https://api.telegram.org/bot{TOKEN}/sendMessage"
    assert message_request["json"] == {"chat_id": ALLOWED_CHAT, "text": "hi", "reply_markup": {"inline_keyboard": []}}
    assert document_url.endswith("/sendDocument")
    assert document_request["files"] == {"document": ("report.html", b"<html>", "text/html")}
    assert edit_url.endswith("/editMessageText")
    assert edit_request["json"] == {"chat_id": ALLOWED_CHAT, "message_id": MENU_MESSAGE_ID, "text": "menu", "reply_markup": {"inline_keyboard": []}}


@pytest.mark.parametrize(
    "session, expected",
    [
        (FakeSession(FakeResponse(401)), "Telegram sendMessage failed: HTTP 401"),
        (FakeSession(error=ConnectionError(f"https://api.telegram.org/bot{TOKEN}/sendMessage refused")), "Telegram sendMessage failed: ConnectionError"),
    ],
)
def test_telegram_errors_never_contain_the_token(session, expected):
    with pytest.raises(TelegramError) as raised:
        TelegramApi(TOKEN, session).send_message(ALLOWED_CHAT, "hi")

    assert str(raised.value) == expected
    assert TOKEN not in "".join(traceback.format_exception(raised.value))


def environment(**overrides):
    return {
        "TELEGRAM_BOT_TOKEN": TOKEN,
        "TELEGRAM_WEBHOOK_SECRET": WEBHOOK_SECRET,
        "TELEGRAM_ALLOWED_CHAT_IDS": "42, -100123",
        "FABRIC_WORKSPACE_ID": "ws",
        "DATA_QUALITY_NOTEBOOK_ID": NOTEBOOK_ID,
        "SILVER_LAKEHOUSE_ID": "lh-silver",
        **overrides,
    }


def test_settings_require_an_allowed_chat_and_a_webhook_secret():
    assert Settings.from_environment(environment()).allowed_chat_ids == {42, -100123}
    with pytest.raises(ValueError, match="at least one chat id"):
        parse_chat_ids(" , ")
    with pytest.raises(ValueError, match="at least one chat id"):
        Settings.from_environment(environment(TELEGRAM_ALLOWED_CHAT_IDS=""))
    with pytest.raises(ValueError, match="TELEGRAM_WEBHOOK_SECRET"):
        Settings.from_environment(environment(TELEGRAM_WEBHOOK_SECRET=""))


def test_webhook_secret_must_match_exactly():
    assert is_valid_secret(WEBHOOK_SECRET, WEBHOOK_SECRET)
    assert not is_valid_secret(None, WEBHOOK_SECRET)
    assert not is_valid_secret("", WEBHOOK_SECRET)
    assert not is_valid_secret("webhook-secreT", WEBHOOK_SECRET)


class RecordingBot:
    def __init__(self, error=None):
        self.updates, self.error = [], error

    def handle(self, update):
        self.updates.append(update)
        if self.error:
            raise self.error


def webhook_request(secret):
    headers = {WEBHOOK_SECRET_HEADER: secret} if secret else {}
    return func.HttpRequest("POST", "/api/telegram", headers=headers, body=json.dumps(message("/status")).encode())


def test_webhook_rejects_requests_without_the_secret():
    bot = RecordingBot()

    responses = [handle_webhook(webhook_request(secret), WEBHOOK_SECRET, bot) for secret in (None, "guess")]

    assert [response.status_code for response in responses] == [401, 401]
    assert bot.updates == []


def test_webhook_acknowledges_updates_even_when_handling_fails():
    bot = RecordingBot(error=RuntimeError("Fabric down"))

    response = handle_webhook(webhook_request(WEBHOOK_SECRET), WEBHOOK_SECRET, bot)

    assert response.status_code == 200
    assert bot.updates == [message("/status")]


def test_every_function_parameter_has_a_binding():
    for function in app.get_functions():
        bindings = {binding.name for binding in function.get_bindings()}
        assert set(inspect.signature(function.get_user_function()).parameters) <= bindings


def test_bot_suites_match_the_notebook_registry():
    pytest.importorskip("great_expectations")
    notebook = load(("nb_data_quality", slice(1, 3)))

    assert SUITES == tuple(notebook["QUALITY_SUITES"])
