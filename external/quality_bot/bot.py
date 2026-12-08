import logging
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime
from typing import Protocol

from quality_bot.commands import (
    Command,
    UnknownSuite,
    main_keyboard,
    parse_suites,
    parse_update,
    suite_keyboard,
)
from quality_bot.redact import redact
from quality_bot.results import MESSAGE_FILE, REPORT_FILE

LOGGER = logging.getLogger("quality_bot")
RUN_ID_FORMAT = "%Y%m%dT%H%M%SZ"
ACTIVE_JOB_STATUSES = {"NotStarted", "InProgress"}
MAX_ERROR_LENGTH = 300
HELP_TEXT = (
    "I run the Great Expectations data quality suites on the NYC analytics silver and gold tables in Fabric.\n\n"
    "Last - summary and report of the last finished run\n"
    "Status - state of the latest Fabric job, with its failure reason\n"
    "Quality all - run every suite\n"
    "Quality - pick one suite\n\n"
    "Commands work too: /quality weather (several: /quality taxi,fx; everything: /quality all), /last, /status.\n\n"
    "A run starts a Spark session in Fabric, so it takes a few minutes. The notebook sends the summary and the HTML "
    "report here when it is done."
)
CHOOSE_SUITE = "Which suite should run?"
NO_RUN_YET = "No finished run yet. Use /quality to start one."
NO_JOB_YET = "No data quality job has run yet."


class Telegram(Protocol):
    def send_message(self, chat_id: int, text: str, reply_markup: dict | None = None) -> None: ...

    def edit_message(self, chat_id: int, message_id: int, text: str, reply_markup: dict) -> None: ...

    def send_document(self, chat_id: int, filename: str, content: bytes) -> None: ...

    def answer_callback(self, callback_id: str) -> None: ...


class NotebookJobs(Protocol):
    def start_notebook(self, item_id: str, parameters: dict) -> str: ...

    def job_instances(self, item_id: str) -> list: ...


class RunResults(Protocol):
    def latest_run_id(self) -> str | None: ...

    def read(self, run_id: str, name: str) -> bytes: ...


def _utc_minute(timestamp: str | None) -> str:
    return f"{timestamp[:16].replace('T', ' ')} UTC" if timestamp else "not started yet"


def suites_label(suites: tuple) -> str:
    return ", ".join(suites) if suites else "all"


def active_job(instances: list) -> dict | None:
    return next((job for job in instances if job.get("status") in ACTIVE_JOB_STATUSES), None)


def latest_job(instances: list) -> dict | None:
    return max(instances, key=lambda job: job.get("startTimeUtc") or "9999", default=None)


def job_status_message(job: dict) -> str:
    lines = [f"Latest data quality job: {job.get('status')}", f"Started: {_utc_minute(job.get('startTimeUtc'))}"]
    if job.get("endTimeUtc"):
        lines.append(f"Ended: {_utc_minute(job['endTimeUtc'])}")
    failure = job.get("failureReason") or {}
    if failure.get("message"):
        lines.append(f"Failure: {failure['message']}")
    return "\n".join(lines)


def busy_message(job: dict) -> str:
    return f"A data quality run is already {job.get('status')}, started {_utc_minute(job.get('startTimeUtc'))}. Try again when it is done."


def running_message(suites: tuple, run_id: str) -> str:
    return (
        f"Started {suites_label(suites)} checks, run {run_id}. Fabric starts a Spark session first; the summary and "
        "report arrive here in a few minutes. /status shows the job state."
    )


def error_message(command: Command, error: Exception) -> str:
    detail = str(error).strip().splitlines()[0] if str(error).strip() else ""
    return redact(f"❌ /{command.name} failed: {type(error).__name__} {detail}".strip())[:MAX_ERROR_LENGTH]


@dataclass(frozen=True)
class QualityBot:
    telegram: Telegram
    jobs: NotebookJobs
    results: RunResults
    notebook_id: str
    allowed_chat_ids: frozenset
    now: Callable[[], datetime]

    def handle(self, update: dict) -> None:
        command = parse_update(update)
        if command is None or command.chat_id not in self.allowed_chat_ids:
            return
        if command.callback_id:
            self.telegram.answer_callback(command.callback_id)
        handlers = {"quality": self._quality, "last": self._last, "status": self._status}
        try:
            handlers.get(command.name, self._help)(command)
        except Exception as error:
            LOGGER.exception("Command /%s failed", command.name)
            self.telegram.send_message(command.chat_id, error_message(command, error))

    def _show(self, command: Command, text: str, keyboard: dict) -> None:
        if command.message_id is None:
            self.telegram.send_message(command.chat_id, text, reply_markup=keyboard)
        else:
            self.telegram.edit_message(command.chat_id, command.message_id, text, keyboard)

    def _help(self, command: Command) -> None:
        self._show(command, HELP_TEXT, main_keyboard())

    def _quality(self, command: Command) -> None:
        if not command.arguments:
            self._show(command, CHOOSE_SUITE, suite_keyboard())
            return
        try:
            suites = parse_suites(command.arguments)
        except UnknownSuite as error:
            self.telegram.send_message(command.chat_id, str(error))
            return
        running = active_job(self.jobs.job_instances(self.notebook_id))
        if running:
            self.telegram.send_message(command.chat_id, busy_message(running))
            return
        run_id = self.now().strftime(RUN_ID_FORMAT)
        parameters = {"suites": ",".join(suites), "run_id": run_id, "telegram_chat_id": str(command.chat_id)}
        self.jobs.start_notebook(self.notebook_id, parameters)
        self.telegram.send_message(command.chat_id, running_message(suites, run_id))

    def _last(self, command: Command) -> None:
        run_id = self.results.latest_run_id()
        if run_id is None:
            self.telegram.send_message(command.chat_id, NO_RUN_YET)
            return
        self.telegram.send_message(command.chat_id, self.results.read(run_id, MESSAGE_FILE).decode("utf-8"))
        self.telegram.send_document(command.chat_id, f"data_quality_{run_id}.html", self.results.read(run_id, REPORT_FILE))

    def _status(self, command: Command) -> None:
        job = latest_job(self.jobs.job_instances(self.notebook_id))
        self.telegram.send_message(command.chat_id, job_status_message(job) if job else NO_JOB_YET)
