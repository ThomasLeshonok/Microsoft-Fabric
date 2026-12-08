import re

GUID = r"[0-9a-fA-F]{8}-(?:[0-9a-fA-F]{4}-){3}[0-9a-fA-F]{12}"
REDACTIONS = (
    (re.compile(rf"(workspaces/){GUID}", re.IGNORECASE), r"\1(workspace_id)"),
    (re.compile(rf"(items/){GUID}", re.IGNORECASE), r"\1(item_id)"),
    (re.compile(GUID), "(id)"),
)


def redact(text: str) -> str:
    for pattern, replacement in REDACTIONS:
        text = pattern.sub(replacement, text)
    return text
