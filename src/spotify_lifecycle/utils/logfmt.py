"""Log messages that keep their numbers on the Lambda runtime.

The Lambda runtime's log format prints only the message, so values passed through `extra` are
lost. `with_fields` puts them in the message as `key=value` pairs, which CloudWatch Logs Insights
can parse (`parse @message "plays_added=*"`) and people can read.
"""

from typing import Any


def with_fields(event: str, fields: dict[str, Any]) -> str:
    """`event key=value ...`, in the given order."""
    return " ".join([event, *(f"{key}={value}" for key, value in fields.items())])
