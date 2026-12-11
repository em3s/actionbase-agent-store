"""Render assistant replies for the browser without changing stored Markdown."""

from urllib.parse import urlsplit

from markdown_it import MarkdownIt


class AssistantMarkdown(MarkdownIt):
    def validateLink(self, url: str) -> bool:
        try:
            target = urlsplit(url)
            return (
                target.scheme in {"https", "http"}
                and bool(target.hostname)
                and target.username is None
                and super().validateLink(url)
            )
        except ValueError:
            return False


MARKDOWN = AssistantMarkdown("commonmark", {"html": False}).disable("image")


def format_history(turns):
    formatted = []
    for turn in turns:
        rows = []
        for row in turn["payload"]["messages"]:
            message = {key: value for key, value in row.items() if key != "assistantHtml"}
            if row["role"] == "assistant" and isinstance(row["content"], str):
                message["assistantHtml"] = MARKDOWN.render(row["content"])
            rows.append(message)
        formatted.append({**turn, "payload": {**turn["payload"], "messages": rows}})
    return formatted
