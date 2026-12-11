"""Render assistant replies for the browser without changing stored Markdown."""

from urllib.parse import urlsplit

from markdown_it import MarkdownIt
from markdown_it.renderer import RendererHTML


class AssistantRenderer(RendererHTML):
    def table_open(self, tokens, idx, options, env):
        table = super().renderToken(tokens, idx, options, env)
        return '<div class="markdown-table" role="region" aria-label="Table" tabindex="0">\n' + table

    def table_close(self, tokens, idx, options, env):
        return super().renderToken(tokens, idx, options, env) + "</div>\n"

    def renderToken(self, tokens, idx, options, env):
        token = tokens[idx]
        if token.type in {"th_open", "td_open"}:
            alignment = token.attrs.pop("style", "")
            if alignment in {"text-align:left", "text-align:center", "text-align:right"}:
                token.attrSet("class", "align-" + alignment.removeprefix("text-align:"))
            if token.type == "th_open":
                token.attrSet("scope", "col")
        return super().renderToken(tokens, idx, options, env)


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


MARKDOWN = AssistantMarkdown(
    "commonmark", {"html": False}, renderer_cls=AssistantRenderer,
).disable("image").enable("table")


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
