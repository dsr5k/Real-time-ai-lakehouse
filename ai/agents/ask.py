from typing import Any, Callable
import json
import os
import re
import sys
from urllib.request import Request, urlopen
from urllib.parse import urlsplit

from ai.retrieval.search import search
from warehouse.publish import snapshot


def ask(
    question: str, model: Callable[[str, str], str] | None = None
) -> dict[str, Any]:
    data = snapshot()
    words = set(re.findall("[a-z]+", question.lower()))
    fields = {
        "demand": "demand",
        "rides": "demand",
        "revenue": "revenue_cents",
        "duration": "avg_minutes",
        "cancellations": "cancellations",
        "rate": "cancellation_pct",
    }
    selected = sorted({value for key, value in fields.items() if key in words})
    cities = [r for r in data["cities"] if r["city"].lower() in words]
    if words & {
        "today",
        "yesterday",
        "week",
        "month",
        "hour",
        "tomorrow",
        "forecast",
        "daily",
    }:
        return {"answer": "Only all-time snapshots are supported."}
    facts = (
        [{key: r[key] for key in ["city"] + selected} for r in cities or data["cities"]]
        if selected
        else []
    )
    context = dict(
        updated=data["updated"],
        all_time_city_metrics=facts,
        references=search(question),
    )
    if not facts and not context["references"]:
        return {"answer": "Insufficient evidence."}
    if facts:
        labels = {
            "demand": "requests",
            "revenue_cents": "fare (paise)",
            "avg_minutes": "mean completed minutes",
            "cancellations": "cancellations",
            "cancellation_pct": "cancelled (%)",
        }
        summaries = []
        for row in facts:
            measures = ", ".join(
                f"{labels[field]} {row[field] if row[field] is not None else 'unavailable'}"
                for field in selected
            )
            summaries.append(f"{row['city']} recorded {measures}.")
        context["answer"] = "All time. " + " ".join(summaries)
    else:
        context["answer"] = context["references"][0]["text"]
    if model:
        context["draft"] = model(question, json.dumps(context))
    return context


def chat(question: str, evidence: str) -> str:
    endpoint = os.environ["CHAT_URL"]
    if urlsplit(endpoint).scheme != "https":
        raise ValueError("HTTPS required")
    payload = dict(
        model=os.environ["CHAT_MODEL"],
        messages=[
            dict(
                role="system",
                content="Use only supplied evidence. Cite source or city and field. Abstain if unsupported.",
            ),
            dict(
                role="user",
                content=json.dumps(dict(question=question, evidence=evidence)),
            ),
        ],
    )
    req = Request(
        endpoint, json.dumps(payload).encode(), {"Content-Type": "application/json"}
    )
    req.add_unredirected_header("Authorization", "Bearer " + os.environ["CHAT_KEY"])
    with urlopen(req, timeout=20) as response:
        return str(json.load(response)["choices"][0]["message"]["content"])


if __name__ == "__main__":
    print(
        json.dumps(
            ask(" ".join(sys.argv[1:]), chat if os.getenv("CHAT_URL") else None),
            indent=2,
        )
    )
