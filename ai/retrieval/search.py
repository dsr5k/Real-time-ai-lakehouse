import re
from pathlib import Path


def search(question: str) -> list[dict[str, str]]:
    def words(text: str) -> set[str]:
        return set(re.findall("[a-z]{3,}", text.lower())) - {
            "what",
            "the",
            "how",
            "and",
            "are",
            "does",
            "for",
        }

    terms = words(question)
    hits = []
    for path in sorted(Path("docs/architecture").glob("*.md")):
        for i, paragraph in enumerate(path.read_text().split("\n\n")):
            score = len(terms & words(paragraph))
            if score:
                hits.append(
                    (score, dict(source=f"{path} paragraph {i + 1}", text=paragraph))
                )
    return [hit for _, hit in sorted(hits, key=lambda pair: -pair[0])[:2]]
