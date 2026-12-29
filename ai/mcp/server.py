from typing import Any
from mcp.server.fastmcp import FastMCP
from ai.retrieval.search import search
from warehouse.publish import snapshot

server = FastMCP("ride-tools")


@server.tool()
def ride_metrics() -> dict[str, Any]:
    """Return the last published aggregate snapshot."""
    return snapshot()


@server.tool()
def find_docs(question: str) -> list[dict[str, str]]:
    """Look up architecture paragraphs."""
    return search(question)


if __name__ == "__main__":
    server.run(transport="stdio")
