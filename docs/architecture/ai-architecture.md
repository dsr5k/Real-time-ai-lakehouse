# AI and data access

The local agent in ai/agents/ask.py routes question keywords to an allowlist of metrics and city names. It reads the published JSON snapshot, retaining its timestamp and returning all-time city rows. Demand means final booking outcomes. Revenue is in minor units. Duration is the mean for completed trips. Rate maps to cancellation percentage. No model writes SQL.

The retrieval function ranks architecture paragraphs by distinct shared English words. Each result carries a path and paragraph number. This supports lexical evidence lookup without an embedding service. Synonyms, negation and ambiguous terms can defeat it. An unrecognized city returns all city rows. Some time phrases are rejected explicitly. The agent cannot calculate arbitrary date ranges, infer causes or predict demand.

Optional retrieval-augmented generation sends a question, selected aggregate facts and excerpts to a trusted HTTPS chat-completions endpoint. Set CHAT_URL to the full endpoint and provide CHAT_MODEL and CHAT_KEY only to that process. The caller can inject another callable accepting question and evidence JSON. Output is labeled draft and kept separate from facts. The prompt requests citations but cannot ensure truth. Verify numbers against the returned rows. Keep external inference disabled for sensitive material.

The stdio Model Context Protocol server exposes ride_metrics and find_docs. A local client starts the server as a subprocess in the checkout. Neither tool accepts SQL, shell commands or arbitrary filenames. The process still inherits host file permissions. Restrict the client environment and use an isolated account for multi-user access.

Evaluation covers field and city selection, evidence forwarding to a fake callable, retrieval, abstention and a real MCP handshake. These tests measure plumbing and a few deterministic rules. An external model needs separate held-out questions, numerical accuracy checks, citation review, adversarial prompts and latency and cost measurement.
