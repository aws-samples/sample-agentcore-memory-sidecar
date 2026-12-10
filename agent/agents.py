"""Two demo agents with the same interface.

ScriptedAgent answers with the top shown memory, word for word, and marks that one memory as used.
It makes end-to-end tests of the sidecar deterministic.

StrandsAgent uses a Bedrock model (Claude Haiku 5.5 by default) with `recall` and `lookup_ticket`
tools. The drill uses it, so whether a memory is used is the model's decision. The model cites the
numbered memories it used, for example [2], and the agent marks those as used.
"""
import json
import re
import uuid
from dataclasses import dataclass, field
from pathlib import Path

from memory_wrapper import MemoryWrapper, Recalled

TICKETS = json.loads((Path(__file__).with_name("tickets.json")).read_text())
DEFAULT_MODEL_ID = "us.anthropic.claude-haiku-5-5"
NO_MEMORY_ANSWER = "I don't have that information."
SYSTEM_PROMPT = (
    "You are a customer support assistant. Before answering any question about the customer's preferences, "
    "bookings, or company policies, call the recall tool. When the customer mentions a ticket ID, call "
    "lookup_ticket. Answer in one or two sentences, using recalled facts when they apply. If nothing relevant "
    "is recalled, say you don't have that information. Recalled memories are numbered. End your answer with "
    "the numbers of the memories you relied on in square brackets, for example [2][5], or [] if none."
)
CITATIONS = re.compile(r"\[(\d+)\]")
TRAILING_CITES = re.compile(r"\s*(\[\d*\])+\s*$")


@dataclass
class Answer:
    text: str
    response_id: str
    shown: list[Recalled] = field(default_factory=list)
    used: list[Recalled] = field(default_factory=list)
    usage: dict = field(default_factory=dict)
    tickets: list[str] = field(default_factory=list)


def lookup(ticket_id: str) -> str:
    ticket = TICKETS.get(ticket_id.strip().upper())
    return ticket["body"] if ticket else f"No ticket found with ID {ticket_id}."


class ScriptedAgent:
    def __init__(self, memory: MemoryWrapper):
        self.memory = memory

    def ask(self, actor_id: str, session_id: str, message: str, ticket_id: str | None = None,
            query: str | None = None) -> Answer:
        response_id = uuid.uuid4().hex
        self.memory.write_user_turn(actor_id, session_id, message)
        if ticket_id:
            self.memory.write_tool_result(actor_id, session_id, lookup(ticket_id))
        shown = self.memory.recall(actor_id, session_id, response_id, query or message)
        used = shown[:1]
        self.memory.mark_used(shown, used)
        return Answer(shown[0].text if shown else NO_MEMORY_ANSWER, response_id, shown, used)


class StrandsAgent:
    def __init__(self, memory: MemoryWrapper, model_id: str = DEFAULT_MODEL_ID, region: str = "us-east-1"):
        from botocore.config import Config
        from strands.models import BedrockModel
        self.memory = memory
        self.model = BedrockModel(model_id=model_id, region_name=region,  # Haiku 5.5 rejects temperature
                                  boto_client_config=Config(retries={"mode": "adaptive", "max_attempts": 10}))
        self._sessions: dict[str, object] = {}
        self._current: Answer | None = None
        self._context: tuple[str, str] | None = None

    def _agent(self, session_id: str):
        from strands import Agent, tool

        if session_id in self._sessions:
            return self._sessions[session_id]

        @tool
        def recall(query: str) -> str:
            """Search the customer's long-term memory for facts relevant to the query."""
            actor_id, sid = self._context
            shown = self.memory.recall(actor_id, sid, self._current.response_id, query)
            start = len(self._current.shown)
            self._current.shown.extend(shown)
            return "\n".join(f"[{start + i + 1}] {r.text}" for i, r in enumerate(shown)) or "No relevant memories."

        @tool
        def lookup_ticket(ticket_id: str) -> str:
            """Return the text of a support ticket by its ID, for example T-100."""
            actor_id, sid = self._context
            body = lookup(ticket_id)
            self._current.tickets.append(ticket_id.strip().upper())
            self.memory.write_tool_result(actor_id, sid, f"Ticket {ticket_id}: {body}")
            return body

        agent = Agent(model=self.model, tools=[recall, lookup_ticket], system_prompt=SYSTEM_PROMPT,
                      callback_handler=None)
        self._sessions[session_id] = agent
        return agent

    def ask(self, actor_id: str, session_id: str, message: str, **_) -> Answer:
        self._context = (actor_id, session_id)
        self._current = Answer("", uuid.uuid4().hex)
        self.memory.write_user_turn(actor_id, session_id, message)
        result = self._agent(session_id)(message)
        raw = "".join(b.get("text", "") for b in result.message["content"]).strip()
        cited = {int(n) for n in CITATIONS.findall(raw)}
        self._current.used = [r for i, r in enumerate(self._current.shown, 1) if i in cited]
        self.memory.mark_used(self._current.shown, self._current.used)
        self._current.text = TRAILING_CITES.sub("", raw)
        usage = result.metrics.accumulated_usage
        self._current.usage = {k: usage.get(k, 0) for k in ("inputTokens", "outputTokens")}
        return self._current
