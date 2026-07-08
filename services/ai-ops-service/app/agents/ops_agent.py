"""
LangGraph-based Operations Agent.

State machine with nodes:
1. analyze_query: Understand what the operator is asking
2. gather_context: Fetch relevant logs, metrics, traces via tools
3. search_knowledge: RAG search over runbooks and past incidents
4. reason: Use LLM to synthesize findings
5. generate_response: Format response for operator

The agent maintains conversation state across turns for complex investigations.

Cost controls (Finding 7.1): model selection by query complexity (cheap
gpt-4o-mini for routine ops queries, gpt-4o reserved for genuine RCA), a hard
max_tokens/timeout on every call, and a Redis-backed daily token budget that
rejects new requests once exceeded instead of calling OpenAI unboundedly.
"""

import os
from datetime import datetime, timezone
from typing import TypedDict, Annotated, List, Optional, Dict, Any, Literal
from langgraph.graph import StateGraph, END
from langgraph.prebuilt import ToolNode
from langchain_openai import ChatOpenAI
from langchain_core.messages import BaseMessage, HumanMessage, SystemMessage
import operator
import structlog

from app.tools.log_tools import search_logs, get_error_summary
from app.tools.metrics_tools import get_metric_values, get_anomalies
from app.tools.trace_tools import get_trace, get_failed_traces
from app.rag.retriever import retrieve_context

logger = structlog.get_logger(__name__)

QueryComplexity = Literal["simple", "medium", "complex"]

MAX_RESPONSE_TOKENS = 2048
LLM_TIMEOUT_SECONDS = 30
DAILY_TOKEN_BUDGET = int(os.environ.get("AI_OPS_DAILY_TOKEN_BUDGET", "2000000"))


def select_model(complexity: QueryComplexity) -> str:
    """simple/medium ops queries -> cheap model; complex (RCA) -> gpt-4o."""
    return {
        "simple": "gpt-4o-mini",
        "medium": "gpt-4o-mini",
        "complex": "gpt-4o",
    }.get(complexity, "gpt-4o-mini")


def _extract_tokens(response) -> int:
    """Read actual token usage from an AIMessage response, tolerant of langchain-openai version differences."""
    usage = getattr(response, "usage_metadata", None)
    if usage and usage.get("total_tokens"):
        return usage["total_tokens"]
    token_usage = (getattr(response, "response_metadata", None) or {}).get(
        "token_usage"
    ) or {}
    return token_usage.get("total_tokens", 0)


def _budget_key() -> str:
    return f"ai_ops:tokens:{datetime.now(timezone.utc).strftime('%Y-%m-%d')}"


class TokenBudgetExceededError(Exception):
    pass


# LangGraph state definition
class AgentState(TypedDict):
    messages: Annotated[List[BaseMessage], operator.add]
    context: Dict[str, Any]
    iteration: int
    final_response: Optional[str]
    model: str
    token_usage: Annotated[int, operator.add]


SYSTEM_PROMPT = """You are PayOps AI, an expert SRE assistant for the Fintech Payment Orchestration Platform.

Your capabilities:
- Analyze production logs using search_logs and get_error_summary
- Query Prometheus metrics using get_metric_values
- Detect anomalies using get_anomalies
- Trace payment flows using get_trace
- Search runbooks and past incidents using knowledge base

When analyzing incidents:
1. First gather data (logs, metrics, traces) to understand the scope
2. Search the knowledge base for similar past incidents
3. Identify the root cause with confidence level
4. Provide actionable remediation steps
5. Estimate customer impact

Always be specific with time ranges and service names.
Format your response as: [SUMMARY] [ROOT CAUSE] [IMPACT] [REMEDIATION]
"""


class OpsAgent:
    """
    Stateful LangGraph agent for operational intelligence.
    Maintains context across conversation turns for complex investigations.
    """

    def __init__(self, openai_api_key: str, redis_client=None):
        self._openai_api_key = openai_api_key
        self._redis = redis_client
        self._llms: Dict[str, tuple] = {}  # model name -> (llm, llm_with_tools)
        self.tools = [
            search_logs,
            get_error_summary,
            get_metric_values,
            get_anomalies,
            get_trace,
            get_failed_traces,
        ]
        self.graph = self._build_graph()

    def _get_llm(self, model_name: str) -> tuple:
        if model_name not in self._llms:
            llm = ChatOpenAI(
                model=model_name,
                api_key=self._openai_api_key,
                temperature=0,  # Deterministic for operational context
                max_tokens=MAX_RESPONSE_TOKENS,
                timeout=LLM_TIMEOUT_SECONDS,
                streaming=True,
            )
            self._llms[model_name] = (llm, llm.bind_tools(self.tools))
        return self._llms[model_name]

    def _build_graph(self) -> StateGraph:
        """Build the LangGraph state machine."""
        graph = StateGraph(AgentState)

        # Nodes
        graph.add_node("agent", self._agent_node)
        graph.add_node("tools", ToolNode(self.tools))
        graph.add_node("rag_search", self._rag_search_node)
        graph.add_node("synthesize", self._synthesize_node)

        # Edges
        graph.set_entry_point("agent")
        graph.add_conditional_edges(
            "agent",
            self._route_after_agent,
            {
                "tools": "tools",
                "rag": "rag_search",
                "done": "synthesize",
            },
        )
        graph.add_edge("tools", "agent")
        graph.add_edge("rag_search", "agent")
        graph.add_edge("synthesize", END)

        return graph.compile()

    async def _agent_node(self, state: AgentState) -> AgentState:
        """Main LLM reasoning node."""
        _, llm_with_tools = self._get_llm(state["model"])
        messages = [SystemMessage(content=SYSTEM_PROMPT)] + state["messages"]
        response = await llm_with_tools.ainvoke(messages)
        return {
            "messages": [response],
            "iteration": state.get("iteration", 0) + 1,
            "token_usage": _extract_tokens(response),
        }

    async def _rag_search_node(self, state: AgentState) -> AgentState:
        """Retrieve relevant runbooks and past incident context."""
        last_message = state["messages"][-1].content
        context_docs = await retrieve_context(last_message, top_k=5)
        context_text = "\n\n---\n\n".join([d.page_content for d in context_docs])
        context_message = HumanMessage(
            content=f"Relevant knowledge base context:\n\n{context_text}"
        )
        return {"messages": [context_message]}

    async def _synthesize_node(self, state: AgentState) -> AgentState:
        """Generate final structured response."""
        llm, _ = self._get_llm(state["model"])
        synthesis_prompt = HumanMessage(
            content="Based on all gathered data, provide your final analysis with: "
            "[SUMMARY], [ROOT CAUSE], [CONFIDENCE], [CUSTOMER IMPACT], [REMEDIATION STEPS]"
        )
        messages = (
            [SystemMessage(content=SYSTEM_PROMPT)]
            + state["messages"]
            + [synthesis_prompt]
        )
        response = await llm.ainvoke(messages)
        return {
            "messages": [response],
            "final_response": response.content,
            "token_usage": _extract_tokens(response),
        }

    def _route_after_agent(self, state: AgentState) -> str:
        """Decide next step based on LLM response."""
        last_message = state["messages"][-1]

        # If LLM called tools, execute them
        if hasattr(last_message, "tool_calls") and last_message.tool_calls:
            return "tools"

        # If we haven't searched knowledge base yet, do it
        if state.get("iteration", 0) < 2:
            return "rag"

        return "done"

    async def _check_budget(self) -> None:
        if self._redis is None:
            return
        used = await self._redis.get(_budget_key())
        used = int(used) if used else 0
        if used >= DAILY_TOKEN_BUDGET:
            logger.error(
                "ai_ops_daily_token_budget_exceeded",
                used=used,
                budget=DAILY_TOKEN_BUDGET,
            )
            raise TokenBudgetExceededError(
                f"AI Ops daily token budget of {DAILY_TOKEN_BUDGET} exceeded ({used} used) — try again tomorrow"
            )

    async def _record_usage(self, tokens: int) -> None:
        if self._redis is None or tokens <= 0:
            return
        key = _budget_key()
        await self._redis.incrby(key, tokens)
        await self._redis.expire(
            key, 172800
        )  # 2 days — comfortably past the UTC day boundary

    async def run(
        self, query: str, session_id: str, complexity: QueryComplexity = "medium"
    ) -> str:
        """
        Execute the agent with a user query, gated by the daily token budget.

        Streams state (rather than a single ainvoke) so that if a node fails
        partway through — e.g. an OpenAI error after the agent node already
        spent tokens — the tokens actually spent are still recorded via the
        finally block. Recording usage only after a full successful run would
        let real spend go uncounted, and the budget guard bypassed, exactly
        when OpenAI itself is unstable and retries are most likely.
        """
        await self._check_budget()

        initial_state = AgentState(
            messages=[HumanMessage(content=query)],
            context={},
            iteration=0,
            final_response=None,
            model=select_model(complexity),
            token_usage=0,
        )
        final_state = initial_state
        try:
            async for state in self.graph.astream(initial_state, stream_mode="values"):
                final_state = state
            return (
                final_state.get("final_response") or final_state["messages"][-1].content
            )
        finally:
            await self._record_usage(final_state.get("token_usage", 0))
