"""
LangGraph-based Operations Agent.

State machine with nodes:
1. analyze_query: Understand what the operator is asking
2. gather_context: Fetch relevant logs, metrics, traces via tools
3. search_knowledge: RAG search over runbooks and past incidents
4. reason: Use LLM to synthesize findings
5. generate_response: Format response for operator

The agent maintains conversation state across turns for complex investigations.
"""
from typing import TypedDict, Annotated, List, Optional, Dict, Any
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

# LangGraph state definition
class AgentState(TypedDict):
    messages: Annotated[List[BaseMessage], operator.add]
    context: Dict[str, Any]
    iteration: int
    final_response: Optional[str]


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

    def __init__(self, openai_api_key: str):
        self.llm = ChatOpenAI(
            model="gpt-4o",
            api_key=openai_api_key,
            temperature=0,      # Deterministic for operational context
            streaming=True,
        )
        self.tools = [
            search_logs,
            get_error_summary,
            get_metric_values,
            get_anomalies,
            get_trace,
            get_failed_traces,
        ]
        self.llm_with_tools = self.llm.bind_tools(self.tools)
        self.graph = self._build_graph()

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
            }
        )
        graph.add_edge("tools", "agent")
        graph.add_edge("rag_search", "agent")
        graph.add_edge("synthesize", END)

        return graph.compile()

    async def _agent_node(self, state: AgentState) -> AgentState:
        """Main LLM reasoning node."""
        messages = [SystemMessage(content=SYSTEM_PROMPT)] + state["messages"]
        response = await self.llm_with_tools.ainvoke(messages)
        return {"messages": [response], "iteration": state.get("iteration", 0) + 1}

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
        synthesis_prompt = HumanMessage(
            content="Based on all gathered data, provide your final analysis with: "
                    "[SUMMARY], [ROOT CAUSE], [CONFIDENCE], [CUSTOMER IMPACT], [REMEDIATION STEPS]"
        )
        messages = [SystemMessage(content=SYSTEM_PROMPT)] + state["messages"] + [synthesis_prompt]
        response = await self.llm.ainvoke(messages)
        return {"messages": [response], "final_response": response.content}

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

    async def run(self, query: str, session_id: str) -> str:
        """Execute the agent with a user query."""
        initial_state = AgentState(
            messages=[HumanMessage(content=query)],
            context={},
            iteration=0,
            final_response=None,
        )
        result = await self.graph.ainvoke(initial_state)
        return result.get("final_response", result["messages"][-1].content)
