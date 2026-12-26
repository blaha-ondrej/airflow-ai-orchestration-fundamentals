# 4. Agent tasks: `@task.agent`

> The model gets tools and decides itself which to call and when to stop. Every tool widens what can go wrong.

## 4.1 When an agent is justified

| Situation | Choose |
|---|---|
| Summarize a document you already have | `@task.llm` |
| One query answers the question and you know which | SQL task + `@task.llm` |
| The next query depends on the result of the last | **agent** |
| Which system to look into depends on the ticket | **agent** |
| Fixed five-step process | a Dag |
| One known tool on an MCP server, known arguments | `MCPToolOperator`, no model |

An agent costs more, runs for an unknown time and is harder to test. "It is a complex task" is not a reason; "**the information needed is only known at runtime**" is.

```mermaid
flowchart LR
  P[Prompt + tool descriptions] --> M{Model}
  M -->|tool call| T[Toolset runs it<br/>with an Airflow connection]
  T -->|result into context| M
  M -->|finished| O[Validated output → XCom]
  L[usage_limits, execution_timeout] -. stop the loop .-> M
```

## 4.2 A SQL agent

```python
from datetime import timedelta

from airflow.providers.common.ai.toolsets import SQLToolset
from airflow.sdk import dag, task
from pydantic import BaseModel
from pydantic_ai.usage import UsageLimits


class Finding(BaseModel):
    answer: str
    tables_used: list[str]


@dag(schedule=None, tags=["ai"])
def revenue_question():
    @task.agent(
        llm_conn_id="pydanticai_default",
        system_prompt="You are a data analyst. Answer only from the database.",
        output_type=Finding,
        toolsets=[
            SQLToolset(
                db_conn_id="warehouse_readonly",
                allowed_tables=["orders", "customers"],
                max_rows=50,
            )
        ],
        usage_limits=UsageLimits(request_limit=15, tool_calls_limit=20),
        execution_timeout=timedelta(minutes=10),
        retries=2,
    )
    def investigate(question: str):
        return "Question: {{ question }}"

    investigate("Why did revenue drop last week?")


revenue_question()
```

| Parameter | Note |
|---|---|
| `toolsets` | list of toolsets, the agent's whole reach |
| `capabilities` | pydantic-ai capabilities, other extensions of the agent |
| `enable_tool_logging` | **default `True`** |
| `agent_params` | passed to the pydantic-ai `Agent`: `retries`, `model_settings`, ... Still valid here, unlike on `@task.llm` |
| `durable` | chapter 02 |
| `enable_hitl_review` | review loop, chapter 05 |
| `usage_limits`, `output_type`, `system_prompt`, `model_id` | as on `@task.llm` |

`require_approval` and `output_retries` do **not** exist on `@task.agent`.

You do not list the tools in the system prompt. Name, description and argument schema of every tool are sent with **each** model request, so unused tools cost tokens as well.

## 4.3 Tool logging and tracing

| What | Where |
|---|---|
| Tool name and duration | task log, level INFO, in a collapsible group |
| Tool arguments | task log, level **DEBUG** |
| Tool error | ERROR with traceback |
| Not covered | output tools (`final_result`), tools the model vendor runs itself |
| Whole run as a trace | OpenTelemetry GenAI spans, need `AIRFLOW__TRACES__OTEL_ON=True` and `AIRFLOW__COMMON_AI__OTEL_EXPORT_ENABLED=True` |
| Prompts and answers in spans | only with `[common.ai] capture_content`; they are exported **unredacted** |

A log says what the agent did. It says nothing about whether the answer is right.

## 4.4 Toolsets

| Toolset | Tools the agent gets | You restrict it with |
|---|---|---|
| **`SQLToolset`** | `list_tables`, `get_schema`, `query`, `check_query` | `allowed_tables`, `allow_writes=False` (default), `max_rows=50` (default), `max_result_bytes`, `allowed_functions` |
| **`HookToolset`** | the methods you list on any Airflow hook | `allowed_methods` (**required**), `pinned_arguments` |
| **`MCPToolset`** | everything the MCP server offers | `.filtered(...)`, and the server's credential |
| `ObjectStorageToolset` | list and read under one path | `path`; it cannot write |
| `DataFusionToolset` | SQL over files | `datasource_configs`, `allow_writes=False` |
| **`AgentSkillsToolset`** | instruction bundles, optionally with scripts | `exclude_tools={"run_skill_script"}`, `exclude_resources` |

On any toolset: `.filtered()` hides tools, `.approval_required()` asks a person first (Airflow 3.3+).

### Which one

```mermaid
flowchart TD
  A{What does the agent need?} -->|open question over a database| S[SQLToolset]
  A -->|a fixed operation a hook already has| H[HookToolset]
  A -->|tools a vendor serves over MCP| M[MCPToolset + filtered]
  A -->|know-how, house rules, templates| K[AgentSkillsToolset]
```

### SQLToolset

- `allow_writes=False` rejects `INSERT`, `UPDATE`, `DELETE`, `DROP`, also hidden behind `EXPLAIN`.
- A refused query never reaches the database. The model gets the reason and can correct itself.
- `allowed_tables` works by **parsing the SQL**. It is a guardrail in the application, **not a security boundary**. A function with side effects inside a `SELECT` can pass.
- The boundary that holds: a **database role with `SELECT` on just those tables**.
- `allowed_tables=[]` is an error, not "nothing allowed". Omitted means every table in the schema.

### HookToolset

```python
from airflow.providers.common.ai.toolsets import HookToolset
from airflow.providers.common.sql.hooks.sql import DbApiHook
from airflow.sdk import dag, task


class ReportsHook(DbApiHook):
    """Stands in for any provider hook."""

    conn_name_attr = "reports_conn_id"
    default_conn_name = "reports_default"

    def read_report(self, folder: str, name: str) -> str:
        """
        Read one report.

        :param folder: Folder of the report.
        :param name: File name.
        """
        return f"{folder}/{name}"


@dag(schedule=None, tags=["ai"])
def report_agent():
    @task.agent(
        llm_conn_id="pydanticai_default",
        toolsets=[
            HookToolset(
                ReportsHook(),
                allowed_methods=["read_report"],
                pinned_arguments={"folder": "finance"},
                tool_prefix="reports",
            )
        ],
    )
    def summarize_report():
        return "Summarize the September report."

    summarize_report()


report_agent()
```

- **No auto-discovery.** Without `allowed_methods` it does not construct; a wrong method name fails at parse time.
- Descriptions come from the docstring, so write good ones.
- `pinned_arguments` are hidden from the model and always passed. Pin whatever chooses the resource: bucket, folder, schema.
- Nothing is read-only by default. If you list `delete_objects`, the agent can delete.

### MCPToolset

MCP (Model Context Protocol) is an open protocol for offering tools to models.

```python
from airflow.providers.common.ai.toolsets import MCPToolset
from airflow.sdk import dag, task

READ_ONLY = {"get_forecast", "get_alerts"}


@dag(schedule=None, tags=["ai"])
def weather_agent():
    @task.agent(
        llm_conn_id="pydanticai_default",
        toolsets=[
            MCPToolset(mcp_conn_id="weather_mcp").filtered(
                lambda ctx, tool_def: tool_def.name in READ_ONLY
            )
        ],
    )
    def ask():
        return "Will it rain in Brno tomorrow?"

    ask()


weather_agent()
```

- By default the agent gets **every** tool of the server, and somebody else maintains that list.
- `tool_prefix` avoids name clashes between servers. A filter then sees the prefixed names.
- With the `stdio` transport the server runs as a process **on the worker**; the connection holds the command.

### Agent Skills

A skill is a folder with a `SKILL.md`: instructions, optionally with files and scripts. The prompt first holds only the **name and description**; the model loads the rest when it needs it (**progressive disclosure**).

```python
from pathlib import Path

from airflow.providers.common.ai.toolsets import AgentSkillsToolset
from airflow.sdk import dag, task


@dag(schedule=None, tags=["ai"])
def skilled_agent():
    @task.agent(
        llm_conn_id="pydanticai_default",
        system_prompt="Load the matching skill before you answer.",
        toolsets=[
            AgentSkillsToolset(
                sources=[str(Path(__file__).parent / "skills")],
                exclude_tools={"run_skill_script"},  # no script execution on the worker
            )
        ],
    )
    def report():
        return "Write the weekly report the way finance wants it."

    report()


skilled_agent()
```

- A skill gives **knowledge**, a toolset gives **access**. A skill grants no permission by itself.
- But scripts in a skill can run **on the worker**. `exclude_tools={"run_skill_script"}` turns that off.
- Skills from Git (`GitSkills`): whoever can push to that repository can change what the agent does. Trust it, pin a tag.
- The published docs call `AgentSkillsToolset` deprecated and show `capabilities=[AgentSkills(..., scripts=None)]`. That class is **not in 1.3.0**, the latest release; the idea is the same.

## 4.5 Layers of defence

```mermaid
flowchart TB
  A["1. System prompt: guidance only"] --> B["2. Allow-lists: tables, methods, filters"]
  B --> C["3. Read-only defaults, pinned arguments, row limits"]
  C --> D["4. Human approval of risky calls"]
  D --> E["5. Permissions of the connection: the real boundary"]
```

| Threat | Answer |
|---|---|
| Agent deletes data | role without write grants, `allow_writes=False` |
| Agent reads personal data | grants, views, `allowed_tables` |
| Prompt injection in a ticket or web page | do not combine untrusted input with sensitive data and powerful tools in one run |
| Endless loop | `request_limit`, `tool_calls_limit`, `execution_timeout` |
| Huge result fills the context | `max_rows`, `max_result_bytes` |
| Irreversible action | `.approval_required()`, or a separate task after a human gate |
| Bad output acted upon | `output_type`, validation, treat text as untrusted |
| Leaked key | connection or secrets backend; the model never sees it |

Secret masking covers tool results for secrets **Airflow knows**, such as connection passwords. It does not recognise personal data in your tables.

## 4.6 Several agents

Each agent is its own task: own tools, own model, own limits, results through XCom. That is also safer: the agent that reads untrusted text need not have the tool that writes.

```python
from airflow.sdk import dag, task


@dag(schedule=None, tags=["ai"])
def small_council():
    @task.agent(llm_conn_id="pydanticai_default")
    def assess(role: str):
        return "Assess the proposal as a {{ role }}. Proposal: open an office in Ostrava."

    @task.llm(llm_conn_id="pydanticai_default", system_prompt="Combine the views into one recommendation.")
    def combine(views: list[str]):
        return "Views: {{ views | join('\n---\n') }}"

    combine(assess.expand(role=["CFO", "CTO", "lawyer"]))


small_council()
```

## What the exam asks / traps

- [ ] Agent = tool loop decided at runtime. No runtime discovery needed → `@task.llm`.
- [ ] "Never delete data" in the system prompt is not protection. A read-only role is.
- [ ] `allowed_tables` helps, but the database grants are the boundary.
- [ ] `SQLToolset` is read-only by default; `HookToolset` is not.
- [ ] `HookToolset` needs `allowed_methods`.
- [ ] `MCPToolset` exposes all tools of the server unless filtered.
- [ ] Skills = instructions on demand; scripts in them can run on the worker.
- [ ] Tool logging is on by default; arguments are at DEBUG.
- [ ] Limit tool calls **and** requests **and** time.
- [ ] `agent_params` is for agents. `require_approval` is for LLM operators.
- [ ] More tools = more tokens in every request and a larger blast radius.

## Sources

- [AgentOperator and @task.agent](https://airflow.apache.org/docs/apache-airflow-providers-common-ai/stable/operators/agent.html), [Toolsets](https://airflow.apache.org/docs/apache-airflow-providers-common-ai/stable/toolsets/index.html): [SQL](https://airflow.apache.org/docs/apache-airflow-providers-common-ai/stable/toolsets/sql.html), [Hook](https://airflow.apache.org/docs/apache-airflow-providers-common-ai/stable/toolsets/hook.html), [MCP](https://airflow.apache.org/docs/apache-airflow-providers-common-ai/stable/toolsets/mcp.html), [Skills](https://airflow.apache.org/docs/apache-airflow-providers-common-ai/stable/toolsets/skills.html), [Logging](https://airflow.apache.org/docs/apache-airflow-providers-common-ai/stable/toolsets/logging.html)
- [Securing agent tools](https://airflow.apache.org/docs/apache-airflow-providers-common-ai/stable/agent_security.html), [Observability](https://airflow.apache.org/docs/apache-airflow-providers-common-ai/stable/observability.html)
- [Agent orchestration by Astronomer](https://www.astronomer.io/docs/airflow/ai-orchestration-agent)
