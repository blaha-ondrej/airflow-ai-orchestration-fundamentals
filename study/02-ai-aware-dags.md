# 2. Designing AI-aware Dags

> Where to cut tasks, what to pass between them, and how to keep a slow, expensive, sometimes wrong step under control.

## 2.1 Task boundaries

```mermaid
flowchart LR
  A[fetch_ticket] --> B[build_context] --> C["classify @task.llm"] --> D{validate + route}
  D --> E[auto_reply] 
  D --> F[human_queue]
```

| Rule | Why |
|---|---|
| Fetch context **before** the model task | a retry of the model does not repeat the queries, and the input is visible in XCom |
| **One** model call with one job per task | separate retries, logs, limits and evaluation |
| Side effects (send, write, publish) **after** the model task | a retry of the model cannot send the e-mail twice |
| Validate before you act | model output is untrusted input |
| Map over items instead of looping inside a task | one bad item fails alone |

```python
# broken: everything in one task
from airflow.sdk import dag, task


@dag(schedule=None)
def monolith():
    @task(retries=3)
    def do_everything():
        ticket = fetch_ticket()          # repeated on every retry
        reply = call_model(ticket)       # paid again on every retry
        send_email(reply)                # may be sent twice
        update_crm(reply)                # if this fails, all of the above runs again

    do_everything()


monolith()
```

## 2.2 XCom contracts with `output_type`

Free text between tasks is a hidden contract. A Pydantic model makes it explicit, and the provider enforces it.

```python
from typing import Literal

from airflow.sdk import dag, task
from pydantic import BaseModel, Field


class Triage(BaseModel):  # module scope, not inside the Dag function
    summary: str = Field(description="Two sentences at most.")
    priority: Literal["P0", "P1", "P2"] = Field(description="P0 is an outage.")


@dag(schedule=None, tags=["ai"])
def ticket_triage():
    @task
    def fetch_ticket() -> str:
        return "Checkout returns HTTP 500 for all customers."

    @task.llm(
        llm_conn_id="pydanticai_default",
        system_prompt="You triage support tickets. Do not answer them.",
        output_type=Triage,
    )
    def triage(ticket: str):
        return "Triage this ticket: {{ ticket }}"

    @task
    def store(result: Triage):
        print(result.priority, result.summary)

    store(triage(fetch_ticket()))


ticket_triage()
```

| Rule | Detail |
|---|---|
| `Literal` over `str` | `str` allows "P0", "Critical (P0)" and "urgent"; `Literal` only the listed values |
| Class at **module scope** | the consumer re-imports it; a class nested in the Dag function cannot be loaded |
| Same Dag | the worker registers the class for deserialization, no configuration needed |
| **Another Dag** pulls the XCom | add the class to `[core] allowed_deserialization_classes`, or use `serialize_output=True` |
| `serialize_output=True` | pushes a `dict`; read `result["priority"]`, not `result.priority` |
| `output_type=[Triage, int]` | a list of types: the model arrives as a `dict` |
| Big results | XCom is for small values; write data to storage and pass the path |

> **Found while testing 3.4.1 / 1.3.0:** `dag.test()` runs in one process without the worker start-up that registers the class. The consumer failed with `ImportError: ... was not found in allow list for deserialization imports`. It worked after adding the class to `AIRFLOW__CORE__ALLOWED_DESERIALIZATION_CLASSES`. The error does not mean your Dag is wrong.

**Jinja in the prompt.** The string a `@task.llm` function returns is rendered as a template. Refer to arguments as `{{ ticket }}`. With an f-string, braces inside the ticket text would be treated as template code too.

## 2.3 Branching on AI output

| Option | How | Choose when |
|---|---|---|
| `@task.llm` + `@task.branch` | the model returns data, your code picks the path | you need the label later, want rules and tests, or a safe default |
| `@task.llm_branch` | the model picks one of the direct downstream tasks | the label is only for routing |
| `HITLBranchOperator` | a person picks | the decision is too important for a model |

```python
from typing import Literal

from airflow.sdk import dag, task
from pydantic import BaseModel


class Label(BaseModel):
    topic: Literal["billing", "technical", "other"]
    confidence: Literal["low", "medium", "high"]


@dag(schedule=None, tags=["ai"])
def route_on_label():
    @task.llm(llm_conn_id="pydanticai_default", output_type=Label)
    def classify(text: str):
        return "Classify this message: {{ text }}"

    @task.branch
    def route(label: Label) -> str:
        if label.confidence == "low" or label.topic == "other":
            return "ask_human"
        return f"handle_{label.topic}"

    @task
    def handle_billing(): ...

    @task
    def handle_technical(): ...

    @task
    def ask_human(): ...

    @task(trigger_rule="none_failed_min_one_success")
    def record(): ...

    route(classify("I was charged twice.")) >> [handle_billing(), handle_technical(), ask_human()] >> record()


route_on_label()
```

Two details that are easy to miss:
- The **join** needs `none_failed_min_one_success`. With the default `all_success` it is skipped, because the unchosen branches are skipped.
- Give uncertainty its own path. A model asked to choose will choose.

## 2.4 Two kinds of retries

```mermaid
sequenceDiagram
  participant S as Scheduler
  participant T as Task attempt
  participant M as Model
  T->>M: prompt
  M-->>T: output does not fit the schema
  T->>M: ask again with the validation error (output retry)
  M-->>T: HTTP 429
  T-->>S: attempt fails
  S->>T: new attempt after retry_delay (Airflow retry)
```

| | Output retry | Airflow retry |
|---|---|---|
| Set with | `output_retries` on LLM tasks; `agent_params={"retries": n}` on agents | `retries`, `retry_delay`, `retry_exponential_backoff` |
| Handles | an answer that fails validation | the task attempt failed: rate limit, outage, timeout |
| Scope | same attempt, same conversation | new attempt |
| Cost | one more model request | everything again, unless durable execution replays it |

Not every failure deserves a retry. Waiting fixes a 429; it does not fix an expired key.

### Retry policies (Airflow 3.3+)

| Policy | Who decides | Note |
|---|---|---|
| `ExceptionRetryPolicy` | rules by exception type | free and deterministic, **use it first** |
| `ClassifierRetryPolicy` | a model picks a category, your table decides | from the Common AI provider |
| `LLMRetryPolicy` | a model decides on retry and delay and explains | one extra model call per failure |

Actions are `RETRY`, `FAIL`, `RESCHEDULE` and `DEFAULT`. A policy can stop earlier than `retries`; its `RETRY` **cannot go beyond** it. First matching rule wins.

```python
from datetime import timedelta

from airflow.sdk import ExceptionRetryPolicy, RetryAction, RetryRule, dag, task

policy = ExceptionRetryPolicy(
    rules=[
        RetryRule(exception=PermissionError, action=RetryAction.FAIL, reason="bad credentials"),
        RetryRule(exception="pydantic_ai.exceptions.UsageLimitExceeded", action=RetryAction.FAIL),
        RetryRule(exception=ConnectionError, action=RetryAction.RETRY, retry_delay=timedelta(minutes=2)),
    ]
)


@dag(schedule=None, tags=["ai"])
def summarize_with_policy():
    @task.llm(
        llm_conn_id="pydanticai_default",
        retries=4,
        retry_delay=timedelta(seconds=30),
        retry_policy=policy,
        execution_timeout=timedelta(minutes=5),
        pool="default_pool",
    )
    def summarize():
        return "Summarize: the nightly load finished two hours late."

    summarize()


summarize_with_policy()
```

`fallback_rules` on `LLMRetryPolicy` are used **only when the classification call itself fails**. They are not a shortcut for known errors.

## 2.5 Timeouts and capacity

| Control | Limits | Typical use |
|---|---|---|
| `execution_timeout` | running time of **one attempt** | a hung model call |
| `dagrun_timeout` | the whole run | an end-to-end deadline |
| `pool` + `pool_slots` | concurrent tasks **across all Dags** | a provider's rate limit |
| `max_active_tis_per_dag` | concurrent instances of one task, all runs | a mapped LLM task |
| `max_active_tis_per_dagrun` | the same within one run | fairness between runs |
| `max_map_length` (default 1024) | size of one expansion | more items: send chunks |

Several Dags share one API key → **a pool**. A per-task limit does not see the other Dags.

```python
from airflow.sdk import dag, task


@dag(schedule=None, tags=["ai"])
def summarize_many():
    @task
    def list_docs() -> list[str]:
        return ["first document", "second document"]

    @task.llm(
        llm_conn_id="pydanticai_default",
        pool="default_pool",  # in practice a dedicated pool, for example "llm_api" with 5 slots
        max_active_tis_per_dagrun=5,
        retries=2,
    )
    def summarize(doc: str):
        return "Summarize in one sentence: {{ doc }}"

    @task
    def collect(summaries: list[str]):
        print(len(list(summaries)))

    collect(summarize.expand(doc=list_docs()))


summarize_many()
```

## 2.6 Usage limits

```python
from airflow.sdk import dag, task
from pydantic_ai.usage import UsageLimits


@dag(schedule=None, tags=["ai"])
def capped():
    @task.llm(
        llm_conn_id="pydanticai_default",
        usage_limits=UsageLimits(request_limit=3, total_tokens_limit=4_000),
    )
    def summarize():
        return "Summarize the incident report."

    summarize()


capped()
```

| Field | Caps |
|---|---|
| `request_limit` | model requests. **Default 50**, also when you only set another field |
| `input_tokens_limit`, `output_tokens_limit`, `total_tokens_limit` | tokens |
| `tool_calls_limit` | successful tool calls (agents) |
| `cost_limit` | estimated USD. Checked **after** a response, so not a hard guarantee; not enforced for a model without a known price |

- Over the limit: `UsageLimitExceeded`, the task fails.
- Provider 1.0+ on Airflow 3.3+: the total covers **all attempts**. A retry after a spent token budget fails again at once, which is why the policy above fails on it. Before that, each attempt had its own budget.
- A `dict` instead of `UsageLimits` can be templated with Jinja.
- `max_tokens` in `model_settings` is different: it cuts **one response**, it does not fail the task by itself.

## 2.7 Durable execution

```mermaid
sequenceDiagram
  participant A1 as Attempt 1
  participant J as Journal (task state store)
  participant A2 as Attempt 2
  A1->>J: model call 1
  A1->>J: tool call: query
  A1-xA1: provider outage in model call 2
  A2->>J: replay model call 1 and the query
  A2->>A2: run model call 2 live
```

| Question | Answer |
|---|---|
| What is it for | agents: a retry **replays** finished model and tool calls instead of paying and acting again |
| Where | `@task.agent` / `AgentOperator`. `@task.llm` has no `durable` parameter: it is a single step |
| Default | provider 1.3.0 on Airflow 3.3+: on when the task can retry. **Earlier: off, set `durable=True`** |
| Storage | Airflow 3.3+: task state store. Before: `[common.ai] durable_cache_path` |
| When is a step not replayed | prompt, model, settings or tools changed; from the first difference on, steps run live |
| After success | the journal is deleted |
| Turn it off | `durable=False`, for example when a tool's effect does not survive the attempt |

Durable execution makes a retry cheap. It does not decide **whether** to retry; that is the retry policy.

## 2.8 Testing without a real model

`TestModel` from pydantic-ai returns schema-valid dummy data and calls no API. This ran for this guide:

```python
from unittest.mock import patch

from airflow.providers.common.ai.hooks.pydantic_ai import PydanticAIHook
from pydantic_ai.models.test import TestModel


def run_with_fake_model(dag):
    """Run a Dag locally. The connection must exist, its key can be a dummy value."""
    with patch.object(PydanticAIHook, "get_conn", lambda self, *a, **k: TestModel()):
        return dag.test()
```

It checks wiring, schema and branching, not the quality of answers. That is what evals are for (chapter 05).

## What the exam asks / traps

- [ ] Side effect in the same task as the model call → split it.
- [ ] `output_type` class defined inside the `@dag` function → deserialization fails downstream.
- [ ] `serialize_output=True` → `result["x"]`, not `result.x`.
- [ ] Schema error → output retry. Rate limit → Airflow retry. Expired key → fail at once.
- [ ] Rate limit shared by several Dags → pool, not `max_active_tis_per_dag`.
- [ ] `execution_timeout` is per attempt.
- [ ] Setting only a token limit still leaves `request_limit=50`.
- [ ] `cost_limit` can be overshot by the last response.
- [ ] Join after a branch is skipped → trigger rule `none_failed_min_one_success`.
- [ ] Durable execution belongs to agents. In older material it is opt-in.
- [ ] A policy's `RETRY` cannot exceed `retries`.

## Sources

- [LLM operators and usage limits](https://airflow.apache.org/docs/apache-airflow-providers-common-ai/stable/operators/llm.html), [Structured output](https://airflow.apache.org/docs/apache-airflow-providers-common-ai/stable/structured_output.html)
- [Durable execution](https://airflow.apache.org/docs/apache-airflow-providers-common-ai/stable/durable_execution.html), [Retry policies for AI](https://airflow.apache.org/docs/apache-airflow-providers-common-ai/stable/retry_policies.html)
- [Tasks: timeouts and retry policies](https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/tasks.html), [Pools](https://airflow.apache.org/docs/apache-airflow/stable/administration-and-deployment/pools.html), [Dynamic task mapping](https://airflow.apache.org/docs/apache-airflow/stable/authoring-and-scheduling/dynamic-task-mapping.html)
- [LLM orchestration by Astronomer](https://www.astronomer.io/docs/airflow/ai-orchestration-llm)
