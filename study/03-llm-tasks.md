# 3. Single-turn LLM tasks: `@task.llm`

> One prompt in, one answer out. No tools.

## 3.1 Anatomy

```python
from typing import Literal

from airflow.sdk import dag, task
from pydantic import BaseModel, Field


class Review(BaseModel):
    sentiment: Literal["positive", "neutral", "negative"]
    product: str | None = Field(description="Product name, or null if none is mentioned.")


@dag(schedule="@daily", tags=["ai"])
def reviews():
    @task.llm(
        llm_conn_id="pydanticai_default",       # who: provider, key, default model
        system_prompt="You label product reviews. Use only the review text.",
        output_type=Review,                     # contract
        model_settings={"temperature": 0, "max_tokens": 300},
        output_retries=2,                       # ask again when validation fails
        retries=3,                              # ordinary Airflow retries
    )
    def label(review: str):
        return "Review: {{ review }}"           # the return value is the USER prompt

    @task
    def store(result: Review):
        print(result.sentiment, result.product)

    store(label("The kettle broke after two days."))


reviews()
```

**The function does not call the model.** It returns the prompt; the operator behind the decorator sends it, validates the answer and pushes it to XCom.

| Parameter | Meaning |
|---|---|
| `llm_conn_id` | connection to the provider, required |
| `model_id` | overrides the model from the connection |
| `system_prompt` | role and standing rules; Jinja template |
| `output_type` | `str` by default; a Pydantic model, `Literal`, `list[...]`, `bool`... |
| `output_retries` | how often the model is asked again after failed validation |
| `model_settings` | `temperature`, `max_tokens`, ... |
| `usage_limits` | request, token and cost caps (chapter 02) |
| `fallback_conn_ids` | other connections to try when the provider is unavailable |
| `serialize_output` | push a Pydantic result as `dict` |
| `require_approval`, `allow_modifications`, `approval_timeout`, `on_approval_timeout` | human gate (chapter 05) |

Not accepted: `toolsets`, `capabilities`, and since provider 1.0 `agent_params`. Tools belong to `@task.agent`. In older material you will see `agent_params={"model_settings": {...}}` and `agent_params={"retries": n}` here; the replacements are `model_settings` and `output_retries`.

The same as an operator:

```python
from airflow.providers.common.ai.operators.llm import LLMOperator
from airflow.sdk import dag


@dag(schedule=None, tags=["ai"])
def classic_style():
    LLMOperator(
        task_id="summarize",
        llm_conn_id="pydanticai_default",
        system_prompt="You are concise.",
        prompt="Summarize the run on {{ ds }}.",
    )


classic_style()
```

## 3.2 Connection and model choice

| Connection field | Content |
|---|---|
| Type | `pydanticai` ("Pydantic AI"); separate types for Azure OpenAI, Bedrock and Vertex AI |
| Default ID | `pydanticai_default` |
| Password | API key |
| Host | base URL, only for custom endpoints such as Ollama or a proxy |
| Extra `model` | **`provider:model`**, for example `anthropic:claude-sonnet-5` |

```mermaid
flowchart LR
  A["model_id on the task"] -->|set| U[used]
  A -->|not set| B["model in the connection"] -->|set| U
  B -->|not set| E[error: no model]
```

- Changing vendor = editing the connection, no Dag change. That is the main argument for keeping the model there.
- Without a default provider on the connection, a bare name without the `provider:` prefix raises `ValueError`.
- `fallback_conn_ids` handles an outage **inside the same attempt**, by moving to the next vendor. A retry would go back to the same one.

| Choosing a model | Direction |
|---|---|
| Labels, short extraction, high volume | small and cheap |
| Long documents | check the context window first |
| Hard reasoning, code, planning | large |
| Judge | often a cheaper model is enough; measure it |
| Unsure | start small, run an eval, move up only if it fails |

## 3.3 System prompt and user prompt

| | System prompt | User prompt |
|---|---|---|
| Set in | `system_prompt=` | return value of the function (`prompt=` on the operator) |
| Holds | role, rules, tone, tie-breakers | this item's data and request |
| Changes | rarely | per task instance |

- Field names, types and descriptions of `output_type` are **sent to the model**. Do not repeat the schema in the prompt; write good `Field(description=...)` texts.
- Say what to do with missing data ("null if none is mentioned"), or the model invents something.
- Untrusted text belongs in the user prompt, and can still contain instructions (**prompt injection**).

## 3.4 Structured output

| `output_type` | XCom holds |
|---|---|
| `str` | text |
| `Literal["a", "b"]` | one of the values |
| `list[str]` | list |
| Pydantic model | the model instance, typed |
| Pydantic model + `serialize_output=True` | `dict` |
| `[Model, int]` | the model as `dict` |

```python
from typing import Literal

from airflow.sdk import dag, task


@dag(schedule=None, tags=["ai"])
def simple_label():
    @task.llm(
        llm_conn_id="pydanticai_default",
        output_type=Literal["bug", "feature", "question"],
    )
    def label(issue: str):
        return "Label this issue: {{ issue }}"

    label("The export button does nothing.")


simple_label()
```

If validation still fails after the output retries, the task attempt fails. A valid schema says nothing about **truth**: `sentiment="positive"` is valid and can be wrong.

## 3.5 Model settings

| Setting | Effect | Advice |
|---|---|---|
| `temperature` | higher = more varied | 0 for labels and extraction, higher for creative text |
| `max_tokens` | caps the length of one response | too low cuts the answer, which then may fail validation |

Settings are passed to the provider; a model may not support every one.

## 3.6 `@task.llm_branch`

```python
from airflow.sdk import dag, task


@dag(schedule=None, tags=["ai"])
def llm_routing():
    @task.llm_branch(
        llm_conn_id="pydanticai_default",
        system_prompt="Route the ticket to the team that will resolve it.",
        branches={
            "handle_auth": "Sign-in, passwords, 2FA. Owns missing reset e-mails.",
            "handle_billing": "Invoices, charges and refunds.",
            "needs_human": "Anything unclear or outside the other teams.",
        },
    )
    def route(ticket: str):
        return "Ticket: {{ ticket }}"

    @task
    def handle_auth(): ...

    @task
    def handle_billing(): ...

    @task
    def needs_human(): ...

    route("My reset e-mail never arrived.") >> [handle_auth(), handle_billing(), needs_human()]


llm_routing()
```

- The options come from the **direct downstream tasks**, as a constrained choice. The model cannot invent a task ID.
- `branches` adds descriptions. A key that is not a downstream task fails the task before the model is called.
- `allow_multiple_branches=True` lets it pick several. The rest is skipped.
- The pick is the **best of what is offered**. Offer a "none of these" branch if that is a real outcome.
- It does not accept `output_type`; that raises `TypeError`.

## 3.7 Relatives of `@task.llm`

| Decorator | Does | Trap |
|---|---|---|
| `@task.llm_sql` | turns a question into SQL | it **does not run** the query; another task does, ideally with a read-only connection |
| `@task.llm_file_analysis` | reads files or images chosen by the author | still a single turn |
| `@task.llm_schema_compare` | compares schemas across systems | |
| `@task.llm_batch` | many prompts through the provider's batch API | about half the price, **up to 24 hours**; results go to object storage, XCom has only a manifest |

| 10,000 prompts: how? | |
|---|---|
| Needed within minutes, or each item needs its own log and retry | mapped `@task.llm` with a pool |
| Can wait until tomorrow, price matters | `@task.llm_batch` |

## What the exam asks / traps

- [ ] The decorated function returns the **prompt**, not the answer.
- [ ] `model_id` on the task beats the model on the connection.
- [ ] The model name has the form `provider:model`.
- [ ] The API key goes into the connection's password, never into the Dag or the system prompt.
- [ ] `toolsets` on `@task.llm` is an error; use `@task.agent`.
- [ ] Reliable labels need `Literal`, not a sentence in the prompt asking for one word.
- [ ] `max_tokens` limits the response; `usage_limits` limits the run.
- [ ] `@task.llm_sql` generates, it does not execute.
- [ ] `@task.llm_branch` can only choose direct downstream tasks.
- [ ] Batch results are not in XCom.
- [ ] Schema-valid is not the same as correct.

## Sources

- [LLMOperator and @task.llm](https://airflow.apache.org/docs/apache-airflow-providers-common-ai/stable/operators/llm.html), [LLM branch](https://airflow.apache.org/docs/apache-airflow-providers-common-ai/stable/operators/llm_branch.html), [LLM batch](https://airflow.apache.org/docs/apache-airflow-providers-common-ai/stable/operators/llm_batch.html), [LLM SQL](https://airflow.apache.org/docs/apache-airflow-providers-common-ai/stable/operators/llm_sql.html)
- [Pydantic AI connection](https://airflow.apache.org/docs/apache-airflow-providers-common-ai/stable/connections/pydantic_ai.html), [Provider fallback](https://airflow.apache.org/docs/apache-airflow-providers-common-ai/stable/provider_fallback.html)
- [LLM orchestration by Astronomer](https://www.astronomer.io/docs/airflow/ai-orchestration-llm)
