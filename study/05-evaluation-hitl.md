# 5. Evaluation and human-in-the-loop

> A green task means the model answered in the right shape. It does not mean the answer is good.

## 5.1 Kinds of checks

| Check | Good for | Cost |
|---|---|---|
| Deterministic code | format, length, forbidden words, does the SQL parse, exact match with a known label | free, always the same |
| **LLM-as-a-judge** | tone, relevance, completeness, agreement with a reference | one more model call |
| Human | high stakes, irreversible, legal, unclear cases | slow and expensive |

Use them in that order: code first, a judge for what code cannot check, people for what remains.

| | Online evaluation | Offline evaluation |
|---|---|---|
| When | inside the live run, before the output is used | separate Dag, on a schedule or after a prompt or model change |
| Can stop a bad output | **yes** | no |
| Data | the current case | a **golden dataset**: inputs with expected outputs |
| Answers | "may this go out?" | "is version B better than A?" |

- **Closed-ended** task (one right answer): accuracy, precision, recall, F1.
- **Open-ended** task (many good answers): rubric, similarity to a reference, judge.
- Version the golden dataset. Scores from different versions are not comparable.

## 5.2 LLM-as-a-judge and branching on the verdict

```mermaid
flowchart LR
  D["draft @task.llm"] --> J["judge @task.llm"]
  J --> R{route on verdict}
  R -->|pass| P[publish]
  R -->|unsure| H[human review]
  R -->|fail| Q[quarantine]
```

```python
from typing import Literal

from airflow.sdk import dag, task
from pydantic import BaseModel, Field


class Verdict(BaseModel):
    decision: Literal["pass", "fail"] = Field(
        description="pass: every claim is supported by the source. fail: at least one is not."
    )
    confidence: Literal["low", "medium", "high"]
    reasoning: str = Field(description="One sentence.")


@dag(schedule=None, tags=["ai"])
def judged_reply():
    @task
    def load_source() -> str:
        return "Orders ship within 3 working days. Returns are free for 30 days."

    @task.llm(llm_conn_id="pydanticai_default", system_prompt="Answer customers. Use only the source.")
    def draft(source: str):
        return "Source: {{ source }}\nQuestion: How long can I return an order?"

    @task.llm(
        llm_conn_id="pydanticai_default",
        system_prompt="You check replies against a source. Do not rewrite them.",
        output_type=Verdict,
        model_settings={"temperature": 0},
    )
    def judge(source: str, reply: str):
        return "Source: {{ source }}\n\nReply: {{ reply }}"

    @task.branch
    def route(verdict: Verdict) -> str:
        if verdict.confidence == "low":
            return "human_review"
        return "publish" if verdict.decision == "pass" else "quarantine"

    @task
    def publish(): ...

    @task
    def human_review(): ...

    @task
    def quarantine(): ...

    source = load_source()
    route(judge(source, draft(source))) >> [publish(), human_review(), quarantine()]


judged_reply()
```

| Rule for a judge | Why |
|---|---|
| **Separate task** from the one it judges | own retry, log, model and limits |
| Explicit rubric: dimensions with described levels | "is it good?" gives random answers |
| `Literal` levels rather than a 1-100 score | easier to define and to branch on |
| Give it the source or a reference | without it, it can only judge plausibility |
| Ask for a reason and confidence | for audits and for routing to people |
| **Branch in code** on the verdict | the rule is visible and testable |
| Compare the judge with human labels now and then | a judge is a model and can be wrong |

Independent criteria, such as facts and tone, are better as two judges in parallel.

## 5.3 Human-in-the-loop operators

From the **standard provider** (`airflow.providers.standard.operators.hitl`), Airflow 3.1+. They work in any Dag, with or without AI.

| Operator | The person | Result |
|---|---|---|
| `HITLOperator` | picks one or more `options`, may fill in `params` | XCom with the answer |
| `ApprovalOperator` | Approve or Reject | Reject **skips** the direct downstream tasks |
| `HITLBranchOperator` | chooses the path | the chosen downstream tasks run |
| `HITLEntryOperator` | fills in a form | values in XCom |

XCom keys: `chosen_options` (a list), `params_input`, `responded_at`, `responded_by_user`.

```python
from datetime import timedelta

from airflow.providers.standard.operators.hitl import ApprovalOperator, HITLBranchOperator
from airflow.sdk import dag, task


@dag(schedule=None, tags=["ai"])
def human_gates():
    @task.llm(llm_conn_id="pydanticai_default")
    def draft():
        return "Write a two-sentence outage notice."

    approve = ApprovalOperator(
        task_id="approve",
        subject="Send this notice?",
        body="{{ ti.xcom_pull(task_ids='draft') }}",
        defaults="Reject",                      # used when nobody answers
        response_timeout=timedelta(hours=4),
    )

    channel = HITLBranchOperator(
        task_id="channel",
        subject="Where should it go?",
        options=["E-mail", "Status page"],
        options_mapping={"E-mail": "send_email", "Status page": "post_status"},
    )

    @task
    def send_email(): ...

    @task
    def post_status(): ...

    draft() >> approve >> channel >> [send_email(), post_status()]


human_gates()
```

| Detail | Behaviour |
|---|---|
| Where to answer | UI: **Required Actions** (Browse menu, or the tab on the task), or the REST API |
| State | Airflow 3.3+: **`awaiting_input`**, no worker slot, no triggerer, no pool slot. 3.1/3.2: `deferred`, a triggerer must run |
| `response_timeout` | how long to wait. Passing with `defaults` → the default is taken. **Without `defaults` → the task fails** |
| `execution_timeout` | something else: the running phase. Using it for the wait is deprecated |
| `assigned_users` | who may answer |
| `notifiers` | tell the reviewer; nothing is sent by default |
| `ApprovalOperator` rejected | the operator task itself is **success**; `fail_on_reject=True` makes it fail |
| `ignore_downstream_trigger_rules=True` | skips everything downstream, not only the direct tasks |
| `options` on `ApprovalOperator` | not allowed, they are fixed |

Choose `defaults` for safety: for anything outward-facing, silence should mean *no*.

## 5.4 Approval built into AI tasks

| | `require_approval=True` | `enable_hitl_review=True` | `.approval_required()` |
|---|---|---|---|
| On | LLM operators | `@task.agent` | a toolset of `@task.agent` |
| Reviews | the finished output, once | the output, in **several rounds** with feedback | **one tool call before it runs** |
| The person can | approve, reject, edit with `allow_modifications=True` | approve, reject, request changes → the agent regenerates | approve or reject with a reason |
| Rejection | the task **fails** (`fail_on_reject=True` by default; on `llm_branch` it skips) | the task fails by default | the agent is told and **carries on** without it |
| Time limit | `approval_timeout`, then `on_approval_timeout`: `fail` (default), `approve`, `reject` | `hitl_timeout`, `max_hitl_iterations` (default 5) | `tool_approval_timeout`, then `fail` (default) or `deny` |
| Needs Airflow | 3.1+ | 3.1+ | 3.3+ |

```python
from datetime import timedelta

from airflow.providers.common.ai.operators.agent import AgentOperator
from airflow.sdk import dag, task
from pydantic_ai.toolsets.function import FunctionToolset


def lookup_order(order_id: int) -> str:
    """Look up an order."""
    return f"order {order_id}: lost in transit"


def refund_order(order_id: int) -> str:
    """Refund an order. Irreversible."""
    return f"refunded {order_id}"


shop = FunctionToolset(tools=[lookup_order, refund_order]).approval_required(
    lambda ctx, tool_def, args: tool_def.name == "refund_order"
)


@dag(schedule=None, tags=["ai"])
def approvals():
    @task.llm(
        llm_conn_id="pydanticai_default",
        require_approval=True,
        allow_modifications=True,
        approval_timeout=timedelta(hours=8),
    )
    def draft_reply():
        return "Draft a reply about a delayed order."

    @task
    def send(text: str):
        print(text)  # the edited version, if the reviewer changed it

    send(draft_reply())

    AgentOperator(
        task_id="handle_ticket",
        llm_conn_id="pydanticai_default",
        prompt="Order 7 never arrived. Resolve it.",
        toolsets=[shop],
        tool_approval_timeout=timedelta(hours=4),
    )


approvals()
```

### Which gate

```mermaid
flowchart TD
  A{What does the person decide?} -->|is this finished text OK| B["require_approval on @task.llm"]
  A -->|how should the agent improve it| C[enable_hitl_review]
  A -->|may the agent do this action| D[.approval_required on the toolset]
  A -->|which path, or extra input| E[HITLBranchOperator, HITLOperator, HITLEntryOperator]
  A -->|continue or stop, no AI task involved| F[ApprovalOperator]
```

## 5.5 Production checklist

- [ ] Smallest pattern that works: code → LLM task → agent
- [ ] `output_type` with `Literal` and descriptions
- [ ] Limits: `usage_limits`, `execution_timeout`, pool
- [ ] Retry rules that fail fast on bad credentials
- [ ] Read-only connection for every reading agent
- [ ] Deterministic checks, then a judge, then people for the rest
- [ ] A safe default when nobody answers
- [ ] Golden dataset and an eval Dag before changing prompt or model

## What the exam asks / traps

- [ ] Success state ≠ good answer.
- [ ] A judge is a separate `@task.llm` with structured output, and **code** branches on it.
- [ ] Judge without a source cannot detect a made-up fact.
- [ ] `ApprovalOperator` rejected: downstream skipped, operator successful. `require_approval` rejected: the LLM task **fails**.
- [ ] Timeout without `defaults` fails the task.
- [ ] `response_timeout` for the wait, not `execution_timeout`.
- [ ] Waiting takes no worker slot. State name depends on the version.
- [ ] One finished text → `require_approval`. Feedback rounds → `enable_hitl_review`. Single action → `.approval_required()`.
- [ ] HITL operators are in the **standard** provider, not in Common AI.
- [ ] Online evaluation can block; offline evaluation compares versions.

## Sources

- [AI model evals by Astronomer](https://www.astronomer.io/docs/airflow/ai-orchestration-model-evals), [Human-in-the-loop by Astronomer](https://www.astronomer.io/docs/airflow/airflow-human-in-the-loop)
- [HITL tutorial](https://airflow.apache.org/docs/apache-airflow/stable/tutorial/hitl.html), [HITL operators](https://airflow.apache.org/docs/apache-airflow-providers-standard/stable/operators/hitl.html)
- [Approval gates](https://airflow.apache.org/docs/apache-airflow-providers-common-ai/stable/approval_gates.html), [HITL review](https://airflow.apache.org/docs/apache-airflow-providers-common-ai/stable/hitl_review.html), [Tool approval](https://airflow.apache.org/docs/apache-airflow-providers-common-ai/stable/tool_approval.html)
