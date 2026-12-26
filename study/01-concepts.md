# 1. AI orchestration concepts

> What the pieces are called, what Airflow does around a model call, and when a model belongs in a pipeline at all.

## 1.1 Vocabulary

The first five terms are named on the certification page. Airflow's documentation defines the agent precisely; the descriptions of prompt, chatbot and assistant are this guide's working definitions, so check the wording in the Academy course.

| Term | What it is | Who decides the next step |
|---|---|---|
| **Prompt** | The input to one model call. *System prompt*: standing instructions and role. *User prompt*: the concrete request with its data. | nobody, it is one call |
| **Chatbot** | A model behind a conversation. It answers with text, turn by turn. | the user, by sending the next message |
| **Assistant** | A chatbot with context and some tools, helping a person who stays in charge. | the user, with suggestions from the model |
| **Workflow** | A predefined sequence of steps, some of which may call a model. | **the author**, in code (the Dag) |
| **Agent** | A model running in a loop with tools. It picks a tool, reads the result and continues until it decides it is finished. | **the model**, at runtime |

The line the exam is most likely to test: in a **workflow** the path is known before the run; with an **agent** the sequence of calls is not.

| More terms | Meaning |
|---|---|
| Model | The LLM itself. Takes context in, produces output. |
| Harness | Code around the model: builds the request, parses the response, enforces the schema, runs the tool loop. Examples: Common AI provider / pydantic-ai, LangChain, LangGraph, CrewAI. |
| Context window | Maximum tokens of one call: system prompt, user prompt, tool descriptions, tool results **and** the answer. |
| Context engineering | Filling that window with the right information. In Airflow this is mostly upstream tasks. |
| Tool | A function the model can call to read from or act on a system. This is where most of the risk sits. |
| Token | The unit models are limited and billed by. |
| LLM-as-a-judge | A second model call that scores the output of the first. |
| Human-in-the-loop | A step that waits until a person approves, rejects, edits or chooses. |
| Eval | A repeatable, scored test of AI output. |

## 1.2 Airflow as the orchestration layer

```mermaid
flowchart LR
  subgraph macro["Macro orchestration: Airflow"]
    C[Fetch context] --> P
    subgraph P["AI task"]
      direction TB
      M1[Build request] --> M2[Model call] --> M3[Validate output]
      M3 -. tool loop for agents .-> M2
    end
    P --> J[Judge or human review] --> L[Load or publish]
  end
```

| Layer | Does | Tool |
|---|---|---|
| **Macro** orchestration | When it runs, what context it gets, parallel calls, retries, credentials, routing of the output, alerts | Airflow |
| **Micro** orchestration | Request, parsing, schema, token counting, tool-calling loop, inside one task | the harness |

- Airflow is **harness agnostic**: any framework runs in a plain `@task`. The Common AI provider is the Airflow-native choice.
- In a plain `@task`, credentials, review and limits are up to you. With the provider they are task parameters.
- Airflow is for **pipeline-driven** AI: scheduled, batch or triggered. A chat reply a user waits for belongs in an application, not in a Dag.

What Airflow gives an AI step that a script does not:

| Problem of model calls | Airflow feature |
|---|---|
| Rate limits, outages, timeouts | `retries`, `retry_delay`, retry policies, `execution_timeout` |
| Many inputs | dynamic task mapping, one task instance and one log per input |
| Provider capacity | pools, `max_active_tis_per_dag` |
| Keys | connections and secrets backends |
| "Which input produced this?" | task logs, XCom, run history, OpenTelemetry spans |
| Risky output | branching, human-in-the-loop operators |
| Prompt changed, results differ | versioned Dag bundles, backfills |

## 1.3 LLM task, agent task or several agents

```mermaid
flowchart TD
  A{Can plain code do it<br/>reliably?} -->|yes| X[Ordinary task, no model]
  A -->|no| B{Is one transformation of<br/>known input enough?}
  B -->|yes| L["@task.llm"]
  B -->|no| C{Must the model discover<br/>information at runtime?}
  C -->|no, I can fetch it upstream| L
  C -->|yes| G["@task.agent with toolsets"]
  G --> D{Distinct roles, or too much<br/>for one context window?}
  D -->|yes| M[Several agent tasks]
```

| Pattern | Calls | Use for | Example |
|---|---|---|---|
| LLM task | one | summarize, classify, extract, translate, draft | tag each review with a sentiment |
| Agent task | a loop, number unknown | look things up, act, decide the next step | investigate why revenue dropped |
| Multi-agent | several agent tasks linked by XCom | distinct roles, cross-checking | planner, workers, reviewer |

**Start with an LLM task.** It is cheaper, faster and easier to reason about. If you can fetch the data deterministically upstream, do that and pass it in the prompt.

Multi-agent patterns in Astronomer's guide: **orchestrator-worker** (one capable model splits the work, cheaper ones do it in parallel) and **council** (several agents judge the same input from different angles, one task combines them).

## 1.4 Good and bad fits

| Good fit | Bad fit | Why bad |
|---|---|---|
| Unstructured text into fields | Summing invoice lines | needs an exact, repeatable result; use SQL |
| Classification by criteria written in words | Checking `status == "PAID"` | a rule is free, instant and always right |
| Drafts that a person reviews | Unreviewed irreversible actions | no gate between a mistake and its effect |
| Summaries of long documents | Sub-second answers for a user | a Dag is not a request handler |
| Routing messy tickets | Joining two clean tables on a key | solved problem |
| Explaining an anomaly found by code | Finding it, when a threshold would do | the deterministic step is testable |

Good designs mix both: **deterministic tasks for everything that can be deterministic, the model only for the fuzzy step.**

## 1.5 Non-determinism

Tasks that call a model are not idempotent in the strict sense: a rerun or backfill can produce different text. What you can keep stable is the **shape** of the result.

- Keep every non-AI task idempotent, so the model is the only source of variation.
- One model call per task, doing one thing.
- Enforce the shape with `output_type`.
- Mark derived data, for example with an `ai_` column prefix.
- `temperature` 0 reduces variation; it does not guarantee identical output.

## What the exam asks / traps

- [ ] Workflow or agent? Look at **who chooses the next step**, not at how many model calls there are.
- [ ] "The team needs to summarize 5,000 tickets" is a mapped `@task.llm`, not an agent.
- [ ] An agent is justified by runtime discovery, not by the task being "complex".
- [ ] Airflow does macro orchestration. The tool loop is micro orchestration and runs inside the task.
- [ ] You do not have to use the Common AI provider; any framework runs in `@task`.
- [ ] A system prompt is guidance, **not a security control**. Permissions are.
- [ ] A deterministic rule beats a model whenever a rule exists.
- [ ] Tool descriptions and tool results use the context window too.
- [ ] `temperature=0` does not make a task idempotent.

## Sources

- [AI orchestration with Apache Airflow](https://www.astronomer.io/docs/airflow/ai-orchestration-overview)
- [Agent orchestration](https://www.astronomer.io/docs/airflow/ai-orchestration-agent)
- [Common AI: core concepts](https://airflow.apache.org/docs/apache-airflow-providers-common-ai/stable/concepts.html), [Why Common AI](https://airflow.apache.org/docs/apache-airflow-providers-common-ai/stable/why_common_ai.html)
