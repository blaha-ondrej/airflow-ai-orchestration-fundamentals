# AI Orchestration Fundamentals: Exam Overview

> As of 26 December 2026. Astronomer has **no public study guide** for this exam. The topic list below comes from the [official certification page](https://www.astronomer.io/certification/). The chapters expand it with the Apache Airflow and Common AI provider documentation and with Astronomer's own Learn guides. This is an unofficial study aid; the questions in `quiz.html` are original.

## Facts

| | | Source |
|---|---|---|
| Questions | 75 multiple choice | certification page |
| Time | 60 minutes (48 seconds per question) | certification page |
| Passing score | **80 %, 60 of 75** (the two Airflow 3 exams need 70 %) | certification page |
| Price | USD 150 | certification page |
| Language | English | certification page |
| Window | 30 days to take it once you enroll | certification page |
| Recommended | Working knowledge of Airflow: Dags, tasks, retries, scheduling | certification page |
| Question types | Multiple choice **and multiple answer** | search summary of the Academy page (unverified: the page refuses automated access) |
| Versions | Airflow **3.1 and above** and the **Common AI provider** | same, unverified |
| Prep | Free AI Orchestration learning path, five courses | [Academy](https://academy.astronomer.io/path/ai-orchestration-fundamentals) (sign-in may be needed) |

You can miss 15 questions. That is a thinner margin than on the other two exams, so aim for 90 % in the simulation.

## Topics and chapters

The page gives no weights. The split in the quiz is an estimate.

| Topic on the certification page | Chapter | Quiz topic |
|---|---|---|
| Concepts: prompt, chatbot, assistant, workflow, agent | [01](01-concepts.md) | T1 |
| Airflow as the orchestration layer for AI workflows | [01](01-concepts.md) | T1 |
| Good and bad fits for AI in data pipelines | [01](01-concepts.md) | T1 |
| AI-aware Dags: task boundaries, XCom contracts, branching on AI output | [02](02-ai-aware-dags.md) | T2 |
| Retries, timeouts, capacity controls, durable execution | [02](02-ai-aware-dags.md) | T2 |
| `@task.llm`: connections, model choice, system prompts, `output_type`, model settings | [03](03-llm-tasks.md) | T3 |
| `@task.agent`: when an agent is justified, toolsets, tool logging | [04](04-agent-tasks.md) | T4 |
| Data access safety: SQLToolset, HookToolset, MCPToolset, Agent Skills | [04](04-agent-tasks.md) | T4 |
| Evaluation: LLM-as-a-judge, branching on verdicts, human-in-the-loop operators | [05](05-evaluation-hitl.md) | T5 |

## Versions: exam versus today

Everything here was checked on **Airflow 3.4.1** with **`apache-airflow-providers-common-ai` 1.3.0**. The provider changes fast and the exam may have been written against an older release. Learn both columns.

> **The published "stable" docs run ahead of the release.** On 26 December 2026 they describe `AgentSkills` and `HttpToolset`; importing them from 1.3.0, the newest version on PyPI, fails. If a documented name does not import, check your installed version first.

| Topic | Older behaviour, may be in the exam or in courses | Now |
|---|---|---|
| Durable execution on agents | Opt-in: `durable=True` (default `False`) | From provider **1.3.0** on Airflow 3.3+, **on by default** for an agent task that can retry (`durable=None`) |
| Durable storage | Before Airflow 3.3: needs `[common.ai] durable_cache_path` | Airflow 3.3+: task state store, no configuration |
| `model_settings` on `@task.llm` | Inside `agent_params={"model_settings": {...}}` | Provider 1.0+: direct `model_settings={...}`; `agent_params` on an LLM operator is a `TypeError` |
| Output retries on `@task.llm` | `agent_params={"retries": n}` | `output_retries=n` |
| State while waiting for a person | Airflow 3.1 and 3.2: `deferred`, needs a triggerer | Airflow 3.3+: **`awaiting_input`**, no worker slot, no triggerer |
| Agent review loop (`enable_hitl_review`) while waiting | 3.1 and 3.2: task stays `running` and polls, holding its worker slot | 3.3+: `awaiting_input` |
| `usage_limits` | Counted per attempt | Provider 1.0+ on Airflow 3.3+: **one total across all attempts** |
| Agent Skills | `AgentSkillsToolset` in `toolsets=` | **Same in 1.3.0, the latest release** (experimental). The published docs already describe its successor, an `AgentSkills` capability, which 1.3.0 does not contain |
| Reviewer's edit that does not fit `output_type` | Raw string went downstream | Provider 1.0+: task fails with `ReviewedOutputValidationError` |
| `enable_hitl_review` + `durable=True` | Refused at parse time | Accepted in 1.3.0 (checked in the container) |
| Tool approval (`.approval_required()`) | Not available before Airflow 3.3 | 3.3: one request per task instance per Dag run; 3.4+: at every marked step |
| Retry policies | Not available before Airflow 3.3 | 3.3+; `ChainRetryPolicy` in `airflow.sdk` from 3.4 |

## Set up the provider in this Astro project

1. Add the provider to `requirements.txt`. Pick the extra for your model vendor; `sql` is for `SQLToolset` and `@task.llm_sql`, `mcp` for `MCPToolset`, `skills` for Agent Skills.

   ```text
   apache-airflow-providers-common-ai[openai,sql,mcp,skills]==1.3.0
   ```

2. Put the connection into `.env`. That file is in `.gitignore`. **This repository is public, so never put a key into a Dag, `requirements.txt` or `Dockerfile`.**

   ```text
   AIRFLOW_CONN_PYDANTICAI_DEFAULT='{"conn_type": "pydanticai", "password": "<your API key>", "extra": {"model": "openai:<model name>"}}'
   ```

3. Run `astro dev restart`; both files are read at build or start.

A connection from an environment variable works in tasks but is not listed in the UI. In production, use a secrets backend.

**Practising without paying:** Dags parse and show in the UI without a working key. To run the logic, replace the model with pydantic-ai's `TestModel`; see chapter 02.

## Candidate reports

I found one public write-up by someone who took this exam. It is a **personal report, not documentation**.

- [Gabriel Henrique, October 2026](https://gabrielh.dev/articles/ai-orchestration-fundamentals.html) groups the content into multi-agent systems, context engineering, secure tool calling and human-in-the-loop evaluation. Takeaways listed there: least access for each tool, validated parameters, human approval for changes to data, a log of every call.
- No Reddit thread about this exam turned up in the searches (26 December 2026).

Multi-agent systems and context engineering are **not** named on the certification page, but they are in Astronomer's Learn guides. Chapters 01 and 04 cover them briefly.

## Study plan

1. Read this page and the version table (15 min).
2. Chapters 01 → 02 → 03 → 04 → 05. Chapter 02 and 04 hold most of the detail.
3. After each chapter: flashcards for that topic in `quiz.html`, then its quiz, then "Wrong answers only".
4. Write one small Dag per chapter in `dags/` and look at it in the UI.
5. Two full simulations. Book the exam when both are above 90 %.

Rebuild the quiz after editing `data/*.json`: `python3 study/tools/build_quiz.py`.

## Sources

- [Astronomer certification page](https://www.astronomer.io/certification/)
- [AI orchestration overview](https://www.astronomer.io/docs/airflow/ai-orchestration-overview), [LLM orchestration](https://www.astronomer.io/docs/airflow/ai-orchestration-llm), [Agent orchestration](https://www.astronomer.io/docs/airflow/ai-orchestration-agent), [AI model evals](https://www.astronomer.io/docs/airflow/ai-orchestration-model-evals)
- [Common AI provider guide by Astronomer](https://www.astronomer.io/docs/airflow/airflow-common-ai-provider), [Human-in-the-loop guide](https://www.astronomer.io/docs/airflow/airflow-human-in-the-loop)
- [Common AI provider documentation](https://airflow.apache.org/docs/apache-airflow-providers-common-ai/stable/index.html) and its [changelog](https://airflow.apache.org/docs/apache-airflow-providers-common-ai/stable/changelog.html)
