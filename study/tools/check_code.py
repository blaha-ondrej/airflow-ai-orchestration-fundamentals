"""Checks the Python samples in study/*.md and in the quiz data. Run it inside the Airflow container.

Every ```python block must be valid Python. A block that defines a Dag (has `@dag` or `DAG(` and an
import) is also loaded by Airflow, which must find a Dag and no import error. A block whose first
line starts with `# broken:` shows a deliberate mistake and is only checked for syntax.
"""
import ast, glob, json, os, re, sys, tempfile, textwrap

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
FENCE = re.compile(r"^```python\n(.*?)^```", re.S | re.M)


def blocks():
    for p in sorted(glob.glob(os.path.join(ROOT, "*.md"))):
        text = open(p, encoding="utf-8").read()
        for m in FENCE.finditer(text):
            yield f"{os.path.basename(p)}:{text[:m.start()].count(chr(10)) + 1}", m.group(1), True
    for p in sorted(glob.glob(os.path.join(ROOT, "data", "t*.json"))):
        d = json.load(open(p, encoding="utf-8"))
        for item in d["questions"] + d["flashcards"]:
            for text in [v for v in item.values() if isinstance(v, str)] + item.get("options", []):
                for m in FENCE.finditer(text if text.endswith("\n") else text + "\n"):
                    yield item["id"], m.group(1), False


def main():
    failed, dags, n = [], {}, 0
    tmp = tempfile.mkdtemp()
    for i, (where, code, load) in enumerate(blocks()):
        n += 1
        try:
            ast.parse(textwrap.dedent(code))
        except SyntaxError as e:
            failed.append(f"{where}: {e}")
            continue
        if load and not code.startswith("# broken:") and re.search(r"@dag\b|\bDAG\(", code) and "import" in code:
            path = os.path.join(tmp, f"sample_{i}.py")
            open(path, "w", encoding="utf-8").write(code)
            dags[path] = where
    if dags:
        from airflow.dag_processing.dagbag import DagBag

        for path, where in dags.items():
            bag = DagBag(dag_folder=path, include_examples=False)
            if bag.import_errors:
                failed.append(f"{where}: {list(bag.import_errors.values())[0].strip().splitlines()[-1]}")
            elif not bag.dags:
                failed.append(f"{where}: no Dag found")
    print(f"{n} Python blocks, {len(dags)} loaded as Dags, {len(failed)} failed")
    print("\n".join(failed))
    sys.exit(bool(failed))


if __name__ == "__main__":
    main()
