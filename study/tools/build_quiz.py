"""Builds study/quiz.html from study/data/*.json and study/tools/template.html.

Run from anywhere:  python3 study/tools/build_quiz.py
The result is one self-contained file that works offline.
"""
import collections, glob, html, json, os, re, sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def main():
    exam = json.load(open(os.path.join(ROOT, "data", "exam.json"), encoding="utf-8"))
    data = [json.load(open(p, encoding="utf-8")) for p in sorted(glob.glob(os.path.join(ROOT, "data", "t*.json")))]
    errors, ids = [], []
    for d in data:
        for q in d["questions"]:
            ids.append(q["id"])
            n, ans = len(q["options"]), q["answer"]
            if not ans or len(set(ans)) != len(ans) or any(a < 0 or a >= n for a in ans):
                errors.append(f"{q['id']}: bad answer index")
            if len(set(q["options"])) != n or n < 4:
                errors.append(f"{q['id']}: needs at least 4 distinct options")
            if (q["type"] == "single") != (len(ans) == 1):
                errors.append(f"{q['id']}: type does not match number of answers")
            if q["type"] == "multi" and f"Select {len(ans)}" not in q["q"]:
                errors.append(f"{q['id']}: multi question must say (Select {len(ans)})")
            # options are shuffled in the trainer, so an explanation must not point at a letter
            if re.search(r"\b(option|answer)s? [A-F]\b", q["explanation"], re.I):
                errors.append(f"{q['id']}: explanation refers to an option letter")
            if not q.get("source", "").startswith("https://"):
                errors.append(f"{q['id']}: missing source URL")
        ids += [f["id"] for f in d["flashcards"]]
    errors += [f"duplicate id {i}" for i, c in collections.Counter(ids).items() if c > 1]
    total = sum(len(d["questions"]) for d in data)
    if total < exam["n"]:
        errors.append(f"only {total} questions, the simulation needs {exam['n']}")
    if errors:
        sys.exit("\n".join("ERROR: " + e for e in errors))

    page = open(os.path.join(ROOT, "tools", "template.html"), encoding="utf-8").read()
    js = lambda o: json.dumps(o, ensure_ascii=False).replace("</", "<\\/")
    for key, value in {"__TITLE__": html.escape(exam["title"]), "__N__": str(exam["n"]), "__MIN__": str(exam["min"]),
                       "__PASS__": str(exam["pass"]), "__EXAM__": js(exam), "__DATA__": js(data)}.items():
        page = page.replace(key, value)
    open(os.path.join(ROOT, "quiz.html"), "w", encoding="utf-8").write(page)
    for d in data:
        print(f"{d['domain']:4} {len(d['questions']):3} questions {len(d['flashcards']):3} cards  {d['title']}")
    print(f"total {total} questions, {len(ids) - total} cards -> study/quiz.html")


if __name__ == "__main__":
    main()
