#!/usr/bin/env python3
"""Sends every question in eval/questions.json to POST /query and writes eval/results.md.

Uses only the Python standard library. Start the app and ingest the repository first, then run:
    python3 eval/run_eval.py                 # default http://localhost:8080
    python3 eval/run_eval.py --base-url http://localhost:8080 --top-k 5

The scoring columns (Correct 0-2, Cites support it, Gold source retrieved) are left empty: fill them in by
reading each answer against the expected answer in questions.json.
"""
import argparse
import json
import pathlib
import time
import urllib.error
import urllib.request

HERE = pathlib.Path(__file__).resolve().parent


def ask(base_url, repo, question, top_k):
    body = json.dumps({"repo": repo, "question": question, "topK": top_k}).encode()
    req = urllib.request.Request(base_url + "/query", data=body, headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=200) as res:
            return json.loads(res.read())
    except urllib.error.HTTPError as e:  # 503 carries a QueryResult with ok=false
        return json.loads(e.read() or b"{}")


def cell(text, limit=None):
    text = " ".join(str(text or "").split()).replace("|", "\\|")
    return text if limit is None or len(text) <= limit else text[:limit] + "..."


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--base-url", default="http://localhost:8080")
    p.add_argument("--top-k", type=int, default=5)
    p.add_argument("--questions", default=str(HERE / "questions.json"))
    args = p.parse_args()

    spec = json.loads(pathlib.Path(args.questions).read_text())
    rows, raw = [], []
    for q in spec["questions"]:
        result = ask(args.base_url, spec["repo"], q["question"], args.top_k)
        raw.append({"id": q["id"], "result": result})
        sources = ", ".join(f"[{s['n']}] {s['path']} ({s['score']:.2f})" if s.get("score") is not None
                            else f"[{s['n']}] {s['path']}" for s in result.get("sources", []))
        answer = result.get("answer") if result.get("ok") else "ERROR: " + str(result.get("error"))
        rows.append(f"| {q['id']} | {cell(q['question'])} | {cell(answer, 400)} | {cell(sources)} | "
                    f"{result.get('tookMs', '')} | | | |")
        print(f"{q['id']}: ok={result.get('ok')} {result.get('tookMs')} ms")
        time.sleep(0.2)

    header = ("| ID | Question | Answer | Sources (path, score) | Latency ms | Gold source retrieved (y/n) "
              "| Correct (0-2) | Cites support it (y/n) |\n|---|---|---|---|---|---|---|---|")
    out = HERE / "results.md"
    out.write_text(f"# Evaluation results for {spec['repo']}\n\nRun at {time.strftime('%Y-%m-%d %H:%M')}, "
                   f"top-k {args.top_k}.\n\n{header}\n" + "\n".join(rows) + "\n")
    (HERE / "results.json").write_text(json.dumps(raw, indent=2))
    print(f"Wrote {out}")


if __name__ == "__main__":
    main()
