"""Task 1 probe runner: drives a real LiteLLM proxy through every ending and dumps hook records.

Usage: .venv/bin/python -m tests.probe.run_probe [--smoke] [--out probe.jsonl]
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
from collections import defaultdict
from pathlib import Path

from tests.e2e.harness import OTHER, Harness

PROBE_DIR = str(Path(__file__).resolve().parent)


async def smoke() -> None:
    async with Harness(callbacks=[]) as h:
        a = await h.request("messages", stream=True)
        b = await h.request("chat", stream=False)
        print("messages stream:", a["status"], a["backend"])
        print("chat non-stream:", b["status"], b["backend"])
        assert a["status"] == 200 and a["backend"], a
        assert b["status"] == 200 and b["backend"], b


async def probe(out: Path) -> None:
    out.unlink(missing_ok=True)
    env = {"PROBE_OUT": str(out)}
    scenarios: dict[str, str] = {}
    async with Harness(callbacks=["probe_logger.probe_instance"], env=env, timeout=3, extra_pythonpath=[PROBE_DIR]) as h:
        async def run(name: str, coro) -> None:
            await h.fresh_proxy()
            scenarios[name] = await coro

        async def req(ep, stream, tag, extra=""):
            r = await h.request(ep, stream=stream, tag=tag, extra_directives=extra)
            await asyncio.sleep(0.5)
            return f"status={r['status']} served={r['backend']} tried={h.backends_for(tag)}"

        async def disc(ep, tag):
            await h.disconnect_after_first_chunk(ep, tag=tag, sleep=4)
            await asyncio.sleep(6)
            return f"tried={h.backends_for(tag)}"

        def arm(n_cards: int) -> None:
            for i, (name, b) in enumerate(x for x in h.backends.items() if x[0].startswith("card-")):
                b.fail_next = 1 if i < n_cards else 0

        for ep in ("messages", "chat", "responses"):
            for stream in (True, False):
                kind = f"{ep}-{'stream' if stream else 'plain'}"
                await run(f"ok-{kind}", req(ep, stream, f"ok-{kind}"))
                await run(f"e500all-{kind}", req(ep, stream, f"e500all-{kind}", "[[status=500]]"))
                await h.fresh_proxy()
                arm(4)
                scenarios[f"retry-{kind}"] = await req(ep, stream, f"retry-{kind}")
                arm(0)
                await run(f"hang-{kind}", req(ep, stream, f"hang-{kind}", "[[hang]]"))
                if stream:
                    await run(f"disc-{kind}", disc(ep, f"disc-{kind}"))
        await h.fresh_proxy()
        r1 = await h.request("messages", session_id="probe-session-1", tag="pin-1")
        r2 = await h.request("messages", session_id="probe-session-1", tag="pin-2")
        scenarios["pin"] = f"{r1['backend']} then {r2['backend']}"
        r = await h.request("chat", model=OTHER, tag="other-1", stream=False)
        scenarios["other"] = f"status={r['status']} backend={r['backend']}"
        await asyncio.sleep(2)
        (out.parent / "proxy-probe.log").write_text(h.proxy_logs_text())
    print(json.dumps(scenarios, indent=1))
    summarize(out)


def summarize(out: Path) -> None:
    by_tag: dict[str, list[str]] = defaultdict(list)
    for line in out.read_text().splitlines():
        rec = json.loads(line)
        if rec["hook"] == "callback_order":
            print("callback order:", rec["order"])
            continue
        tag = rec.get("tag") or rec.get("messages_tag") or "?"
        ids = f"call={'Y' if rec.get('call_id') else ('lp' if rec.get('lp.call_id') else '-')}"
        dep = next(
            (k for k in ("model_info.id", "lp.model_info.id", "md.model_info.id", "lp.md.model_info.id", "slo.model_id") if rec.get(k)),
            "-",
        )
        by_tag[tag].append(f"{rec['hook']}({ids},dep={dep}{',' + rec['how'] if 'how' in rec else ''})")
    for tag, hooks in by_tag.items():
        print(f"{tag}: {' '.join(hooks)}")


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--smoke", action="store_true")
    p.add_argument("--out", default=os.path.abspath("probe-out/probe.jsonl"))
    args = p.parse_args()
    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    asyncio.run(smoke() if args.smoke else probe(out))


if __name__ == "__main__":
    main()
