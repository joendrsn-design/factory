#!/usr/bin/env python3
"""
One-off cost measurement harness.

Monkeypatches anthropic Messages.create to tally REAL token usage across a full
single-article pipeline run, then prints an actual-cost breakdown using current
per-model pricing. Throwaway tool — safe to delete after we have the number.
"""
try:
    from dotenv import load_dotenv
    load_dotenv()
except ImportError:
    pass

import sys
from collections import defaultdict

import anthropic
from anthropic.resources.messages import Messages

# Current per-model pricing, $ per 1M tokens (input, output).
# sonnet-4-6 / opus-4-8 from the authoritative Claude API catalog.
# haiku-5-5 is post-cutoff; using models_config's figure, flagged as unverified.
PRICING = {
    "claude-sonnet-4-6": {"in": 3.00, "out": 15.00},
    "claude-opus-4-8":   {"in": 5.00, "out": 25.00},
    "claude-haiku-5-5":  {"in": 0.10, "out": 0.50},  # unverified
}
CACHE_READ_MULT = 0.1    # cache reads ~0.1x input price
CACHE_WRITE_MULT = 1.25  # 5-min cache writes ~1.25x input price

calls = []  # one dict per API call

_orig_create = Messages.create


def _patched_create(self, *args, **kwargs):
    resp = _orig_create(self, *args, **kwargs)
    try:
        u = resp.usage
        calls.append({
            "model": getattr(resp, "model", kwargs.get("model", "?")),
            "in": u.input_tokens,
            "out": u.output_tokens,
            "cache_read": getattr(u, "cache_read_input_tokens", 0) or 0,
            "cache_write": getattr(u, "cache_creation_input_tokens", 0) or 0,
        })
    except Exception as e:  # never let measurement break the run
        calls.append({"model": "UNKNOWN", "error": str(e)})
    return resp


Messages.create = _patched_create


def price(model, field):
    for k, v in PRICING.items():
        if k in (model or ""):
            return v[field]
    return None


def main():
    from orchestrator import RealtimePipeline

    site = sys.argv[1] if len(sys.argv) > 1 else "dailymarcus"
    atype = sys.argv[2] if len(sys.argv) > 2 else "reflection"

    print(f"\n=== MEASURING: {site} / {atype} / 1 article ===\n", flush=True)
    pipeline = RealtimePipeline()
    summary = pipeline.run_site(site, count=1, article_type=atype)

    # ── Tally ──
    by_model = defaultdict(lambda: {"calls": 0, "in": 0, "out": 0, "cache_read": 0, "cache_write": 0})
    for c in calls:
        if "error" in c:
            continue
        m = by_model[c["model"]]
        m["calls"] += 1
        for f in ("in", "out", "cache_read", "cache_write"):
            m[f] += c.get(f, 0)

    print("\n\n" + "=" * 68)
    print("REAL TOKEN USAGE & COST")
    print("=" * 68)
    total_cost = 0.0
    for model, m in sorted(by_model.items()):
        pin, pout = price(model, "in"), price(model, "out")
        if pin is None:
            print(f"\n{model}: {m['calls']} calls, {m['in']} in / {m['out']} out  (NO PRICE — skipped)")
            continue
        c_in = (m["in"] / 1e6) * pin
        c_out = (m["out"] / 1e6) * pout
        c_cread = (m["cache_read"] / 1e6) * pin * CACHE_READ_MULT
        c_cwrite = (m["cache_write"] / 1e6) * pin * CACHE_WRITE_MULT
        sub = c_in + c_out + c_cread + c_cwrite
        total_cost += sub
        print(f"\n{model}  ({m['calls']} calls)")
        print(f"  input        {m['in']:>8} tok  ${c_in:.4f}")
        print(f"  output       {m['out']:>8} tok  ${c_out:.4f}")
        if m["cache_read"]:
            print(f"  cache read   {m['cache_read']:>8} tok  ${c_cread:.4f}")
        if m["cache_write"]:
            print(f"  cache write  {m['cache_write']:>8} tok  ${c_cwrite:.4f}")
        print(f"  subtotal                   ${sub:.4f}")

    print("\n" + "-" * 68)
    print(f"TOTAL REAL COST (this 1 article):   ${total_cost:.4f}")
    print(f"Total API calls:                    {len([c for c in calls if 'error' not in c])}")
    print("-" * 68)
    print("\nPipeline summary:")
    print(f"  written={summary.get('written')} qa_passed={summary.get('qa_passed')} "
          f"qa_rewrite={summary.get('qa_rewrite')} qa_killed={summary.get('qa_killed')} "
          f"deposited={summary.get('deposited')}")
    print(f"  factory's own estimate: {summary.get('cost_cents')}¢  (${summary.get('cost_cents',0)/100:.2f})")
    if summary.get("errors"):
        print(f"  ERRORS: {len(summary['errors'])}")
        for e in summary["errors"][:5]:
            print(f"    - {e.get('topic','?')}: {str(e.get('error',''))[:120]}")

    # Backlog projections at this per-article cost
    print("\n" + "=" * 68)
    print("BACKLOG PROJECTION (at this article's real cost)")
    print("=" * 68)
    for n, label in [(14, "Marcus 14-day"), (180, "Wave-1 60-day (3 sites)")]:
        full = total_cost * n
        print(f"  {label:26} {n:>3} articles:  ${full:.2f} full  /  ${full*0.5:.2f} batched")


if __name__ == "__main__":
    main()
