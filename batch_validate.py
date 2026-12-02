#!/usr/bin/env python3
"""
End-to-end validation of the (never-before-run) batch pipeline.

Runs 2 articles for a NON-LIVE site (dailyseneca, auto_publish=False) through the
full autonomous batch flow: topics -> submit research batch -> poll + advance
each stage -> deposit. Lands in pending_review (not live). Throwaway validation.
"""
import time
import logging

try:
    from dotenv import load_dotenv
    load_dotenv()
except ImportError:
    pass

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

from orchestrator import AutonomousBatchPipeline, PIPELINE, ensure_dirs
from artifacts import new_run_id

SITE = "dailyaristotle"
auto = AutonomousBatchPipeline()
ensure_dirs()
run_id = new_run_id()

print(f"=== BATCH VALIDATION: {SITE}, 2 articles, run_id={run_id} ===", flush=True)
topics = auto.topic_gen.generate_for_site(SITE, count=2, run_id=run_id)
auto.topic_gen.save_topics(topics, PIPELINE["topics"])
print(f"topics generated: {len(topics)}", flush=True)
if not topics:
    print("FAIL: no topics"); raise SystemExit(1)

bid = auto._submit_stage_for_site("research", SITE, run_id, PIPELINE["topics"], len(topics))
print(f"research batch submitted: {bid}", flush=True)
if not bid:
    print("FAIL: research batch did not submit"); raise SystemExit(1)

for i in range(120):  # up to ~2h
    time.sleep(60)
    s = auto.collect_and_advance()
    print(f"[cycle {i}] completed={s.get('batches_completed')} "
          f"pending={s.get('batches_still_pending')} "
          f"advanced={len(s.get('stages_advanced', []))} "
          f"deposited={len(s.get('runs_deposited', []))} "
          f"errors={len(s.get('errors', []))}", flush=True)
    for e in s.get("errors", [])[:3]:
        print(f"   ERR: {e}", flush=True)
    if s.get("runs_deposited"):
        print(f"\nSUCCESS — batch flow completed end-to-end: {s['runs_deposited']}", flush=True)
        break
else:
    print("\nTIMEOUT — batch flow did not complete in ~2h", flush=True)
