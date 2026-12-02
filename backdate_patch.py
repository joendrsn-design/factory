#!/usr/bin/env python3
"""
Backdate published articles so a bulk backfill reads as organic daily history
instead of a single-day dump.

For each site, takes its PUBLISHED articles (oldest-created first) and spreads
their publish_date evenly across a trailing window ending today. Patches
publish_date, day_of_year, and published_at. Dry-run by default.

Usage:
    python backdate_patch.py                 # dry-run, default sites, 60-day window
    python backdate_patch.py --apply
    python backdate_patch.py --apply --days 60 --sites dailymarcus.com,dailymasterpiece.com,dailylatin.org
"""
import argparse
from datetime import datetime, timezone, timedelta

try:
    from dotenv import load_dotenv
    load_dotenv()
except ImportError:
    pass

from p4_gates import get_supabase_client

DEFAULT_SITES = ["dailymarcus.com", "dailymasterpiece.com", "dailylatin.org"]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--apply", action="store_true", help="Actually patch (default: dry-run)")
    ap.add_argument("--days", type=int, default=60, help="Trailing window in days")
    ap.add_argument("--sites", default=",".join(DEFAULT_SITES))
    args = ap.parse_args()

    db = get_supabase_client()
    sites = [s.strip() for s in args.sites.split(",") if s.strip()]
    today = datetime.now(timezone.utc).replace(hour=9, minute=0, second=0, microsecond=0)

    # Map domain -> site id
    srows = db.table("sites").select("id,domain").in_("domain", sites).execute().data
    dom_to_id = {r["domain"]: r["id"] for r in srows}

    grand = 0
    for dom in sites:
        sid = dom_to_id.get(dom)
        if not sid:
            print(f"[{dom}] site not found — skipping")
            continue
        arts = (db.table("content")
                .select("id,slug,created_at,publish_date")
                .eq("site_id", sid).eq("status", "published")
                .order("created_at", desc=False).execute().data)
        n = len(arts)
        if n == 0:
            print(f"[{dom}] no published articles")
            continue
        # Even spread: oldest-created -> (today - window), newest-created -> today.
        step = args.days / max(1, n - 1) if n > 1 else 0
        print(f"\n[{dom}] {n} published articles -> spread across last {args.days} days")
        for i, a in enumerate(arts):
            d = today - timedelta(days=args.days - i * step)
            patch = {
                "publish_date": d.strftime("%Y-%m-%d"),
                "day_of_year": d.timetuple().tm_yday,
                "published_at": d.isoformat(),
            }
            if args.apply:
                db.table("content").update(patch).eq("id", a["id"]).execute()
            if i < 2 or i == n - 1:
                print(f"   {a['slug'][:42]:44} -> {patch['publish_date']}")
            elif i == 2:
                print("   ...")
            grand += 1

    mode = "APPLIED" if args.apply else "DRY-RUN (use --apply to write)"
    print(f"\n{mode}: {grand} articles across {len(sites)} sites")


if __name__ == "__main__":
    main()
