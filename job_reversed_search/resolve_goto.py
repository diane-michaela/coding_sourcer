"""Replace Google redirect links (https://www.google.com/goto?url=...) in a bookmarklet CSV
with the real LinkedIn job URL.

Only needed when the URL column holds google.com/goto links. Some days Google shows the
real LinkedIn links and the bookmarklet exports them directly: then there is nothing to do.

Why: since December 2026, Google sometimes hides the LinkedIn link of each result behind an
encrypted google.com/goto link. A script running in the browser page cannot read where that
link leads (the browser blocks it, CORS). Outside the browser it can: Google answers the goto
link with a redirect (302) whose Location header is the LinkedIn URL. This script reads only
that header. It never opens LinkedIn, needs no login and no cookie.

The real URL matters for two things: the LinkedIn Job Scraper phantom only accepts
linkedin.com/jobs/view URLs, and duplicates are removed using the job ID at the end of that URL.

Usage (Python 3, nothing to install):
    python3 resolve_goto.py ~/Downloads/linkedin-jobs-FR-1796649925736.csv
    python3 resolve_goto.py file.csv --out file-resolved.csv --delay 2

Careful by design: one request at a time, a pause between two (2 s by default), stops at the
first Google block (429 or captcha page). Running it again on the output file resumes where
it stopped. Resolve links the same day you export them.
"""
import argparse
import csv
import random
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

UA = ("Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/131.0 Safari/537.36")


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


OPENER = urllib.request.build_opener(NoRedirect)


def resolve(url):
    """Return (final_url, status). final_url is empty when not resolved."""
    req = urllib.request.Request(url, headers={"User-Agent": UA})
    try:
        r = OPENER.open(req, timeout=20)
        return "", f"{r.status} without redirect"
    except urllib.error.HTTPError as e:
        loc = e.headers.get("Location", "") or ""
        if e.code in (301, 302, 303, 307, 308) and loc:
            if "/sorry/" in loc:
                return "", "blocked (Google captcha)"
            return loc, str(e.code)
        return "", f"error {e.code}"
    except Exception as e:  # network, timeout
        return "", f"error {type(e).__name__}"


def slug_parts(url):
    """Role and company read from the LinkedIn URL: /jobs/view/<role>-at-<company>-<id>."""
    path = urllib.parse.unquote(urllib.parse.urlparse(url).path)
    m = re.match(r"^/jobs/view/(.+)-at-(.+)-\d+/?$", path, re.I)
    if not m:
        return "", ""
    words = lambda s: " ".join(w.capitalize() for w in s.split("-") if w)
    return words(m.group(1)), words(m.group(2))


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("csv")
    p.add_argument("--out", help="default: <file>-resolved.csv")
    p.add_argument("--delay", type=float, default=2.0, help="seconds between two requests (default 2)")
    args = p.parse_args()

    src = Path(args.csv).expanduser()
    out = Path(args.out).expanduser() if args.out else src.with_name(src.stem + "-resolved.csv")
    base = out if out.exists() else src  # resume from the output file if it exists
    with open(base, encoding="utf-8", newline="") as f:
        reader = csv.DictReader(f)
        fields, rows = list(reader.fieldnames), list(reader)
    if "URL" not in fields:
        sys.exit("No URL column in " + str(base))

    todo = [r for r in rows if "google.com/goto" in r.get("URL", "")]
    print(f"{len(rows)} rows, {len(todo)} Google links to resolve ({args.delay} s pause)")
    if not todo:
        print("Nothing to do: the URL column already holds LinkedIn links.")
        return
    done = 0
    for i, row in enumerate(todo, 1):
        final, status = resolve(row["URL"])
        if not final:
            print(f"  {i}/{len(todo)} {status}: {row.get('Title', '')[:50]}")
            if "blocked" in status or status == "error 429":
                print("Google is blocking: stopped. Wait, then run the same command again to resume.")
                break
            continue
        row["URL"] = final.split("?")[0]
        if "linkedin.com/jobs/view" in row["URL"]:
            role, company = slug_parts(row["URL"])
            if not row.get("Company") and company:
                row["Company"] = company
            if not row.get("Role") and role:
                row["Role"] = role
        done += 1
        print(f"  {i}/{len(todo)} ok: {row['URL'][:90]}")
        if i < len(todo):
            time.sleep(args.delay + random.uniform(0, args.delay / 2))

    with open(out, "w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=fields, quoting=csv.QUOTE_ALL)
        w.writeheader()
        w.writerows(rows)
    left = sum("google.com/goto" in r.get("URL", "") for r in rows)
    print(f"{done} links resolved, {left} still Google links -> {out}")


if __name__ == "__main__":
    main()
