"""Collect whisp usage metrics and update USAGE_STATS.md. Run weekly via GitHub Actions."""

import csv, json, os, sys, urllib.request, urllib.error
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path

PACKAGE = "openforis-whisp"
OWNER, REPO = "forestdatapartnership", "whisp"
# Free public copy of the PyPI download logs (ClickPy, hosted by ClickHouse). Same rows as
# BigQuery's bigquery-public-data.pypi.file_downloads, with no account, key or query cost.
PYPI_LOGS_URL = "https://sql-clickhouse.clickhouse.com:8443/?user=demo"
MIRRORS = ("bandersnatch", "z3c.pypimirror", "Artifactory", "devpi")
MONTH_NAMES = [
    "Jan",
    "Feb",
    "Mar",
    "Apr",
    "May",
    "Jun",
    "Jul",
    "Aug",
    "Sep",
    "Oct",
    "Nov",
    "Dec",
]


def month_label(ym):
    """'2026-02' -> 'Feb 2026 (2026-02)'"""
    y, m = ym.split("-")
    return f"{MONTH_NAMES[int(m) - 1]} {y} ({ym})"


def month_end(ym):
    """'2026-02' -> '2026-02-28'"""
    y, m = int(ym[:4]), int(ym[5:])
    first_of_next = datetime(y + m // 12, m % 12 + 1, 1)
    return (first_of_next - timedelta(days=1)).strftime("%Y-%m-%d")


DIR = Path(__file__).resolve().parent
METRICS_CSV = DIR / "usage_metrics.csv"
TRAFFIC_CSV = DIR / "github_traffic.csv"
COUNTRY_CSV = DIR / "country_downloads.csv"
REPORT_MD = DIR.parent / "USAGE_STATS.md"


def get(url, data=None):
    headers = {"User-Agent": "whisp-metrics/1.0"}
    token = os.environ.get("GITHUB_TOKEN")
    # The token goes to GitHub only, never to the other services queried here
    if token and url.startswith("https://api.github.com/"):
        headers["Authorization"] = f"Bearer {token}"
    try:
        req = urllib.request.Request(url, data=data, headers=headers)
        with urllib.request.urlopen(req, timeout=60) as r:
            return json.loads(r.read())
    except Exception as e:
        print(f"  WARN: {url.split('?')[0]}: {e}", file=sys.stderr)
        return None


def warn(msg):
    """Print a warning. In GitHub Actions it also shows as an annotation on the run page."""
    if os.environ.get("GITHUB_ACTIONS"):
        print(f"::warning title=Usage metrics::{msg}")
    else:
        print(f"  WARN: {msg}", file=sys.stderr)


def read_csv(path):
    if not path.exists():
        return []
    with open(path, encoding="utf-8", newline="") as f:
        return list(csv.DictReader(f))


def write_csv(path, fields, rows):
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=fields, extrasaction="ignore")
        w.writeheader()
        w.writerows(rows)


def collect():
    now = datetime.now(timezone.utc)
    # Last month and this month are recounted on every run; earlier months stay as stored.
    # SINCE_MONTH (YYYY-MM, the workflow's manual input) recounts from further back.
    last_month = (now.replace(day=1) - timedelta(days=1)).strftime("%Y-%m")
    since = os.environ.get("SINCE_MONTH") or last_month
    # Stops here on a mistyped month
    since = datetime.strptime(since, "%Y-%m").strftime("%Y-%m")
    collect_pypi(since)
    collect_traffic(now.strftime("%Y-%m-%d"))


def collect_pypi(since):
    """Recount PyPI downloads per calendar month from `since` ('YYYY-MM') on, by OS and by country."""
    mirrors = ", ".join(f"'{m}'" for m in MIRRORS)
    # Rows with no installer name ('') are left out as well as the mirrors: the BigQuery query
    # used up to Feb 2026 dropped them too (NOT IN skips NULL), and the months must stay comparable
    query = f"""
        SELECT formatDateTime(date, '%Y-%m') AS month, system, country_code,
               count() AS downloads, max(date) AS last_day
        FROM pypi.pypi
        WHERE project = '{PACKAGE}' AND date >= '{since}-01'
          AND installer NOT IN ('', {mirrors})
        GROUP BY month, system, country_code
        FORMAT JSON
    """
    d = get(PYPI_LOGS_URL, data=query.encode())
    if not d or d.get("exception") or not d.get("data"):
        warn(
            "PyPI downloads not collected (no usable answer from the download logs service). "
            "The months already stored are kept and the next run recounts them."
        )
        return

    os_by_month = defaultdict(lambda: defaultdict(int))
    country_downloads = defaultdict(int)
    newest_day = ""
    for r in d["data"]:
        month, n = r["month"], int(r["downloads"])
        os_name = (
            r["system"] if r["system"] in ("Windows", "Darwin", "Linux") else "other"
        )
        os_by_month[month][os_name] += n
        if r["country_code"]:
            country_downloads[(month, r["country_code"])] += n
        newest_day = max(newest_day, r["last_day"])

    # One row per month, dated the month's last day (the current month: the newest day counted).
    # Only the months in the answer are replaced, so a short answer cannot wipe stored months.
    rows = [r for r in read_csv(METRICS_CSV) if r["date"][:7] not in os_by_month]
    for month in sorted(os_by_month):
        m = os_by_month[month]
        rows.append(
            {
                "date": min(month_end(month), newest_day),
                "Windows": m["Windows"],
                "Darwin": m["Darwin"],
                "Linux": m["Linux"],
                "other": m["other"],
                "total_all": sum(m.values()),
            }
        )
    rows.sort(key=lambda r: r["date"])
    write_csv(
        METRICS_CSV, ["date", "Windows", "Darwin", "Linux", "other", "total_all"], rows
    )

    rows = [r for r in read_csv(COUNTRY_CSV) if r["month"] not in os_by_month]
    for (month, country_code), n in country_downloads.items():
        rows.append({"month": month, "country_code": country_code, "downloads": n})
    rows.sort(key=lambda r: (r["month"], r["country_code"]))
    write_csv(COUNTRY_CSV, ["month", "country_code", "downloads"], rows)

    print(f"PyPI: recounted {', '.join(sorted(os_by_month))} (counted to {newest_day})")


def collect_traffic(today):
    """GitHub clones + views per day. The API only goes back 14 days, hence the weekly run."""
    rows = {(r["date"], r["kind"]): r for r in read_csv(TRAFFIC_CSV)}
    for kind in ("clones", "views"):
        d = get(f"https://api.github.com/repos/{OWNER}/{REPO}/traffic/{kind}")
        if not d or kind not in d:
            warn(
                f"GitHub {kind} not collected: add or renew the TRAFFIC_TOKEN repo secret. "
                "GitHub keeps 14 days only, so days that drop out of that window are lost."
            )
            continue
        # Days already stored are overwritten: the day of an earlier run was only part counted
        for entry in d[kind]:
            date = entry["timestamp"][:10]
            rows[(date, kind)] = {
                "date": date,
                "kind": kind,
                "count": entry["count"],
                "uniques": entry["uniques"],
            }
        # Totals for the whole 14-day window (unique users over it, which daily rows cannot give)
        rows[(today, f"{kind}_14d")] = {
            "date": today,
            "kind": f"{kind}_14d",
            "count": d["count"],
            "uniques": d["uniques"],
        }
        print(f"GitHub {kind}: {d['uniques']} unique over the last 14 days")
    if rows:
        write_csv(
            TRAFFIC_CSV,
            ["date", "kind", "count", "uniques"],
            [rows[k] for k in sorted(rows)],
        )


def generate_report():
    """Build USAGE_STATS.md from the accumulated CSVs."""
    # Aggregate clones by month from traffic CSV
    clones_monthly = {}
    for r in read_csv(TRAFFIC_CSV):
        if r["kind"] == "clones":
            month = r["date"][:7]
            clones_monthly[month] = clones_monthly.get(month, 0) + int(r["uniques"])

    # Pick latest metrics row per month
    by_month = {}
    for r in read_csv(METRICS_CSV):
        by_month[r["date"][:7]] = r

    # Months still running (their row is dated before the month's last day)
    unfinished = {mo for mo, r in by_month.items() if r["date"] != month_end(mo)}

    # Country data
    country_by_month = defaultdict(lambda: {"countries": set(), "total": 0})
    country_totals = defaultdict(int)
    for r in read_csv(COUNTRY_CSV):
        country_by_month[r["month"]]["countries"].add(r["country_code"])
        country_by_month[r["month"]]["total"] += int(r["downloads"])
        country_totals[r["country_code"]] += int(r["downloads"])

    # Version history from PyPI
    version_by_month = {}
    try:
        req = urllib.request.Request(
            f"https://pypi.org/pypi/{PACKAGE}/json",
            headers={"User-Agent": "whisp-metrics/1.0"},
        )
        with urllib.request.urlopen(req, timeout=30) as resp:
            pypi = json.loads(resp.read())
        all_versions = []
        for v, files in pypi["releases"].items():
            if files:
                all_versions.append((v, files[0]["upload_time"][:10]))
        all_versions.sort(key=lambda x: x[1])
        # Map each month to the latest version released that month
        for v, d in all_versions:
            month = d[:7]
            version_by_month[month] = v
    except Exception as e:
        print(f"  WARN: could not fetch version history: {e}", file=sys.stderr)

    all_months = sorted(
        set(by_month)
        | set(clones_monthly)
        | set(country_by_month)
        | set(version_by_month),
        reverse=True,
    )

    # GitHub stars (snapshot)
    stars = None
    d = get(f"https://api.github.com/repos/{OWNER}/{REPO}")
    if d:
        stars = d.get("stargazers_count")

    # --- Headline stats (latest finished month with actual data) ---
    latest_month = None
    headline_installs = headline_clones = None
    headline_linux = headline_countries = None
    for month in all_months:
        if month in unfinished:
            continue
        m = by_month.get(month, {})
        win = int(m.get("Windows") or 0)
        mac = int(m.get("Darwin") or 0)
        linux = int(m.get("Linux") or 0)
        if win or mac or month in clones_monthly:
            latest_month = month
            if win or mac:
                headline_installs = win + mac
            if month in clones_monthly:
                headline_clones = clones_monthly[month]
            if linux:
                headline_linux = linux
            cm = country_by_month.get(month)
            if cm:
                headline_countries = len(cm["countries"])
            break

    lines = [
        "# Whisp Usage Stats",
        "",
        "> Auto-updated weekly by [GitHub Actions](workflows/collect_usage_metrics.yml).",
        "",
    ]

    # Headline box
    if latest_month:
        lines.append(f"#### {month_label(latest_month)}")
        lines.append("")
        local_parts = []
        if headline_installs is not None:
            local_parts.append(f"Desktop installs: **{headline_installs}**")
        if headline_clones is not None:
            local_parts.append(f"GitHub clones: **{headline_clones}**")
        else:
            local_parts.append("GitHub clones: **—**")
        lines.append("**Local use** — " + " · ".join(local_parts))
        lines.append("")
        wider_parts = []
        if headline_linux is not None:
            wider_parts.append(f"Colab/Linux: **{headline_linux}**")
        if headline_countries is not None:
            wider_parts.append(f"Countries: **{headline_countries}**")
        if wider_parts:
            lines.append("**Wider use** — " + " · ".join(wider_parts))
            lines.append("")

    # --- Monthly table ---
    lines += [
        "### Monthly Breakdown",
        "",
        "| Month | PyPI: Desktop (Win+Mac) | PyPI: Colab/Linux | PyPI: Other/Unknown | PyPI: Countries | GitHub: Clones | GitHub: Stars | Release |",
        "|-------|------------------------:|------------------:|--------------------:|----------------:|---------------:|--------------:|---------|",
    ]
    for month in all_months:
        m = by_month.get(month, {})
        win = int(m.get("Windows") or 0)
        mac = int(m.get("Darwin") or 0)
        linux = int(m.get("Linux") or 0)
        other = int(m.get("other") or 0)
        active = str(win + mac) if (win or mac) else "—"
        colab = str(linux) if linux else "—"
        other_str = str(other) if other else "—"
        cm = country_by_month.get(month)
        countries = str(len(cm["countries"])) if cm else "—"
        clones = str(clones_monthly[month]) if month in clones_monthly else "—"
        version = version_by_month.get(month, "")
        stars_str = str(stars) if (stars is not None and month == all_months[0]) else ""
        label = month
        if month in unfinished:
            day = m["date"]
            label = f"{month} (to {int(day[8:])} {MONTH_NAMES[int(day[5:7]) - 1]})"
        lines.append(
            f"| {label} | {active} | {colab} | {other_str} | {countries} | {clones} | {stars_str} | {version} |"
        )

    # Top countries — latest finished month with data + all time
    if country_totals:
        latest_country_month = None
        for month in all_months:
            if month in country_by_month and month not in unfinished:
                latest_country_month = month
                break

        if latest_country_month:
            # Read per-country data for that month
            month_country_totals = defaultdict(int)
            for r in read_csv(COUNTRY_CSV):
                if r["month"] == latest_country_month:
                    month_country_totals[r["country_code"]] += int(r["downloads"])
            if month_country_totals:
                top_month = sorted(month_country_totals.items(), key=lambda x: -x[1])[
                    :10
                ]
                lines += [
                    "",
                    f"### Top Countries — {month_label(latest_country_month)}",
                    "",
                    "| Country | Downloads |",
                    "|---------|----------:|",
                ]
                for cc, dl in top_month:
                    lines.append(f"| {cc} | {dl:,} |")

        top = sorted(country_totals.items(), key=lambda x: -x[1])[:15]
        lines += [
            "",
            "### Top Countries — All Time",
            "",
            "| Country | Downloads |",
            "|---------|----------:|",
        ]
        for cc, dl in top:
            lines.append(f"| {cc} | {dl:,} |")

    lines += [
        "",
        "---",
        "",
        "**PyPI columns** = pip install downloads per calendar month, counted from the public PyPI download logs "
        "(via [ClickPy](https://clickpy.clickhouse.com), excl. mirrors). "
        "Desktop = Windows + macOS installs. "
        "Colab/Linux = Linux installs (mostly Colab/SEPAL notebooks). "
        "Other/Unknown = OS not reported (bots, dependency resolvers, browser downloads). "
        "Countries = unique countries downloading. "
        "A month marked “to” a date is still running.",
        "",
        "**GitHub columns** = data from GitHub Traffic API. "
        "Clones = unique users who cloned the repo each day, added up over the month "
        "(someone cloning on two days counts twice). "
        "Stars = current total (snapshot, shown on latest month only).",
        "",
    ]

    REPORT_MD.write_text("\n".join(lines), encoding="utf-8")
    print(f"Report: {REPORT_MD}")


if __name__ == "__main__":
    collect()
    generate_report()
