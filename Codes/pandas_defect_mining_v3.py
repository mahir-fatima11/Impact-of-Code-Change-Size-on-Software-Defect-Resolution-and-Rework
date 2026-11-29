#!/usr/bin/env python3
"""
Stages 1-4 pipeline: code change size vs. defect resolution time and rework.

Stage 1  Data collection   : GitHub API (bug-labelled closed issues + the commit that closed them)
                             and a local clone of the repo (PyDriller / git).
Stage 2  Bug identification: developer "Bug" labels -> fixing commit -> SZZ (PyDriller) -> bug-inducing
                             commits, then noise filters (tangled, huge, trivial).
Stage 3  Size metrics      : lines added/deleted, files, hunks of each bug-inducing commit.
Stage 4  Outcomes          : resolution time (commit-based and issue-based) and rework within
                             14 and 50 days (line-level and file-level).

Setup:
    pip install pydriller requests
    export GITHUB_TOKEN=ghp_xxx        # strongly recommended (5,000 requests/hour instead of 60)

Run:
    python pandas_defect_mining.py --repo pandas-dev/pandas --clone-dir ./pandas --out-dir ./out
    python pandas_defect_mining.py --max-fixes 50        # quick test run first

Everything expensive is cached in --out-dir, so you can stop and re-run safely.

Outputs (in --out-dir):
    issues.jsonl       raw bug issues + closing commit (Stage 1)
    szz_cache.json     SZZ results per commit (used for both bug-inducing and rework detection)
    pairs.csv          final dataset: one row per (bug-inducing commit, bug-fix commit) pair
    filter_stats.json  how many fixes/commits each filter removed (for your data-cleaning table)
"""
import argparse
import ast
import bisect
import csv
import json
import os
import re
import subprocess
import sys
import time
import warnings
from collections import Counter, defaultdict
from datetime import datetime, timezone
from pathlib import Path

import requests
from pydriller import Git
from pydriller.domain.commit import ModificationType

warnings.filterwarnings("ignore", category=SyntaxWarning)  # pandas source has odd regex escapes

API = "https://api.github.com"
CODE_EXT = (".py", ".pyx", ".pxd", ".pxi", ".pxi.in", ".c", ".h")
EXCLUDE_TESTS = False  # set from --exclude-tests


def log(*a):
    print(time.strftime("%H:%M:%S"), *a, file=sys.stderr, flush=True)


def iso_to_ts(s):
    return int(datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp())


def ts_to_iso(ts):
    return datetime.fromtimestamp(ts, tz=timezone.utc).isoformat()


def path_of(m):
    return m.new_path or m.old_path or ""


def is_code(path):
    if not path.endswith(CODE_EXT):
        return False
    if EXCLUDE_TESTS and ("/tests/" in path or os.path.basename(path).startswith("test_")):
        return False
    return True


# --------------------------------------------------------------------------- #
# Stage 1: GitHub API
# --------------------------------------------------------------------------- #
class GitHub:
    def __init__(self, token):
        self.s = requests.Session()
        self.s.headers.update({"Accept": "application/vnd.github+json",
                               "X-GitHub-Api-Version": "2022-11-28"})
        if token:
            self.s.headers["Authorization"] = f"Bearer {token}"

    def get(self, url, params=None):
        while True:
            r = self.s.get(url, params=params, timeout=60)
            if r.status_code in (403, 429):
                if r.headers.get("Retry-After"):
                    time.sleep(int(r.headers["Retry-After"]) + 1)
                    continue
                if r.headers.get("X-RateLimit-Remaining") == "0":
                    reset = int(r.headers.get("X-RateLimit-Reset", time.time() + 60))
                    wait = max(reset - time.time(), 0) + 5
                    log(f"rate limit hit, sleeping {wait:.0f}s")
                    time.sleep(wait)
                    continue
            if r.status_code in (502, 503, 504):
                time.sleep(5)
                continue
            r.raise_for_status()
            return r

    def graphql(self, query, variables):
        while True:
            r = self.s.post(f"{API}/graphql", json={"query": query, "variables": variables}, timeout=120)
            if r.status_code in (502, 503, 504):
                time.sleep(10)
                continue
            if r.status_code in (403, 429):
                log("graphql rate limited, sleeping 120s")
                time.sleep(120)
                continue
            r.raise_for_status()
            data = r.json()
            if data.get("errors") and not data.get("data"):
                if any(e.get("type") == "RATE_LIMITED" for e in data["errors"]):
                    log("graphql rate limited, sleeping 120s")
                    time.sleep(120)
                    continue
                raise RuntimeError(data["errors"])
            return data["data"]

    def paginate(self, url, params=None):
        r = self.get(url, params)
        while True:
            yield from r.json()
            nxt = r.links.get("next")
            if not nxt:
                break
            r = self.get(nxt["url"])


def fetch_bug_issues(gh, repo, labels, since_ts, until_ts, out_path):
    """Closed issues carrying the bug label, plus the commit that closed each one.
    The 'closed' timeline event holds commit_id when a commit / merged PR closed the issue."""
    done = {}
    if out_path.exists():
        with open(out_path) as f:
            for line in f:
                rec = json.loads(line)
                done[rec["number"]] = rec
        log(f"resuming: {len(done)} issues already fetched")

    params = {"state": "closed", "labels": ",".join(labels), "per_page": 100,
              "sort": "created", "direction": "asc"}
    with open(out_path, "a") as out:
        for it in gh.paginate(f"{API}/repos/{repo}/issues", params):
            if "pull_request" in it or it["number"] in done:
                continue
            closed_ts = iso_to_ts(it["closed_at"])
            if (since_ts and closed_ts < since_ts) or (until_ts and closed_ts > until_ts):
                continue
            commit_id = None
            for ev in gh.paginate(f"{API}/repos/{repo}/issues/{it['number']}/timeline",
                                  {"per_page": 100}):
                if ev.get("event") == "closed" and ev.get("commit_id"):
                    commit_id = ev["commit_id"]  # keep the last closing commit
            rec = {"number": it["number"], "title": it["title"],
                   "created_at": it["created_at"], "closed_at": it["closed_at"],
                   "labels": [l["name"] for l in it["labels"]], "closing_commit": commit_id}
            out.write(json.dumps(rec) + "\n")
            out.flush()
            done[rec["number"]] = rec
            if len(done) % 100 == 0:
                log(f"{len(done)} issues fetched")
    return list(done.values())


GQL = """
query($owner:String!,$name:String!,$cursor:String){
  repository(owner:$owner,name:$name){
    pullRequests(first:50,states:MERGED,orderBy:{field:CREATED_AT,direction:ASC},after:$cursor){
      pageInfo{hasNextPage endCursor}
      nodes{
        number mergedAt
        mergeCommit{oid}
        closingIssuesReferences(first:10){
          nodes{number title createdAt closedAt labels(first:30){nodes{name}}}
        }
      }
    }
  }
}"""


def fetch_issues_via_prs(gh, repo, labels, out_path):
    """Merged PRs -> issues they close (closingIssuesReferences) -> keep issues carrying the bug label.
    Far more complete than the issue-timeline 'closed' event, which is empty for most PR-closed issues.
    Resumable: progress cursor is stored next to the output file."""
    owner, name = repo.split("/")
    cur_path = Path(str(out_path) + ".cursor")
    state = cur_path.read_text().strip() if cur_path.exists() else ""
    if state != "DONE":
        cursor, n_pr = (state or None), 0
        with open(out_path, "a") as out:
            while True:
                data = gh.graphql(GQL, {"owner": owner, "name": name, "cursor": cursor})
                prs = data["repository"]["pullRequests"]
                for pr in prs["nodes"]:
                    if not pr["mergeCommit"]:
                        continue
                    for iss in pr["closingIssuesReferences"]["nodes"]:
                        names = {l["name"] for l in iss["labels"]["nodes"]}
                        if not iss["closedAt"] or not all(l in names for l in labels):
                            continue
                        out.write(json.dumps({
                            "number": iss["number"], "title": iss["title"],
                            "created_at": iss["createdAt"], "closed_at": iss["closedAt"],
                            "labels": sorted(names), "closing_commit": pr["mergeCommit"]["oid"],
                            "pr_number": pr["number"], "merged_at": pr["mergedAt"]}) + "\n")
                out.flush()
                n_pr += len(prs["nodes"])
                if n_pr % 500 < 50:
                    log(f"{n_pr} merged PRs scanned")
                if not prs["pageInfo"]["hasNextPage"]:
                    cur_path.write_text("DONE")
                    break
                cursor = prs["pageInfo"]["endCursor"]
                cur_path.write_text(cursor)
    best = {}  # one record per issue; if several PRs closed it, keep the latest merged
    with open(out_path) as f:
        for line in f:
            rec = json.loads(line)
            if rec["number"] not in best or rec["merged_at"] > best[rec["number"]]["merged_at"]:
                best[rec["number"]] = rec
    return list(best.values())


# --------------------------------------------------------------------------- #
# Local repo helpers
# --------------------------------------------------------------------------- #
def ensure_clone(repo, clone_dir):
    if not Path(clone_dir, ".git").exists():
        log(f"cloning {repo} (full history, this takes a while)")
        subprocess.run(["git", "clone", f"https://github.com/{repo}.git", str(clone_dir)], check=True)


def build_index(repo_path):
    """One fast pass over history: hash -> (committer_ts, author_email, set(files)).
    Merge commits are excluded (pandas squash-merges, so real changes are non-merge commits)."""
    out = subprocess.run(
        ["git", "-C", str(repo_path), "log", "--no-merges", "--format=@%H|%ct|%ae", "--name-only"],
        capture_output=True, text=True, encoding="utf-8", errors="replace", check=True).stdout
    hdr = re.compile(r"^@([0-9a-f]{40})\|(\d+)\|(.*)$")
    idx, cur = {}, None
    for line in out.splitlines():
        m = hdr.match(line)
        if m:
            cur = m.group(1)
            idx[cur] = (int(m.group(2)), m.group(3), set())
        elif line.strip() and cur:
            idx[cur][2].add(line.strip())
    return idx


# --------------------------------------------------------------------------- #
# Stage 2: SZZ + noise filters
# --------------------------------------------------------------------------- #
class SZZ:
    """Wraps PyDriller's SZZ. inducers(h) = commits that last modified the lines commit h changed.
    Used twice: fix -> bug-inducing commits, and (reversed) later commit -> was it reworking the fix."""

    def __init__(self, git, cache_path):
        self.git, self.path = git, Path(cache_path)
        self.cache = json.loads(self.path.read_text()) if self.path.exists() else {}
        self.dirty = 0

    def inducers(self, h):
        if h in self.cache:
            return self.cache[h]
        commit = self.git.get_commit(h)
        found = set()
        for m in commit.modified_files:
            if (not is_code(path_of(m)) or m.change_type == ModificationType.ADD
                    or not m.deleted_lines):  # pure additions have no old lines to blame
                continue
            try:
                res = self.git.get_commits_last_modified_lines(commit, m)
            except Exception:
                continue
            for s in res.values():
                found |= set(s)
        found.discard(h)
        self.cache[h] = sorted(found)
        self.dirty += 1
        if self.dirty >= 100:
            self.flush()
        return self.cache[h]

    def flush(self):
        self.path.write_text(json.dumps(self.cache))
        self.dirty = 0


def is_trivial_modification(m):
    """Formatting- or comment-only change. .py files: compare ASTs. Other files: compare lines
    after dropping blank/comment lines and whitespace. (Docstring edits count as real changes.)"""
    before, after = m.source_code_before, m.source_code
    if before is None or after is None:
        return False
    if m.filename.endswith(".py"):
        try:
            return ast.dump(ast.parse(before)) == ast.dump(ast.parse(after))
        except SyntaxError:
            pass
    norm = lambda s: [re.sub(r"\s+", "", l) for l in s.splitlines()
                      if l.strip() and not l.strip().startswith(("#", "//", "/*", "*"))]
    return norm(before) == norm(after)


def is_trivial_commit(commit):
    code_mods = [m for m in commit.modified_files if is_code(path_of(m))]
    return (not code_mods) or all(is_trivial_modification(m) for m in code_mods)


# --------------------------------------------------------------------------- #
# Stage 3: size metrics
# --------------------------------------------------------------------------- #
def size_metrics(commit):
    """LOC added/deleted, files, hunks over all files, plus the same over code files only."""
    tot = Counter()
    code = Counter()
    for m in commit.modified_files:
        hunks = len(re.findall(r"^@@", m.diff, flags=re.M)) if m.diff else 0
        targets = [tot] + ([code] if is_code(path_of(m)) else [])
        for d in targets:
            d["added"] += m.added_lines
            d["deleted"] += m.deleted_lines
            d["files"] += 1
            d["hunks"] += hunks
    return tot, code


# --------------------------------------------------------------------------- #
# Stage 4: rework
# --------------------------------------------------------------------------- #
def compute_rework(fix_hash, fix_ts, fix_files, idx, times, order, szz, max_files, window_days, bugfix_set):
    """Scan commits landing after the fix within the window that touch a file the fix changed.
    File-level rework : a later commit merely touched the same file (very loose, for reference only).
    Line-level rework : a later commit modified lines whose last modifier was the fix (via SZZ).
    Bug-fix rework    : like line-level, but the later commit is itself a bug fix (it closed a Bug issue).
                        This is the closest match to "a fix to the fix".
    Returns (days_to_first_file, days_to_first_line, days_to_first_bugfix); None if none in window."""
    lo = bisect.bisect_right(times, fix_ts)
    hi = bisect.bisect_right(times, fix_ts + window_days * 86400)
    first_file = first_line = first_bf = None
    for i in range(lo, hi):
        h = order[i]
        ts, _, files = idx[h]
        if h == fix_hash or not (files & fix_files) or len(files) > max_files:
            continue
        d = (ts - fix_ts) / 86400
        if first_file is None:
            first_file = d
        is_bf = h in bugfix_set
        if first_line is not None and not is_bf:
            continue  # line-level already known; only bug-fix commits can still change the answer
        if fix_hash in szz.inducers(h):
            if first_line is None:
                first_line = d
            if is_bf:
                first_bf = d
                break
    return first_file, first_line, first_bf


# --------------------------------------------------------------------------- #
# Main
# --------------------------------------------------------------------------- #
def main():
    global EXCLUDE_TESTS
    ap = argparse.ArgumentParser()
    ap.add_argument("--repo", default="pandas-dev/pandas")
    ap.add_argument("--clone-dir", default="./pandas")
    ap.add_argument("--out-dir", default="./out")
    ap.add_argument("--labels", default="Bug", help="comma-separated; issues must carry ALL of them")
    ap.add_argument("--since", help="only issues closed on/after YYYY-MM-DD")
    ap.add_argument("--until", help="only issues closed on/before YYYY-MM-DD")
    ap.add_argument("--max-fixes", type=int, help="stop after N fixes (for testing)")
    ap.add_argument("--max-inducing", type=int, default=10, help="drop fixes linked to more inducing commits")
    ap.add_argument("--max-lines", type=int, default=1000)
    ap.add_argument("--max-files", type=int, default=100)
    ap.add_argument("--short-window", type=int, default=14)
    ap.add_argument("--long-window", type=int, default=50)
    ap.add_argument("--output-name", default="pairs.csv", help="e.g. pairs_2021.csv when running year chunks")
    ap.add_argument("--exclude-tests", action="store_true", help="ignore test files when counting code files")
    args = ap.parse_args()
    EXCLUDE_TESTS = args.exclude_tests

    out_dir = Path(args.out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    stats = Counter()

    # ---- Stage 1 ----
    gh = GitHub(os.environ.get("GITHUB_TOKEN"))
    since = iso_to_ts(args.since + "T00:00:00Z") if args.since else None
    until = iso_to_ts(args.until + "T23:59:59Z") if args.until else None
    all_issues = fetch_issues_via_prs(gh, args.repo, args.labels.split(","), out_dir / "issues_gql.jsonl")
    bugfix_set = {i["closing_commit"] for i in all_issues if i["closing_commit"]}  # every bug-fix commit
    issues = all_issues
    issues = [i for i in issues if (not since or iso_to_ts(i["closed_at"]) >= since)
              and (not until or iso_to_ts(i["closed_at"]) <= until)]
    stats["bug_issues_closed"] = len(issues)

    ensure_clone(args.repo, args.clone_dir)
    git = Git(str(args.clone_dir))
    log("indexing commit history")
    idx = build_index(args.clone_dir)
    order = sorted(idx, key=lambda h: idx[h][0])
    times = [idx[h][0] for h in order]
    end_ts = times[-1]
    author_ts = defaultdict(list)
    for h in order:
        author_ts[idx[h][1]].append(idx[h][0])

    # group issues by the commit that fixed them
    fixes = defaultdict(list)
    for it in issues:
        if it["closing_commit"]:
            fixes[it["closing_commit"]].append(it)
        else:
            stats["issues_without_closing_commit"] += 1

    szz = SZZ(git, out_dir / "szz_cache.json")
    rows = []
    for n, (fix_hash, its) in enumerate(fixes.items(), 1):
        if args.max_fixes and n > args.max_fixes:
            break
        if n % 50 == 0:
            log(f"fix {n}/{len(fixes)}, pairs so far: {len(rows)}")
        try:
            if fix_hash not in idx:
                try:
                    stats["fix_is_merge_commit" if git.get_commit(fix_hash).merge
                          else "fix_not_on_head_history"] += 1
                except Exception:
                    stats["fix_not_in_clone"] += 1
                continue
            fix = git.get_commit(fix_hash)
            if fix.lines > args.max_lines or fix.files > args.max_files:
                stats["fix_too_large"] += 1
                continue
            if is_trivial_commit(fix):
                stats["fix_trivial_or_no_code"] += 1
                continue
            fix_ts = idx[fix_hash][0]
            inducers = [h for h in szz.inducers(fix_hash) if h in idx and idx[h][0] < fix_ts]
            if not inducers:
                stats["fix_no_inducing_commit_found"] += 1
                continue
            if len(inducers) > args.max_inducing:
                stats["fix_tangled_too_many_inducing"] += 1
                continue

            fix_mods = list(fix.modified_files)
            fix_files_all = [path_of(m) for m in fix_mods]
            fix_files_code = {p for p in fix_files_all if is_code(p)}
            fix_added = sum(m.added_lines for m in fix_mods)
            fix_deleted = sum(m.deleted_lines for m in fix_mods)

            # Stage 4 (RQ2): rework, computed once per fix
            f_file, f_line, f_bf = compute_rework(fix_hash, fix_ts, fix_files_code, idx, times, order,
                                                  szz, args.max_files, args.long_window, bugfix_set)
            sw, lw = args.short_window, args.long_window
            flag = lambda d, w: int(d is not None and d <= w)

            # Stage 4 (RQ1) issue-based timing: use the earliest-opened linked issue
            issue = min(its, key=lambda x: x["created_at"])
            i_created, i_closed = iso_to_ts(issue["created_at"]), iso_to_ts(issue["closed_at"])

            for h in inducers:
                ind = git.get_commit(h)
                if ind.lines > args.max_lines or ind.files > args.max_files:
                    stats["inducing_too_large"] += 1
                    continue
                if is_trivial_commit(ind):
                    stats["inducing_trivial_or_no_code"] += 1
                    continue
                tot, code = size_metrics(ind)  # Stage 3
                ind_ts, ind_author, ind_files = idx[h]
                top = Counter("/".join(p.split("/")[:2]) for p in ind_files if is_code(p))
                rows.append({
                    "repo": args.repo,
                    "fix_hash": fix_hash,
                    "inducing_hash": h,
                    # --- Stage 3: size (independent variables) ---
                    "loc_added": tot["added"], "loc_deleted": tot["deleted"],
                    "loc_churn": tot["added"] + tot["deleted"],
                    "files_changed": tot["files"], "hunks": tot["hunks"],
                    "code_loc_added": code["added"], "code_loc_deleted": code["deleted"],
                    "code_files_changed": code["files"], "code_hunks": code["hunks"],
                    # --- Stage 4: RQ1 outcomes ---
                    "inducing_commit_ts": ts_to_iso(ind_ts), "fix_commit_ts": ts_to_iso(fix_ts),
                    "resolution_hours_commit": round((fix_ts - ind_ts) / 3600, 3),
                    "issue_number": issue["number"],
                    "issue_opened_at": issue["created_at"], "issue_closed_at": issue["closed_at"],
                    "resolution_hours_issue": round((i_closed - i_created) / 3600, 3),
                    # --- Stage 4: RQ2 outcomes ---
                    "rework_line_14d": flag(f_line, sw), "rework_line_50d": flag(f_line, lw),
                    "rework_file_14d": flag(f_file, sw), "rework_file_50d": flag(f_file, lw),
                    "rework_bugfix_14d": flag(f_bf, sw), "rework_bugfix_50d": flag(f_bf, lw),
                    "days_to_first_line_rework": None if f_line is None else round(f_line, 3),
                    "days_to_first_bugfix_rework": None if f_bf is None else round(f_bf, 3),
                    "observable_14d": int(fix_ts + sw * 86400 <= end_ts),
                    "observable_50d": int(fix_ts + lw * 86400 <= end_ts),  # filter on this for rework_50d
                    # --- link / fix info ---
                    "n_inducing_for_fix": len(inducers),
                    "n_issues_closed_by_fix": len(its),
                    "fix_files": ";".join(fix_files_all),
                    "fix_n_files": len(fix_files_all),
                    "fix_loc_added": fix_added, "fix_loc_deleted": fix_deleted,
                    # --- controls ---
                    "inducing_author_prior_commits": bisect.bisect_left(author_ts[ind_author], ind_ts),
                    "inducing_module": top.most_common(1)[0][0] if top else "",
                    "inducing_year": datetime.fromtimestamp(ind_ts, tz=timezone.utc).year,
                })
                stats["pairs_kept"] += 1
        except Exception as e:  # keep going; log what failed
            stats["errors"] += 1
            log(f"error on fix {fix_hash[:10]}: {e!r}")

    szz.flush()
    if rows:
        with open(out_dir / args.output_name, "w", newline="") as f:
            w = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
            w.writeheader()
            w.writerows(rows)
    stats["fixes_considered"] = len(fixes) if not args.max_fixes else min(args.max_fixes, len(fixes))
    (out_dir / (Path(args.output_name).stem + "_filter_stats.json")).write_text(json.dumps(stats, indent=2))
    log("done:", dict(stats))


if __name__ == "__main__":
    main()
