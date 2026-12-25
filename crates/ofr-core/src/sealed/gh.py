#!/usr/bin/env python3
"""A stand-in for GitHub's command, `gh`, in the sandboxes of a sealed task.

A sealed task must not push to a real project or ask a real person. Its repositories are bare
copies in /ofr/sealed/github, and its pull requests are in a file next to them. ofr writes this
file into the sandbox. It uses only Python's standard library, because the image is the factory's.
"""

import argparse
import fcntl
import json
import os
import subprocess
import sys
import tempfile
import time
from pathlib import Path

ROOT = Path("/ofr/sealed")
STORE = ROOT / "pulls.json"
# The most of a pull request's diff that is kept, in characters.
LONGEST = 500_000
# Set while this command changes a repository, whose hook would otherwise wait for it.
HELD = "OFR_SEALED_HELD"
wanted_repository = None


def fail(message):
    sys.exit(f"gh (sealed run): {message}")


def git(*arguments, folder=None):
    done = subprocess.run(
        ["git", *arguments],
        cwd=folder,
        capture_output=True,
        text=True,
        errors="replace",
        check=False,
    )
    if done.returncode:
        fail(done.stderr.strip() or f"git {arguments[0]} failed")
    return done.stdout.strip()


def project():
    """The bare copy a command is about: --repo, or the one the current folder was cloned from."""
    here = wanted_repository
    if not here:
        asked = ["git", "remote", "get-url", "origin"]
        here = subprocess.run(asked, capture_output=True, text=True, check=False).stdout
    place = "/".join(here.strip().removesuffix(".git").rstrip("/").split("/")[-2:])
    found = ROOT / "github" / f"{place}.git"
    if place and found.is_dir():
        return found
    copies = sorted((ROOT / "github").glob("*/*.git"))
    if len(copies) == 1 and not wanted_repository:
        return copies[0]
    return fail(f"no repository {place!r} in this run")


def name():
    return f"{project().parent.name}/{project().stem}"


def default():
    return git("symbolic-ref", "--short", "HEAD", folder=project())


def load():
    return json.loads(STORE.read_text()) if STORE.exists() else []


def save(pulls):
    """Keep the pull requests, each with its diff as it is now, for ofr to read."""
    for pull in pulls:
        if pull["state"] == "OPEN":
            place = ROOT / "github" / f"{pull['repository']}.git"
            head = head_of(pull, place)
            base = pull["baseRefOid"]
            pull["headRefOid"] = head
            pull["diff"] = git("diff", f"{base}...{head}", folder=place)[:LONGEST]
    new = ROOT / f"pulls.{os.getpid()}.json"
    new.write_text(json.dumps(pulls, indent=1))
    new.chmod(0o666)
    new.replace(STORE)


def mine(pulls):
    return [pull for pull in pulls if pull["repository"] == name()]


def head_of(pull, place):
    """The newest commit of a pull request's branch, or its last one when the branch is gone."""
    branch = f"refs/heads/{pull['headRefName']}"
    found = git("for-each-ref", "--format=%(objectname)", branch, folder=place)
    return found or pull["headRefOid"]


def now():
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def full(pull):
    """What GitHub would answer about a pull request now."""
    head = head_of(pull, project()) if pull["state"] == "OPEN" else pull["headRefOid"]
    files = git("diff", "--name-only", f"{pull['baseRefOid']}...{head}", folder=project())
    return {
        **{key: value for key, value in pull.items() if key != "diff"},
        "headRefOid": head,
        "files": [{"path": path} for path in files.splitlines()],
        "mergeable": "MERGEABLE" if pull["state"] == "OPEN" else "UNKNOWN",
        "mergeStateStatus": "CLEAN",
        "reviewDecision": "",
        "statusCheckRollup": [],
        "isDraft": False,
        "author": {"login": "factory"},
    }


def pick(pulls, wanted):
    """Find a pull request by its number, address or branch, or the one of this branch."""
    wanted = wanted or git("branch", "--show-current")
    last = wanted.rstrip("/").split("/")[-1].lstrip("#")
    for pull in reversed(pulls):
        if str(pull["number"]) == last or pull["headRefName"] == wanted:
            return pull
    fail(f"no pull request found for {wanted!r}")


def show(value, options):
    if not options.json:
        return False
    fields = options.json.split(",")
    single = isinstance(value, dict)
    rows = [{f: row.get(f) for f in fields} for row in ([value] if single else value)]
    text = json.dumps(rows[0] if single else rows)
    if options.jq:
        done = subprocess.run(["jq", "-r", options.jq], input=text, text=True, check=False)
        sys.exit(done.returncode)
    print(text)
    return True


def body(options):
    if options.body_file:
        return sys.stdin.read() if options.body_file == "-" else Path(options.body_file).read_text()
    return options.body or ""


def merge(pull, options):
    current = full(pull)
    if pull["state"] != "OPEN":
        fail(f"pull request #{pull['number']} is not open")
    if options.match_head_commit and options.match_head_commit != current["headRefOid"]:
        fail("the head branch was modified. Review and try the merge again.")
    who = ["-c", "user.name=factory", "-c", "user.email=factory@localhost"]
    with tempfile.TemporaryDirectory() as folder:
        git("clone", "-q", "-b", pull["baseRefName"], str(project()), folder)
        head = current["headRefOid"]
        if options.squash:
            git(*who, "merge", "-q", "--squash", head, folder=folder)
            message = f"{pull['title']} (#{pull['number']})"
            git(*who, "commit", "-q", "--allow-empty", "-m", message, folder=folder)
        else:
            git(
                *who,
                "merge",
                "-q",
                "--no-ff",
                "-m",
                f"Merge #{pull['number']}",
                head,
                folder=folder,
            )
        git("push", "-q", "origin", "HEAD", folder=folder)
        merged = git("rev-parse", "HEAD", folder=folder)
    pull.update(headRefOid=head, state="MERGED", mergedAt=now(), mergeCommit={"oid": merged})
    if options.delete_branch:
        git("update-ref", "-d", f"refs/heads/{pull['headRefName']}", folder=project())
    print(f"Merged pull request #{pull['number']}")


def pull_request(action, options):
    everything = load()
    pulls = mine(everything)
    wanted = options.rest[0] if options.rest else ""
    if action == "create":
        head = (options.head or git("branch", "--show-current")).split(":")[-1]
        base = options.base or default()
        commit = git("rev-parse", "--verify", f"refs/heads/{head}", folder=project())
        if any(p["state"] == "OPEN" and p["headRefName"] == head for p in pulls):
            fail(f"a pull request for branch {head!r} already exists")
        address = f"https://github.test/{name()}/pull/{len(pulls) + 1}"
        text = body(options)
        title = options.title or git("log", "-1", "--format=%s", commit, folder=project())
        pull = {
            "repository": name(),
            "number": len(pulls) + 1,
            "title": title,
            "body": text,
            "url": address,
            "state": "OPEN",
            "headRefName": head,
            "headRefOid": commit,
            "baseRefName": base,
            "baseRefOid": git("rev-parse", f"refs/heads/{base}", folder=project()),
            "createdAt": now(),
            "mergedAt": None,
            "mergeCommit": None,
            "comments": [],
            "reviews": [],
            "labels": [{"name": label} for label in options.label or []],
        }
        save([*everything, pull])
        return print(address)
    if action == "list":
        state = (options.state or "open").upper()
        rows = [full(p) for p in reversed(pulls) if state in ("ALL", p["state"])]
        rows = [p for p in rows if not options.head or p["headRefName"] == options.head]
        if not show(rows, options):
            for p in rows:
                print(f"{p['number']}\t{p['title']}\t{p['headRefName']}\t{p['state']}")
        return None
    pull = pick(pulls, wanted)
    if action == "view":
        if not show(full(pull), options):
            print(f"title:\t{pull['title']}\nstate:\t{pull['state']}\nurl:\t{pull['url']}\n--")
            print(pull["body"])
            for comment in pull["comments"]:
                print(f"--\n{comment['body']}")
        return None
    if action == "diff":
        head = full(pull)["headRefOid"]
        return print(git("diff", f"{pull['baseRefOid']}...{head}", folder=project()))
    if action == "checks":
        return fail(f"no checks reported on the '{pull['headRefName']}' branch")
    if action == "checkout":
        git("fetch", "-q", "origin", pull["headRefName"])
        return git("checkout", "-q", "-B", pull["headRefName"], full(pull)["headRefOid"])
    if action in {"comment", "review", "close"}:
        text = body(options) or options.comment_text or ""
        if text:
            pull["comments"].append(
                {"author": {"login": "factory"}, "body": text, "createdAt": now()}
            )
        if action == "close":
            pull["state"] = "CLOSED"
        print(pull["url"])
    elif action == "merge":
        merge(pull, options)
    elif action in {"edit", "ready"}:
        pull["title"] = options.title or pull["title"]
        pull["body"] = body(options) or pull["body"]
        print(pull["url"])
    else:
        fail(f"'pr {action}' does not exist in a sealed run")
    return save(everything)


def api(options):
    path = (options.rest or [""])[0].strip("/").split("?")[0]
    parts = path.split("/")
    if parts[0] == "repos" and len(parts) >= 3 and not parts[1].startswith("{"):
        global wanted_repository
        wanted_repository = "/".join(parts[1:3])
    pulls = mine(load())
    if path == "user":
        found = {"login": "factory", "id": 1}
    elif parts[:1] == ["repos"] and len(parts) == 3:
        found = {"full_name": name(), "default_branch": default(), "private": True}
    elif parts[:1] == ["repos"] and parts[3:] == ["pulls"]:
        found = [full(pull) for pull in pulls]
    elif parts[:1] == ["repos"] and len(parts) >= 5 and parts[3] in {"pulls", "issues"}:
        pull = full(pick(pulls, parts[4]))
        found = pull["comments"] if parts[5:] == ["comments"] else pull
    else:
        return fail(f"'api {path}' does not exist in a sealed run")
    if options.jq:
        done = subprocess.run(
            ["jq", "-r", options.jq], input=json.dumps(found), text=True, check=False
        )
        sys.exit(done.returncode)
    return print(json.dumps(found))


def locked(work):
    """Do one thing at a time, over all sandboxes of the task."""
    with (ROOT / "pulls.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        os.environ[HELD] = "1"
        try:
            return work()
        finally:
            del os.environ[HELD]


def main():
    # A hook runs with the repository it is in, which is not the one to ask here.
    for variable in [v for v in os.environ if v.startswith("GIT_") and "CONFIG" not in v]:
        del os.environ[variable]
    parser = argparse.ArgumentParser(add_help=False, allow_abbrev=False)
    for flags in (
        ("--json",), ("--jq", "-q"), ("--title", "-t"), ("--body", "-b"), ("--body-file", "-F"),
        ("--head", "-H"), ("--base", "-B"), ("--state", "-s"), ("--repo", "-R"),
        ("--limit", "-L"), ("--match-head-commit",), ("--subject",), ("--template",), ("--method", "-X"),
    ):  # fmt: skip
        parser.add_argument(*flags)
    parser.add_argument("--label", "-l", action="append")
    for flags in (
        ("--squash",), ("--merge", "-m"), ("--rebase",), ("--delete-branch", "-d"), ("--draft",),
        ("--fill",), ("--comments", "-c"), ("--approve", "-a"), ("--request-changes", "-r"),
        ("--comment",), ("--web", "-w"), ("--auto",), ("--paginate",), ("--watch",), ("--required",),
        ("--force",),
    ):  # fmt: skip
        parser.add_argument(*flags, action="store_true")
    options, more = parser.parse_known_args()
    options.rest = [word for word in more if not word.startswith("-")]
    unknown = [word for word in more if word.startswith("-")]
    if unknown:
        fail(f"{unknown[0]} does not exist in a sealed run")
    topic, *options.rest = options.rest or [""]
    options.comment_text = ""
    global wanted_repository
    wanted_repository = options.repo
    if topic == "refresh":
        # The repository's hook, after every push.
        return None if os.environ.get(HELD) else locked(lambda: save(load()))
    if topic == "api":
        return api(options)
    action, *options.rest = options.rest or [""]
    if topic == "pr":
        if action == "close" and (options.comment or options.comments) and options.rest[1:]:
            options.comment_text = options.rest.pop()
        return locked(lambda: pull_request(action, options))
    if topic == "auth":
        return print("Logged in to github.com (sealed run)")
    if topic == "repo" and action == "view":
        found = {
            "nameWithOwner": name(),
            "defaultBranchRef": {"name": default()},
            "isPrivate": True,
        }
        found |= {"name": project().stem, "owner": {"login": project().parent.name}}
        return None if show(found, options) else print(name())
    if topic in {"run", "issue", "release"} and action == "list":
        return print("[]" if options.json else "", end="")
    if topic == "label":
        return None
    return fail(f"'{topic} {action}' does not exist in a sealed run")


if __name__ == "__main__":
    main()
