#!/usr/bin/env python3
"""The guard around the Nix store cache's key shape and writer contract.

`cache-nix-action` saves only when no cache with the exact primary key exists, so a key
shared by every run freezes the first (possibly partial) cache forever. Every restore step
here must use a per-run key with the same OS/architecture/flake.lock prefix that its
fallback prefix matches; every save is an explicit `cache-nix-action/save` step that runs
only after `scripts/verify-nix-artifacts.sh` has proved both the dependency and package
store paths are present. The cache workflow warms both architectures on pushes to `main`
and then restores its own saved cache in a second job without building anything. No step
may garbage-collect the store before saving it, and any purge of old cache entries must
preserve the just-saved primary key.

The flake pins `doCheck = false` onto the two build derivations, never onto `commonArgs`,
because `checks.nextest` inherits the shared args and is the test gate.
"""

from __future__ import annotations

import re
import sys
from pathlib import Path

import yaml

CACHE_ACTION = "nix-community/cache-nix-action"
RESTORE_ACTION = CACHE_ACTION + "/restore"
SAVE_ACTION = CACHE_ACTION + "/save"
PRIMARY = (
    "nix-${{ runner.os }}-${{ runner.arch }}-${{ hashFiles('flake.lock') }}-"
    "${{ github.run_id }}-${{ github.run_attempt }}"
)
RESTORE_PREFIXES = [
    "nix-${{ runner.os }}-${{ runner.arch }}-${{ hashFiles('flake.lock') }}-",
    "nix-${{ runner.os }}-${{ runner.arch }}-",
]
ARCH_PREFIX = "nix-${{ runner.os }}-${{ runner.arch }}-"
VERIFY_STEP = "scripts/verify-nix-artifacts.sh"


def truthy(value) -> bool:
    return value is True or str(value).strip().lower() == "true"


def steps_of(document):
    for job_name, job in (document.get("jobs") or {}).items():
        if not isinstance(job, dict):
            continue
        for number, step in enumerate(job.get("steps") or [], start=1):
            if isinstance(step, dict):
                yield job_name, job, number, step


def action_kind(step):
    uses = step.get("uses")
    if not isinstance(uses, str):
        return None
    name = uses.split("@", 1)[0]
    if name == SAVE_ACTION:
        return "save"
    if name in (CACHE_ACTION, RESTORE_ACTION):
        return "combined"
    return None


def action_inputs(step):
    inputs = step.get("with")
    return inputs if isinstance(inputs, dict) else {}


def action_permissions(document, job, needed: str, level: str) -> bool:
    permissions = job.get("permissions", document.get("permissions"))
    if permissions == "write-all":
        return level == "write"
    if isinstance(permissions, dict):
        return permissions.get(needed) == level
    return False


def restore_prefixes(value):
    if not isinstance(value, str):
        return []
    return [line.strip() for line in value.splitlines() if line.strip()]


def run_text(step) -> str:
    value = step.get("run")
    return value if isinstance(value, str) else ""


def check_workflow(path: Path, problems: list[str]):
    document = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
    if not isinstance(document, dict):
        problems.append(f"{path}: not a workflow document")
        return None

    for job_name, job, number, step in steps_of(document):
        kind = action_kind(step)
        if kind is None:
            continue
        where = f"{path}: job `{job_name}` step {number} (`{step.get('name', 'unnamed')}`)"
        inputs = action_inputs(step)
        primary = inputs.get("primary-key")
        if not isinstance(primary, str) or not (
            primary == PRIMARY or primary.startswith(PRIMARY + "-")
        ):
            problems.append(
                f"{where}: primary-key must be `{PRIMARY}` (optionally with a job suffix), "
                "so every run can save a cache that updates the previous one"
            )
        for key in inputs:
            if key.startswith("gc-max-store-size"):
                problems.append(
                    f"{where}: `{key}` would garbage-collect the store paths the cache "
                    "exists to save"
                )
        if kind != "save":
            prefixes = restore_prefixes(inputs.get("restore-prefixes-first-match"))
            if prefixes != RESTORE_PREFIXES:
                problems.append(
                    f"{where}: restore-prefixes-first-match must be exactly "
                    f"{RESTORE_PREFIXES!r}, matching the OS/architecture/flake.lock prefix"
                )
            if truthy(inputs.get("save", "true")):
                problems.append(
                    f"{where}: restore steps must set `save: false`; saving is a separate "
                    "`cache-nix-action/save` step after the store paths are verified"
                )
            continue

        if truthy(inputs.get("purge", "false")):
            if inputs.get("purge-primary-key") != "never":
                problems.append(
                    f"{where}: a purge must set `purge-primary-key: never` to preserve the "
                    "just-saved cache"
                )
            if ARCH_PREFIX not in restore_prefixes(inputs.get("purge-prefixes")):
                problems.append(
                    f"{where}: a purge must be limited to `{ARCH_PREFIX}` so it cannot "
                    "remove other architectures' caches"
                )
            age = str(inputs.get("purge-created", "")).strip()
            if age in ("", "0", "PT0S"):
                problems.append(
                    f"{where}: purging old entries needs a positive `purge-created` age"
                )
        if not action_permissions(document, job, "actions", "write"):
            problems.append(f"{where}: saving or purging the cache needs `actions: write`")
    return document


def find_job_with_steps(document, predicate):
    for job_name, job in (document.get("jobs") or {}).items():
        if not isinstance(job, dict):
            continue
        steps = [step for step in job.get("steps") or [] if isinstance(step, dict)]
        if predicate(steps):
            return job_name, job, steps
    return None

def matrix_systems(job):
    strategy = job.get("strategy") if isinstance(job.get("strategy"), dict) else {}
    matrix = strategy.get("matrix") if isinstance(strategy.get("matrix"), dict) else {}
    include = matrix.get("include") if isinstance(matrix.get("include"), list) else []
    return {
        entry.get("system")
        for entry in include
        if isinstance(entry, dict) and isinstance(entry.get("system"), str)
    }


def check_cache_workflow(document, path: Path, problems: list[str]):
    if document is None:
        return
    triggers = document.get("on", document.get(True))
    push = triggers.get("push") if isinstance(triggers, dict) else None
    branches = push.get("branches") if isinstance(push, dict) else None
    if isinstance(branches, str):
        branches = [branches]
    if not isinstance(branches, list) or "main" not in branches:
        return False

    warm = find_job_with_steps(
        document,
        lambda steps: any(action_kind(step) == "save" for step in steps),
    )
    if warm is None:
        problems.append(f"{path}: the push-to-main cache workflow has no cache save job")
        return True
    job_name, job, steps = warm
    text = "\n".join(run_text(step) for step in steps)
    if matrix_systems(job) != {"x86_64-linux", "aarch64-linux"}:
        problems.append(
            f"{path}: warming job `{job_name}` must cover `x86_64-linux` and `aarch64-linux`"
        )
    if ".#packages." not in text or ".deps" not in text or ".default" not in text:
        problems.append(
            f"{path}: job `{job_name}` must build `.#packages...deps` and "
            "`.#packages...default` before saving"
        )
    verify_at = next(
        (index for index, step in enumerate(steps) if VERIFY_STEP in run_text(step)), None
    )
    save_at = next(
        (index for index, step in enumerate(steps) if action_kind(step) == "save"), None
    )
    if verify_at is None or save_at is None or verify_at > save_at:
        problems.append(
            f"{path}: job `{job_name}` must verify the store paths before it saves the cache"
        )
    verify = find_job_with_steps(
        document,
        lambda job_steps: any(action_kind(step) for step in job_steps)
        and not any(action_kind(step) == "save" for step in job_steps)
        and any(VERIFY_STEP in run_text(step) for step in job_steps),
    )
    if verify is None:
        problems.append(
            f"{path}: no job restores the saved cache and verifies the store paths"
        )
    else:
        verify_name, verify_job, verify_steps = verify
        needs = verify_job.get("needs")
        if isinstance(needs, str):
            needs = [needs]
        if not isinstance(needs, list) or job_name not in needs:
            problems.append(
                f"{path}: verification job `{verify_name}` must need the warming job "
                f"`{job_name}`"
            )
        if matrix_systems(verify_job) != {"x86_64-linux", "aarch64-linux"}:
            problems.append(
                f"{path}: verification job `{verify_name}` must cover `x86_64-linux` and "
                "`aarch64-linux`"
            )
        restore = next(
            (step for step in verify_steps if action_kind(step) == "combined"), None
        )
        restore_key = action_inputs(restore).get("primary-key") if restore else None
        if not isinstance(restore_key, str) or not restore_key.startswith(PRIMARY + "-"):
            problems.append(
                f"{path}: verification job `{verify_name}` needs a distinct primary-key "
                "suffix so its restore exercises the fallback prefix"
            )
        if any(
            re.search(r"\bnix\s+(build|develop)\b", run_text(step))
            for step in verify_steps
        ):
            problems.append(
                f"{path}: verification job `{verify_name}` must only restore and evaluate, "
                "never build"
            )
    return True


def check_release_workflow(document, path: Path, problems: list[str]):
    if document is None or path.name != "release.yml":
        return
    release = find_job_with_steps(
        document,
        lambda steps: any(action_kind(step) == "save" for step in steps),
    )
    if release is None:
        if path.name == "release.yml":
            problems.append(f"{path}: release builds must save the verified Nix cache")
        return
    job_name, job, steps = release
    text = "\n".join(run_text(step) for step in steps)
    if "scripts/ci-local.sh checks" not in text:
        problems.append(f"{path}: release job `{job_name}` does not run the repository gate")
    verify_at = next(
        (index for index, step in enumerate(steps) if VERIFY_STEP in run_text(step)), None
    )
    save_at = next(
        (index for index, step in enumerate(steps) if action_kind(step) == "save"), None
    )
    restore_at = next(
        (
            index
            for index, step in enumerate(steps)
            if action_kind(step) == "combined"
        ),
        None,
    )
    if restore_at is None or verify_at is None or save_at is None:
        problems.append(
            f"{path}: release job `{job_name}` must restore, verify and save the cached "
            "dependency and package store paths"
        )
    elif not (restore_at < verify_at < save_at):
        problems.append(
            f"{path}: release job `{job_name}` must restore first, verify after its build "
            "gate, then save"
        )


def check_flake(path: Path, problems: list[str]):
    text = path.read_text(encoding="utf-8")
    common = re.search(r"\bcommonArgs\s*=\s*\{(.*?)\n\s*\};", text, re.S)
    if common is None:
        problems.append(f"{path}: could not find commonArgs")
    elif re.search(r"\bdoCheck\s*=", common.group(1)):
        problems.append(
            f"{path}: `doCheck` belongs on the dependency and package derivations, not "
            "`commonArgs`, because `checks.nextest` inherits commonArgs as the test gate"
        )
    for name, builder in (("cargoArtifacts", "buildDepsOnly"), ("package", "buildPackage")):
        block = re.search(
            rf"\b{name}\s*=\s*craneLib\.{builder}\s*\((.*?)\n\s*\);", text, re.S
        )
        if block is None:
            problems.append(f"{path}: missing `{name} = craneLib.{builder} (...)`")
        elif not re.search(r"\bdoCheck\s*=\s*false\s*;", block.group(1)):
            problems.append(f"{path}: `{name}` must set `doCheck = false`")
    nextest = re.search(
        r"\bnextest\s*=\s*craneLib\.cargoNextest\s*\((.*?)\n\s*\);", text, re.S
    )
    if nextest is None:
        problems.append(f"{path}: missing `nextest = craneLib.cargoNextest (...)`")
    elif re.search(r"\bdoCheck\s*=\s*false\b", nextest.group(1)):
        problems.append(f"{path}: `checks.nextest` must remain the enabled test gate")
    if not re.search(r"\bpackages\.deps\s*=\s*cargoArtifacts\s*;", text):
        problems.append(f"{path}: must expose `packages.deps = cargoArtifacts`")


def main(argv) -> int:
    if len(argv) != 3:
        print(
            f"usage: {argv[0]} <workflows-dir> <flake.nix>",
            file=sys.stderr,
        )
        return 2
    workflows = Path(argv[1])
    flake = Path(argv[2])
    problems: list[str] = []
    cache_workflows = 0
    for path in sorted(workflows.glob("*.yml")) + sorted(workflows.glob("*.yaml")):
        document = check_workflow(path, problems)
        if document is None:
            continue
        if check_cache_workflow(document, path, problems):
            cache_workflows += 1
        check_release_workflow(document, path, problems)
    if cache_workflows == 0:
        problems.append(
            f"{workflows}: no push-to-main workflow warms the dependency and package cache"
        )
    check_flake(flake, problems)
    if problems:
        for problem in problems:
            print(problem, file=sys.stderr)
        return 1
    print("Nix cache keys, writers, verification and flake derivations are consistent")
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
