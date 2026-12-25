#!/usr/bin/env python3
"""The guard around the Nix store cache's key shape and writer contract.

`cache-nix-action` saves only when no cache with the exact primary key exists, so a key
shared by every run freezes the first (possibly partial) cache forever. Every restore step
here must use a per-run key with the same OS/architecture/flake.lock prefix that its
fallback prefix matches; every save is an explicit `cache-nix-action/save` step that runs
only after `scripts/verify-nix-artifacts.sh` has proved both the dependency and package
store paths are present. The cache workflow warms both architectures on pushes to `main`
and then restores its own saved cache in a second job without building anything.

No step may garbage-collect the store before saving it, and no step may purge old cache
entries: the pinned action's purge runs even after a failed save, which can remove the
only fallback caches, so old entries are left to GitHub's LRU eviction. The warming and
release workflows share a concurrency group so a release save cannot race the warming
workflow's fallback-prefix verification lookup on the same ref.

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
VERIFY_PATTERN = re.compile(
    r"(?:^|[;&|]\s*)(?:bash\s+)?(?:\./)?scripts/verify-nix-artifacts\.sh(?:\s|$)", re.M
)
GATE_PATTERN = re.compile(
    r"(?:^|[;&|]\s*)(?:bash\s+)?(?:\./)?scripts/ci-local\.sh\s+checks(?:\s|$)", re.M
)


def truthy(value) -> bool:
    if isinstance(value, bool):
        return value
    return str(value).strip().lower() == "true"


def jobs(document):
    for job_name, job in (document.get("jobs") or {}).items():
        if isinstance(job, dict):
            yield job_name, job


def steps_in(job):
    return [step for step in job.get("steps") or [] if isinstance(step, dict)]


def steps_of(document):
    for job_name, job in jobs(document):
        for number, step in enumerate(steps_in(job), start=1):
            yield job_name, job, number, step


def action_kind(step):
    uses = step.get("uses")
    if not isinstance(uses, str):
        return None
    name = uses.split("@", 1)[0]
    if name == SAVE_ACTION:
        return "save"
    if name in (CACHE_ACTION, RESTORE_ACTION):
        return "restore"
    return None


def action_inputs(step):
    inputs = step.get("with")
    return inputs if isinstance(inputs, dict) else {}


def is_saver(step):
    return action_kind(step) == "save" and truthy(
        action_inputs(step).get("save", "true")
    )


def restore_prefixes(value):
    if not isinstance(value, str):
        return []
    return [line.strip() for line in value.splitlines() if line.strip()]


def run_text(step) -> str:
    value = step.get("run")
    return value if isinstance(value, str) else ""


def shell_code(step) -> str:
    """Only executable shell lines: comment lines and inline comments are not commands."""
    lines = []
    for raw in run_text(step).splitlines():
        stripped = raw.strip()
        if not stripped or stripped.startswith("#"):
            continue
        comment = re.search(r"(?:^|\s)#", raw)
        code = (raw[: comment.start()] if comment else raw).rstrip()
        if code.strip():
            lines.append(code)
    return "\n".join(lines)


def invokes(step, pattern) -> bool:
    return pattern.search(shell_code(step)) is not None


def action_permissions(document, job, needed: str, level: str) -> bool:
    permissions = job.get("permissions", document.get("permissions"))
    if permissions == "write-all":
        return level == "write"
    if isinstance(permissions, dict):
        return permissions.get(needed) == level
    return False


def matrix_systems(job):
    strategy = job.get("strategy") if isinstance(job.get("strategy"), dict) else {}
    matrix = strategy.get("matrix") if isinstance(strategy.get("matrix"), dict) else {}
    include = matrix.get("include") if isinstance(matrix.get("include"), list) else []
    return {
        entry.get("system")
        for entry in include
        if isinstance(entry, dict) and isinstance(entry.get("system"), str)
    }


def concurrency_group(document):
    concurrency = document.get("concurrency")
    if isinstance(concurrency, str):
        return concurrency
    if isinstance(concurrency, dict):
        return concurrency.get("group")
    return None


def save_jobs(document):
    found = []
    for job_name, job in jobs(document):
        steps = steps_in(job)
        if any(is_saver(step) for step in steps):
            found.append((job_name, job, steps))
    return found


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
        if truthy(inputs.get("purge", "false")):
            problems.append(
                f"{where}: must not purge caches; the pinned action purges even after a "
                "failed save, and GitHub evicts old entries itself"
            )
        if kind == "restore":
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
        else:
            if not truthy(inputs.get("save", "true")):
                problems.append(f"{where}: a save step with `save: false` does nothing")
            if not action_permissions(document, job, "actions", "write"):
                problems.append(f"{where}: saving the cache needs `actions: write`")
    return document


def verify_job_for(document, writer_name: str):
    writers = {name for name, _, _ in save_jobs(document)}
    for job_name, job in jobs(document):
        if job_name in writers:
            continue
        steps = steps_in(job)
        needs = job.get("needs")
        if isinstance(needs, str):
            needs = [needs]
        if not isinstance(needs, list) or writer_name not in needs:
            continue
        if any(action_kind(step) == "restore" for step in steps) and any(
            invokes(step, VERIFY_PATTERN) for step in steps
        ):
            return job_name, job, steps
    return None


def check_cache_workflow(document, path: Path, problems: list[str]) -> bool:
    if document is None:
        return False
    triggers = document.get("on", document.get(True))
    push = triggers.get("push") if isinstance(triggers, dict) else None
    branches = push.get("branches") if isinstance(push, dict) else None
    if isinstance(branches, str):
        branches = [branches]
    if not isinstance(branches, list) or "main" not in branches:
        return False

    writers = save_jobs(document)
    if not writers:
        return False
    writer_names = [job_name for job_name, _, _ in writers]
    for job_name, job, steps in writers:
        if matrix_systems(job) != {"x86_64-linux", "aarch64-linux"}:
            problems.append(
                f"{path}: warming job `{job_name}` must cover `x86_64-linux` and "
                "`aarch64-linux`"
            )
        text = "\n".join(shell_code(step) for step in steps)
        if ".#packages." not in text or ".deps" not in text or ".default" not in text:
            problems.append(
                f"{path}: job `{job_name}` must build `.#packages...deps` and "
                "`.#packages...default` before saving"
            )
        verify_at = [
            index for index, step in enumerate(steps) if invokes(step, VERIFY_PATTERN)
        ]
        save_at = [index for index, step in enumerate(steps) if is_saver(step)]
        if not verify_at or any(
            not any(verified < saved for verified in verify_at) for saved in save_at
        ):
            problems.append(
                f"{path}: every save in job `{job_name}` must follow store-path "
                "verification"
            )

    for writer_name in writer_names:
        verify = verify_job_for(document, writer_name)
        if verify is None:
            problems.append(
                f"{path}: no job needs warming job `{writer_name}`, restores the saved "
                "cache and verifies the store paths"
            )
            continue
        verify_name, verify_job, verify_steps = verify
        if matrix_systems(verify_job) != {"x86_64-linux", "aarch64-linux"}:
            problems.append(
                f"{path}: verification job `{verify_name}` must cover `x86_64-linux` and "
                "`aarch64-linux`"
            )
        restores = [step for step in verify_steps if action_kind(step) == "restore"]
        restore_key = action_inputs(restores[0]).get("primary-key") if restores else None
        if not isinstance(restore_key, str) or not restore_key.startswith(PRIMARY + "-"):
            problems.append(
                f"{path}: verification job `{verify_name}` needs a distinct primary-key "
                "suffix so its restore exercises the fallback prefix"
            )
        if any(
            re.search(r"\bnix\s+(build|develop)\b", shell_code(step))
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
    writers = save_jobs(document)
    if not writers:
        problems.append(f"{path}: release builds must save the verified Nix cache")
        return
    for job_name, job, steps in writers:
        restores = [
            index
            for index, step in enumerate(steps)
            if action_kind(step) == "restore"
        ]
        gates = [
            index for index, step in enumerate(steps) if invokes(step, GATE_PATTERN)
        ]
        verifies = [
            index for index, step in enumerate(steps) if invokes(step, VERIFY_PATTERN)
        ]
        saves = [index for index, step in enumerate(steps) if is_saver(step)]
        if not restores or not gates or not verifies:
            problems.append(
                f"{path}: release job `{job_name}` must restore, run "
                "`scripts/ci-local.sh checks`, and verify the dependency and package store "
                "paths"
            )
            continue
        for save_at in saves:
            if not any(
                restore_at < gate_at < verify_at < save_at
                for restore_at in restores
                for gate_at in gates
                for verify_at in verifies
            ):
                problems.append(
                    f"{path}: release job `{job_name}` must restore, run the gate, verify "
                    "the store paths, then save"
                )


def strip_nix_comments(text: str) -> str:
    """Drop `#` line comments and `/* ... */` block comments from Nix source."""
    lines = []
    in_block = False
    for line in text.splitlines():
        position = 0
        kept = []
        while position < len(line):
            if in_block:
                end = line.find("*/", position)
                if end == -1:
                    position = len(line)
                else:
                    position = end + 2
                    in_block = False
                continue
            block = line.find("/*", position)
            line_comment = line.find("#", position)
            if block == -1 and line_comment == -1:
                kept.append(line[position:])
                break
            if line_comment != -1 and (block == -1 or line_comment < block):
                kept.append(line[position:line_comment])
                break
            kept.append(line[position:block])
            position = block + 2
            in_block = True
        lines.append("".join(kept))
    return "\n".join(lines)


def check_flake(path: Path, problems: list[str]):
    text = strip_nix_comments(path.read_text(encoding="utf-8"))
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
        print(f"usage: {argv[0]} <workflows-dir> <flake.nix>", file=sys.stderr)
        return 2
    workflows = Path(argv[1])
    flake = Path(argv[2])
    problems: list[str] = []
    cache_workflows = 0
    warmer_groups = set()
    release_group = None
    for path in sorted(workflows.glob("*.yml")) + sorted(workflows.glob("*.yaml")):
        document = check_workflow(path, problems)
        if document is None:
            continue
        if check_cache_workflow(document, path, problems):
            cache_workflows += 1
            warmer_groups.add(concurrency_group(document))
        check_release_workflow(document, path, problems)
        if path.name == "release.yml":
            release_group = concurrency_group(document)
    if cache_workflows == 0:
        problems.append(
            f"{workflows}: no push-to-main workflow warms the dependency and package cache"
        )
    if release_group is None:
        problems.append(f"{workflows}: no release workflow found to check cache ordering")
    elif warmer_groups != {release_group}:
        problems.append(
            f"{workflows}: cache warmer concurrency group(s) "
            f"{sorted(map(str, warmer_groups))} must match release group "
            f"{release_group!r} so a release save cannot race verify"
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
