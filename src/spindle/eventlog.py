"""Summarize a Spark event log per job group (one group per pipeline layer).

The benchmark tags each layer with ``SparkContext.setJobGroup(layer, ...)``.
Spark writes that group into every ``SparkListenerJobStart`` event's
properties, so stages map to layers through the job that started them. A stage
reused by a later job stays with the first job's group. Stages with no group
(Spark or Delta background work) are reported under ``UNATTRIBUTED``.

Needs a plain JSON-lines log: ``spark.eventLog.compress=false`` and
``spark.eventLog.rolling.enabled=false``. JVM peaks need
``spark.eventLog.logStageExecutorMetrics=true`` and, for RSS,
``spark.executor.processTreeMetrics.enabled=true`` (Linux only).
"""

from __future__ import annotations

import json
from collections import defaultdict
from pathlib import Path

UNATTRIBUTED = "_unattributed"

EVENT_LOG_CONF = {
    "spark.eventLog.enabled": "true",
    "spark.eventLog.compress": "false",
    "spark.eventLog.rolling.enabled": "false",
    "spark.eventLog.logStageExecutorMetrics": "true",
    "spark.executor.processTreeMetrics.enabled": "true",
    # Executor peaks reach the event log through heartbeats. The 10 s default
    # misses short stages, so poll and report more often (local mode, cheap).
    "spark.executor.metrics.pollingInterval": "250ms",
    "spark.executor.heartbeatInterval": "1s",
}

METRICS = (
    "memory_spilled_bytes",
    "disk_spilled_bytes",
    "shuffle_write_bytes",
    "shuffle_read_bytes",
    "jvm_heap_peak_bytes",
    "jvm_rss_peak_bytes",
    "tasks",
)


def _group(properties: dict | None) -> str | None:
    if not properties:
        return None
    group = properties.get("spark.jobGroup.id")
    if group:
        return group
    tags = properties.get("spark.job.tags")
    return tags.split(",")[0] if tags else None


def summarize_lines(lines) -> dict[str, dict[str, int]]:
    """Return {group: {metric: value}} from event-log JSON lines."""
    stage_group: dict[int, str] = {}
    totals: dict[str, dict[str, int]] = defaultdict(lambda: dict.fromkeys(METRICS, 0))
    pending_tasks: list[dict] = []
    pending_peaks: list[dict] = []

    for line in lines:
        line = line.strip()
        if not line:
            continue
        event = json.loads(line)
        kind = event.get("Event")
        if kind == "SparkListenerJobStart":
            group = _group(event.get("Properties")) or UNATTRIBUTED
            for stage in event.get("Stage IDs", []):
                stage_group.setdefault(stage, group)
        elif kind == "SparkListenerTaskEnd":
            pending_tasks.append(event)
        elif kind == "SparkListenerStageExecutorMetrics":
            pending_peaks.append(event)

    for event in pending_tasks:
        group = stage_group.get(event.get("Stage ID"), UNATTRIBUTED)
        m = event.get("Task Metrics") or {}
        read = m.get("Shuffle Read Metrics") or {}
        write = m.get("Shuffle Write Metrics") or {}
        t = totals[group]
        t["tasks"] += 1
        t["memory_spilled_bytes"] += int(m.get("Memory Bytes Spilled", 0))
        t["disk_spilled_bytes"] += int(m.get("Disk Bytes Spilled", 0))
        t["shuffle_write_bytes"] += int(write.get("Shuffle Bytes Written", 0))
        t["shuffle_read_bytes"] += int(read.get("Remote Bytes Read", 0)) + int(
            read.get("Local Bytes Read", 0)
        )

    for event in pending_peaks:
        group = stage_group.get(event.get("Stage ID"), UNATTRIBUTED)
        peaks = event.get("Executor Metrics") or {}
        t = totals[group]
        t["jvm_heap_peak_bytes"] = max(
            t["jvm_heap_peak_bytes"], int(peaks.get("JVMHeapMemory", 0))
        )
        t["jvm_rss_peak_bytes"] = max(
            t["jvm_rss_peak_bytes"], int(peaks.get("ProcessTreeJVMRSSMemory", 0))
        )
    return {k: dict(v) for k, v in totals.items()}


def find_log(directory: Path) -> Path:
    """Return the single finished event log in a directory."""
    logs = [
        p
        for p in directory.iterdir()
        if p.is_file() and not p.name.endswith(".inprogress") and not p.name.startswith(".")
    ]
    if len(logs) != 1:
        names = sorted(p.name for p in directory.iterdir())
        raise ValueError(f"Expected one finished event log in {directory}, found {names}")
    return logs[0]


def summarize(path: Path) -> dict[str, dict[str, int]]:
    with path.open(encoding="utf-8") as f:
        return summarize_lines(f)
