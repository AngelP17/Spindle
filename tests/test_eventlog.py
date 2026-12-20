import json

from spindle.eventlog import UNATTRIBUTED, find_log, summarize, summarize_lines


def task(stage, spilled=0, disk=0, written=0, local=0, remote=0):
    return {
        "Event": "SparkListenerTaskEnd",
        "Stage ID": stage,
        "Task Metrics": {
            "Memory Bytes Spilled": spilled,
            "Disk Bytes Spilled": disk,
            "Shuffle Write Metrics": {"Shuffle Bytes Written": written},
            "Shuffle Read Metrics": {"Local Bytes Read": local, "Remote Bytes Read": remote},
        },
    }


def job(stages, group=None):
    props = {"spark.jobGroup.id": group} if group else {}
    return {"Event": "SparkListenerJobStart", "Stage IDs": stages, "Properties": props}


def peaks(stage, heap, rss):
    return {
        "Event": "SparkListenerStageExecutorMetrics",
        "Stage ID": stage,
        "Executor Metrics": {"JVMHeapMemory": heap, "ProcessTreeJVMRSSMemory": rss},
    }


EVENTS = [
    {"Event": "SparkListenerApplicationStart"},
    job([0, 1], "bronze"),
    task(0, spilled=10, disk=4, written=100),
    task(1, local=60, remote=40),
    peaks(0, 500, 900),
    peaks(1, 700, 800),
    job([1, 2], "silver"),  # stage 1 is reused: it stays with bronze
    task(2, disk=6),
    peaks(2, 300, 1000),
    job([3]),
    task(3, written=7),
    task(99, written=1),  # a stage no job announced
]


def test_metrics_split_by_job_group():
    out = summarize_lines(json.dumps(e) for e in EVENTS)
    assert out["bronze"] == {
        "memory_spilled_bytes": 10,
        "disk_spilled_bytes": 4,
        "shuffle_write_bytes": 100,
        "shuffle_read_bytes": 100,
        "jvm_heap_peak_bytes": 700,
        "jvm_rss_peak_bytes": 900,
        "tasks": 2,
    }
    assert out["silver"]["disk_spilled_bytes"] == 6
    assert out["silver"]["jvm_rss_peak_bytes"] == 1000
    assert out[UNATTRIBUTED]["shuffle_write_bytes"] == 8
    assert out[UNATTRIBUTED]["tasks"] == 2


def test_job_tags_used_when_no_group():
    events = [
        {"Event": "SparkListenerJobStart", "Stage IDs": [0],
         "Properties": {"spark.job.tags": "gold,extra"}},
        task(0, disk=3),
    ]
    assert summarize_lines(json.dumps(e) for e in events)["gold"]["disk_spilled_bytes"] == 3


def test_find_log_skips_unfinished(tmp_path):
    (tmp_path / "local-1.inprogress").write_text("")
    log = tmp_path / "local-1"
    log.write_text("\n".join(json.dumps(e) for e in EVENTS) + "\n")
    assert find_log(tmp_path) == log
    assert summarize(log)["silver"]["tasks"] == 1
