"""Temporary: undoes a fix and runs its tests, which have to fail."""
import re, subprocess, sys

UNDONE = [
    (
        "a flush writes every sealed memtable, synced or not",
        [
            ("src/flush/worker.rs", ".still_sealed(&keyspace.tree, synced)?",
             ".still_sealed(&keyspace.tree, &keyspace.sealed_memtables.all())?"),
            # So that the test gets to the power loss
            ("src/power_loss_test.rs", "        assert_eq!(1, fixture.a.tree.sealed_memtable_count());\n", ""),
        ],
        ["power_loss_test::flush_does_not_write_what_is_not_synced"],
    ),
    (
        "the queue of the workers has room for 1,000 messages",
        [("src/worker_pool.rs", "flume::unbounded()", "flume::bounded(1_000)")],
        ["worker_queue_test::open_with_work_for_many_keyspaces"],
    ),
    (
        "recovery syncs the journal, but does not write it again",
        [("src/journal/reader.rs", "CHUNK_BYTES];\n        let mut pos = start;\n\n        while pos < end",
          "CHUNK_BYTES];\n        let mut pos = start.max(end);\n\n        while pos < end")],
        ["journal::power_loss_test::failed_sync_then_reopen_then_power_loss",
         "journal::power_loss_test::failed_sync_then_reopen_twice"],
    ),
]


def run(tests):
    run = subprocess.run(
        ["cargo", "nextest", "run", "--lib", "--features", "lz4", "--no-fail-fast", "--color", "never",
         "-E", " | ".join(f"test(={test})" for test in tests)],
        capture_output=True, text=True)
    out = run.stdout + run.stderr
    print(*(line for line in out.splitlines() if re.search(
        r"PASS \[|FAIL \[|TIMEOUT \[|Summary \[|panicked|left:|right:|^error", line)), sep="\n", flush=True)
    return {test for test in tests if re.search(rf"(FAIL|TIMEOUT) \[.*{test}$", out, re.M)}, out


unexpected = 0
for what, edits, tests in UNDONE:
    print(f"WITH THE FIX: {what}", flush=True)
    failed, out = run(tests)
    unexpected += bool(failed) or f"{len(tests)} passed" not in out
    before = {}
    for path, old, new in edits:
        text = open(path).read()
        assert text.count(old) == 1, (path, old)
        before[path] = text
        open(path, "w").write(text.replace(old, new))
    print(f"UNDONE: {what}", flush=True)
    failed, out = run(tests)
    unexpected += failed != set(tests)
    for path, text in before.items():
        open(path, "w").write(text)
sys.exit(unexpected > 0)
