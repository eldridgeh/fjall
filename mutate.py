"""Temporary: takes out each sync and says which unit tests fail."""
import re, subprocess, sys

SITES = [
    ("src/recovery.rs", "    fsync_directory(folder)?;\n", 0),
    ("src/recovery.rs", "        sync_tree_folder(&path)?;\n", 0),
    ("src/creation.rs", "    fsync_directory(database)?;\n", 0),
    ("src/creation.rs", "    sync_file(&marker, &unfinished, std::fs::File::sync_all)?;\n", 0),
    ("src/creation.rs", "    fsync_directory(database)?;\n", 1),
    ("src/db.rs", "        fsync_directory(&keyspaces_folder)?;\n", 0),
    ("src/db.rs", '        sync_tree_folder(&keyspaces_folder.join("0"))?;\n', 0),
    ("src/db.rs", "        fsync_directory(&keyspaces_folder_path)?;\n", 0),
    ("src/keyspace/mod.rs", "        fsync_directory(&keyspaces_folder)?;\n", 0),
    ("src/journal/recovery.rs", "        fsync_directory(path)?;\n", 0),
    ("src/journal/mod.rs", "        fsync_directory(folder)?;\n", 0),
    ("src/journal/discarded.rs", "    fsync_directory(database)?;\n", 0),
    ("src/journal/discarded.rs", "            sync_file(&file, &unfinished, File::sync_all)?;\n", 0),
    ("src/journal/discarded.rs", "    fsync_directory(&folder)?;\n", 0),
    ("src/journal/discarded.rs", "if let Err(e) = fsync_directory(folder)", 0, "if let Err(e) = Ok::<(), Error>(())"),
    ("src/journal/reader.rs", "        sync_file(file, &self.path, File::sync_all)?;\n", 0),
    ("src/journal/reader.rs", "            sync_file(self.reader.get_ref(), &self.path, File::sync_all)?;\n", 0),
    ("src/journal/writer.rs", "sync_file(file, &self.path, sync)", 0, "Ok::<(), std::io::Error>(())"),
    ("src/journal/writer.rs", "        fsync_directory(&folder)?;\n", 0),
    ("src/file.rs", "\n    sync(file)\n", 0, "\n    Ok(())\n"),
    ("src/file.rs", "    sync(&file).inspect_err", 0, "    Ok::<(), std::io::Error>(()).inspect_err"),
]
SKIP = "not (test(many_keyspaces) | test(does_not_leak) | test(keyspace_churn) | test(tables_are_the_same) | test(write_halt))"

missed = 0
for path, old, nth, *new in SITES:
    text = open(path).read()
    at = -1
    for _ in range(nth + 1):
        at = text.index(old, at + 1)
    line = text.count("\n", 0, at + len(old) - len(old.lstrip())) + 1
    open(path, "w").write(text[:at] + (new[0] if new else "") + text[at + len(old):])
    run = subprocess.run(
        ["cargo", "nextest", "run", "--lib", "--features", "lz4", "--no-fail-fast", "-E", SKIP],
        capture_output=True, text=True)
    open(path, "w").write(text)
    out = run.stdout + run.stderr
    failed = sorted(set(re.findall(r"(?:FAIL|TIMEOUT|SIGABRT) \[[^\]]*\] +(?:\([^)]*\) )?fjall (\S+)", out)))
    ran = re.search(r"(\d+) tests? run", out)
    missed += not failed
    print(f"MUTATION {path}:{line} {old.strip()[:70]!r}: "
          f"{ran[0] if ran else 'DID NOT BUILD'}, {len(failed)} fail: {', '.join(failed[:12])}", flush=True)
    if not ran:
        print(out[-1500:])
sys.exit(missed > 0)
