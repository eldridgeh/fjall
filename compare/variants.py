"""Temporary: copies of this version that leave something out. Only for timing: their journals are
not safe."""
import pathlib, shutil

here = pathlib.Path(__file__).resolve().parent
root = here.parent


def replace(path, old, new, count):
    text = path.read_text()
    assert text.count(old) == count, (old, text.count(old))
    path.write_text(text.replace(old, new))


def no_marks(writer):
    replace(writer, "self.is_sync_unmarked = true;", "self.is_sync_unmarked = false;", 3)


def no_guards(writer):
    replace(writer, "        Entry::Start { item_count, seqno }.encode_into(&mut self.buf)?;\n",
            "        if item_count > 1 {\n"
            "            let item_count = item_count - 1;\n"
            "            Entry::Start { item_count, seqno }.encode_into(&mut self.buf)?;\n"
            "            return Ok(Unhashed { from: self.buf.len(), before: None });\n"
            "        }\n"
            "        Entry::Start { item_count, seqno }.encode_into(&mut self.buf)?;\n", 1)


for name, changes in {"no_marks": [no_marks], "no_guards": [no_guards],
                      "neither": [no_marks, no_guards]}.items():
    copy = here / "variants" / name
    shutil.rmtree(copy, ignore_errors=True)
    copy.mkdir(parents=True)
    shutil.copytree(root / "src", copy / "src")
    for file in ("README.md", "LICENSE-MIT", "LICENSE-APACHE"):
        shutil.copy(root / file, copy / file)
    # A version of its own, because a lockfile cannot tell two paths apart
    manifest = (root / "Cargo.toml").read_text()
    version = {"no_marks": "3.1.101", "no_guards": "3.1.102", "neither": "3.1.103"}[name]
    manifest = manifest.replace('version = "3.1.13"', f'version = "{version}"', 1)
    (copy / "Cargo.toml").write_text(manifest)
    for change in changes:
        change(copy / "src" / "journal" / "writer.rs")
