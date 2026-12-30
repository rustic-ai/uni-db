#!/usr/bin/env python3
"""Negative controls for documentation checks that global symbol names miss."""

import tempfile
import unittest
from pathlib import Path

import check_doc_symbols as guard
import check_version_consistency as versions


class DocumentationContracts(unittest.TestCase):
    def test_method_on_wrong_class(self):
        self.assertIn("set", guard.known_methods())
        self.assertTrue(
            guard.declared_method_errors(
                "class Session:\n    def set(self, key, value): ..."
            )
        )

    def test_factory_chain_types(self):
        self.assertTrue(
            guard.typed_call_errors(
                'from uni_db import Uni\ndb = Uni.open("db").config({}).build()'
            )
        )
        self.assertEqual(
            [],
            guard.typed_call_errors(
                'from uni_db import UniBuilder\ndb = UniBuilder.open("db").config({}).build()'
            ),
        )

    def test_locy_dictionary_keys_match_binding_inventory(self):
        setup = "from uni_db import Uni\ndb = Uni.temporary()\nsession = db.session()\n"
        self.assertTrue(
            guard.typed_call_errors(
                setup + 'session.locy_with("program").with_config({"timeout_secs": 60})'
            )
        )
        self.assertEqual(
            [],
            guard.typed_call_errors(
                setup + 'session.locy_with("program").with_config({"timeout": 60})'
            ),
        )
        self.assertEqual(
            [],
            guard.typed_call_errors(
                "from uni_db import LocyConfig\nconfig = LocyConfig(timeout_secs=60)"
            ),
        )
        self.assertTrue(
            guard.typed_call_errors(
                setup
                + 'session.locy_with("program").with_config({"invented_key": True})'
            )
        )

    def test_named_locy_config_across_notebook_cells(self):
        env, dicts = {}, {}
        guard.typed_call_errors(
            'from uni_db import Uni\ndb = Uni.temporary()\nsession = db.session()\nconfig = {"timeout_secs": 60}',
            env,
            dicts,
        )
        self.assertTrue(
            guard.typed_call_errors(
                'session.locy_with("program").with_config(config)', env, dicts
            )
        )
        guard.typed_call_errors('config = {"timeout": 60}', env, dicts)
        self.assertEqual(
            [],
            guard.typed_call_errors(
                'session.locy_with("program").with_config(config)', env, dicts
            ),
        )

    def test_qualified_module_locy_config(self):
        code = 'import uni_db as uni\ndb = uni.Uni.temporary()\nsession = db.session()\nsession.locy_with("program").with_config({"timeout_secs": 60})'
        self.assertTrue(guard.typed_call_errors(code))
        self.assertEqual(
            [], guard.typed_call_errors(code.replace('"timeout_secs"', '"timeout"'))
        )

    def test_semiconductor_notebook_rejects_original_bad_key(self):
        import json

        path = (
            guard.ROOT
            / "website/docs/examples/python/locy_semiconductor_yield_excursion.ipynb"
        )
        notebook = json.loads(path.read_text())
        env, dicts, errors = {}, {}, []
        for cell in notebook["cells"]:
            if cell["cell_type"] == "code":
                original = "".join(cell["source"]).replace(
                    "'timeout':", "'timeout_secs':"
                )
                errors.extend(guard.typed_call_errors(original, env, dicts))
        self.assertTrue(any("timeout_secs" in error for error in errors))

    def test_other_package_is_not_inferred_as_uni(self):
        self.assertEqual(
            [],
            guard.typed_call_errors(
                "from uni_pydantic import Session\nsession = Session(db)\nsession.add(model)"
            ),
        )

    def test_config_field_removal_is_detected(self):
        source = (guard.ROOT / "website/docs/reference/configuration.md").read_text()
        self.assertEqual([], guard.config_declaration_errors(source))
        self.assertTrue(
            guard.config_declaration_errors(
                source.replace("    pub flush_stream_timeout: Duration,", "")
            )
        )
        self.assertTrue(
            guard.config_declaration_errors(
                source.replace("pub parallelism: usize,", "pub parallelism: bool,")
            )
        )

    def test_rust_locy_result_and_raw_program(self):
        self.assertTrue(
            guard.rust_locy_errors("for (name, rows) in &result.derived { }")
        )
        self.assertTrue(guard.rust_locy_errors('result.derived().get("rule")'))
        self.assertEqual(
            [], guard.rust_locy_errors('result.derived_rules().await?.get("rule")')
        )
        self.assertTrue(
            guard.rust_locy_errors(
                'let program = r#"CREATE RULE r AS\\nMATCH (n)\\nYIELD KEY n"#;'
            )
        )
        self.assertEqual(
            [],
            guard.rust_locy_errors(
                'let program = r#"CREATE RULE r AS\nMATCH (n)\nYIELD KEY n"#;'
            ),
        )

    def test_black_book_and_notebooks_are_checked(self):
        paths = guard.live_docs()
        self.assertIn(guard.ROOT / "docs/UNI_BLACK_BOOK.md", paths)
        self.assertTrue(any(p.suffix == ".ipynb" for p in paths))

    def test_what_is_no_live_document_is_left_out(self):
        live = [
            "docs/UNI_BLACK_BOOK.md",
            "skills/uni-db/references/a.md",
            "website/docs/a.ipynb",
            "website/docs/b.md",
        ]
        other = [
            "docs/another.md",
            "skills/uni-db-workspace/a.md",  # beside the skill, not in it
            "website/docs/a.py",
            "website/docs/plugins/loaders/a.md",
            "website/docs/release_notes/a.md",
        ]
        with tempfile.TemporaryDirectory() as made:
            base = Path(made)
            for name in live + other:
                (base / name).parent.mkdir(parents=True, exist_ok=True)
                (base / name).touch()
            found = [p.relative_to(base).as_posix() for p in guard.live_docs(base)]
        self.assertEqual(live, found)

    def test_install_lines_name_the_major_version(self):
        def wrong(text):
            return versions.wrong_install_lines("7.1.0", {"a.md": text})

        right = """
uni-db = "7"
    uni-db = { features = ["x"], version = "7.0" }
uni-db = "<uni-db version>"
In a `Cargo.toml`, `uni-db = "6"` never selects 7.x.
"""
        self.assertEqual([], wrong(right))
        old = 'text\nuni-db = "6"\nuni-db = { version = "=5.1", features = [] }\n'
        self.assertEqual(2, len(wrong(old)))
        self.assertIn("a.md:2: ", wrong(old)[0])
        self.assertIn("a.md:3: ", wrong(old)[1])
        self.assertEqual(1, len(wrong('uni-db = "70"\n')))
        self.assertEqual(1, len(wrong("no such line")))

    def test_names_in_backticks_are_checked_against_the_code(self):
        words = {"StorageManager", "publish_cut", "__key_dt_", "fork_point_eid_hwm"}
        right = """
`StorageManager::publish_cut()` and `__key_dt_{property}`, `__key_dt_*`, `_eid_hwm`,
``StorageManager``, one word such as `push` or `Node`, plain not_in_backticks,
`docs/some_old_file.md`
```rust
fn sketch_of_a_block() {}
```
"""
        self.assertEqual([], guard.internal_symbol_errors({"a.md": right}, words, ""))
        wrong = "text\n`StorageManager::gone_name` `GoneType` `__gone_by_{x}` `*_gone_too`\n"
        errors = guard.internal_symbol_errors({"a.md": wrong}, words, "")
        self.assertEqual(4, len(errors))
        self.assertIn("a.md:2: `gone_name` is not in the code", errors[0])

    def test_an_exception_needs_a_reason_and_a_use(self):
        def errors(listing, text="`gone_name`"):
            return guard.internal_symbol_errors({"a.md": text}, {"is_here"}, listing)

        self.assertEqual([], errors("# comment\n\ngone_name: of another library\n"))
        self.assertIn("has no reason", errors("gone_name:  \n")[0])
        self.assertIn("has no reason", errors("gone_name\n")[0])
        self.assertIn("twice", errors("gone_name: a\ngone_name: b\n")[0])
        unused = "gone_name: a\nis_here: b\n"
        self.assertIn(
            "`is_here` needs no exception", errors(unused, "`gone_name`, `is_here`")[0]
        )

    def test_a_comment_does_not_make_a_name_exist(self):
        source = """
// gone_in_line
/* gone_in_block */
/// [`gone_in_doc`]
fn is_here() { let url = "https://host/in_string"; let raw = r#"a "in_raw" // b"#; }
"""
        words = guard.rust_words(source)
        self.assertLessEqual({"is_here", "in_string", "in_raw"}, words)
        self.assertFalse({w for w in words if w.startswith("gone")})

    def test_internals_documents_name_something(self):
        for name in guard.INTERNALS:
            named = guard.named_symbols((guard.ROOT / name).read_text())
            self.assertGreater(len(named), 100, name)
        self.assertIn("StorageManager", guard.source_words())


if __name__ == "__main__":
    unittest.main()
