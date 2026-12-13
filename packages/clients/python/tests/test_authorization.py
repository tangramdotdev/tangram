"""Shared authorization token decoding cases."""

import gc
import json
import tracemalloc
import unittest
from pathlib import Path
from unittest import mock

import tangram as tg
from tangram import authorization


def fixtures():
    path = Path(__file__).parents[2] / "rust/fixtures/tokens.json"
    return json.loads(path.read_text())


def token(index):
    id = index.to_bytes(4, "little") + bytes(12)
    return authorization.encode_base32(
        bytes([0, 7, 1, 0b10, 0, 0, 1, 0, *id, 0, *bytes(64)])
    )


def retained(callback):
    # Measure the memory that remains allocated after running the callback.
    gc.collect()
    tracemalloc.start()
    try:
        callback()
        gc.collect()
        current, _ = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()

    return current


class AuthorizationTests(unittest.TestCase):
    def test_shared_token_decoding(self):
        for fixture in fixtures():
            parsed = authorization.Token.from_data(fixture["token"])
            self.assertEqual(parsed.to_data(), fixture["token"])
            self.assertEqual(parsed.secret_id, fixture["secret_id"])
            self.assertTrue(parsed.signature)
            body = parsed.body
            self.assertEqual(
                body,
                authorization.Body(
                    int(fixture["expires_at"]),
                    tuple(fixture["permissions"]),
                    fixture["resource"],
                    fixture.get("subject"),
                    fixture.get("sync"),
                    fixture.get("root"),
                ),
            )

    def test_normalization_keeps_the_latest_token_for_each_root(self):
        with_subject = [fixture for fixture in fixtures() if "subject" in fixture]
        entry = authorization.Entry(
            [
                authorization.Token.from_data(fixture["token"])
                for fixture in with_subject
            ]
        )
        entry.normalize()
        self.assertCountEqual(
            [token.to_data() for token in entry.authorization],
            [
                fixture["token"]
                for fixture in with_subject
                if fixture["expires_at"] != "1"
            ],
        )

    def test_malformed_tokens_are_opaque(self):
        token = fixtures()[0]["token"]
        for malformed in ["", "1", token[:40], f"1{token[1:]}", token.upper()]:
            parsed = authorization.Token.from_data(malformed)
            self.assertIsNone(parsed.body)
            self.assertEqual(parsed.to_data(), malformed)

    def test_replaced_tokens_release_parsed_tokens(self):
        child = tg.File.with_id(f"fil_01{'a' * 52}")
        parent = tg.Directory({"child": child})

        def replace():
            for index in range(10_000):
                child.state.tokens = {"local": [token(index)]}
                parent.state.collect_tokens()

        self.assertLess(retained(replace), 2 * 1024 * 1024)

    def test_cleared_tokens_release_parsed_tokens(self):
        child = tg.File.with_id(f"fil_01{'a' * 52}")
        parent = tg.Directory({"child": child})

        def clear():
            child.state.tokens = {"local": [token(index) for index in range(10_000)]}
            parent.state.collect_tokens()
            child.state.tokens = {}
            parent.state.collect_tokens()

        self.assertLess(retained(clear), 2 * 1024 * 1024)

    def test_structured_entries_round_trip_and_isolate_cloned_entries(self):
        data = {
            "local": [fixture["token"] for fixture in fixtures()],
            "remote": ["opaque-token"],
        }
        tokens = authorization.Tokens.from_data(data)
        self.assertEqual(tokens.to_data(), data)
        entry = tokens.get("local")
        cloned = tokens.clone()
        self.assertIs(cloned.get("local").authorization[0], entry.authorization[0])
        cloned.get("local").authorization.clear()
        self.assertEqual(tokens.to_data(), data)

    def test_handles_expose_structured_tokens_and_collect_current_data(self):
        fixture = fixtures()[0]
        file = tg.File.with_id(fixture["resource"])
        data = {"local": [fixture["token"]]}
        file.state.tokens = data
        self.assertEqual(
            file.state.tokens.get("local").authorization[0].body.resource,
            fixture["resource"],
        )
        self.assertEqual(file.state.collect_tokens().to_data(), data)
        file.state.tokens = {"remote": ["opaque-token"]}
        self.assertEqual(
            file.state.collect_tokens().to_data(), {"remote": ["opaque-token"]}
        )

    def test_collecting_tokens_decodes_none_and_derives_children_once(self):
        # Create directories whose entries hold more tokens than fit in a cache.
        def directory(locations):
            entries = {}
            for index in range(2_000):
                file = tg.File.with_id(f"fil_01{index:052}")
                file.state.tokens = {location: [token(index)] for location in locations}
                entries[f"f{index}"] = file
            return tg.Directory(entries)

        one = directory(["local"])
        three = directory(["local", "a", "b"])

        # Count the token decodes and the children derivations.
        counts = {"decodes": 0, "derivations": 0}
        from_data = authorization.Token.from_data.__func__
        children = tg.object.Object._children

        def counting_from_data(cls, data):
            counts["decodes"] += 1
            return from_data(cls, data)

        def counting_children(self):
            counts["derivations"] += 1
            return children(self)

        def collect(directory):
            counts["derivations"] = 0
            tokens = directory.state.collect_tokens()
            self.assertEqual(len(tokens.get("local").authorization), 2_000)
            return counts["derivations"]

        with (
            mock.patch.object(
                authorization.Token, "from_data", classmethod(counting_from_data)
            ),
            mock.patch.object(tg.object.Object, "_children", counting_children),
        ):
            first = collect(one)
            self.assertEqual(collect(one), first)
            self.assertEqual(collect(three), first)
        self.assertEqual(counts["decodes"], 0)


if __name__ == "__main__":
    unittest.main()
