"""Checkin and checkout results from progress streams."""

import json
import unittest
from unittest.mock import patch

import tangram as tg

FILE = "fil_010000000000000000000000000000000000000000000000000000"
ROOT = "dir_010000000000000000000000000000000000000000000000000000"
CHECKIN = {"options": {}, "path": "/source", "updates": []}
CHECKOUT = {"nodes": [tg.Referent(FILE)]}


def response(text):
    return tg.Response(200, {"content-type": "text/event-stream"}, text)


class CheckinCheckoutTests(unittest.IsolatedAsyncioTestCase):
    async def test_checkin_preserves_the_artifact_referent(self):
        artifact = tg.Referent(FILE, {"id": ROOT, "path": "a b"})
        stream = response(
            'event: log\ndata: {"message":"working"}\n\n'
            f'event: output\ndata: {{"artifact":"{artifact.to_data_string()}"}}\n\n'
        )
        with patch.object(tg.client, "send_with_retry", return_value=stream):
            self.assertEqual(await tg.checkin(CHECKIN), {"artifact": artifact})

    async def test_checkout_returns_paths_in_order(self):
        client = tg.Client()
        artifact = tg.Referent(FILE, {"id": ROOT, "path": "a b"})
        stream = response('event: output\ndata: {"paths":["/b","/a"]}\n\n')
        with patch.object(client, "send_with_retry", return_value=stream) as send:
            paths = await tg.checkout(
                {
                    "nodes": [artifact, tg.Referent(ROOT)],
                    "extension": None,
                    "path": None,
                },
                client=client,
            )
        self.assertEqual(paths, ["/b", "/a"])
        request = send.call_args.args[0]
        self.assertEqual(
            json.loads(await request.body.collect()),
            {"nodes": [artifact.to_data_string(), ROOT]},
        )

    async def test_the_last_event_must_be_an_output(self):
        stream = response(
            'event: output\ndata: {"paths":["/a"]}\n\n'
            'event: log\ndata: {"message":"waiting"}\n\n'
        )
        with patch.object(
            tg.client, "send_with_retry", side_effect=[response(""), stream]
        ):
            with self.assertRaisesRegex(ValueError, "stream ended without output"):
                await tg.checkin(CHECKIN)
            with self.assertRaisesRegex(ValueError, "stream ended without output"):
                await tg.checkout(CHECKOUT)

    async def test_an_error_after_an_output_propagates(self):
        stream = response(
            'event: output\ndata: {"paths":["/a"]}\n\n'
            'event: error\ndata: {"message":"checkout failed"}\n\n'
        )
        with patch.object(tg.client, "send_with_retry", return_value=stream):
            with self.assertRaisesRegex(tg.Error, "checkout failed"):
                await tg.checkout(CHECKOUT)

    def test_checkin_source_dependencies(self):
        for name in ("source_dependencies", "local_dependencies", "localDependencies"):
            self.assertEqual(
                tg.Checkin.Arg.to_json(
                    {**CHECKIN, "options": {name: False, "watch": None}}
                ),
                {"options": {"source_dependencies": False}, "path": "/source"},
            )
        with self.assertRaisesRegex(ValueError, "may not both be set"):
            tg.Checkin.Arg.to_json(
                {
                    **CHECKIN,
                    "options": {
                        "source_dependencies": True,
                        "local_dependencies": False,
                    },
                }
            )
