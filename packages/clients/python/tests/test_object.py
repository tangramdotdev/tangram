"""Object storage through the HTTP client."""

import unittest

import tangram as tg
from tangram.client import Client
from tangram.http import Body, Response


class ObjectTests(unittest.IsolatedAsyncioTestCase):
    async def test_retry_batch_after_failure(self):
        client = Client()
        responses = iter(
            [
                Response(400, body=Body.json({"message": "batch rejected"})),
                Response(200),
            ]
        )

        async def send(request):
            return next(responses)

        client._send = send
        blobs = [tg.Blob.with_bytes(b"hello") for _ in range(2)]
        with self.assertRaisesRegex(tg.Error, "batch rejected"):
            await tg.Value.store(blobs, client)
        for blob in blobs:
            self.assertFalse(blob.state.stored)

        await tg.Value.store(blobs, client)
        for blob in blobs:
            self.assertTrue(blob.state.stored)

    async def test_cached_children_retain_ancestors(self):
        client = Client()
        gets = []
        reads = []

        async def get_object(id, **options):
            gets.append(options.get("ancestors", []))
            blob = "blb_branch" if id == "blb_root" else "blb_leaf"
            value = {"children": [{"blob": blob, "length": 1}]}
            return {"data": {"kind": "blob", "value": value}, "permissions": []}

        async def read(id, **options):
            reads.append(options.get("ancestors", []))
            return b""

        client.get_object = get_object
        client.read = read
        root = tg.Blob.with_id("blb_root")
        await root.children(client)
        (branch,) = await root.children(client)
        (leaf,) = await branch.children(client)
        wrapper = tg.Blob.with_object({"children": [{"blob": leaf, "length": 1}]})
        await wrapper.children(client)
        await leaf.read(client=client)
        await tg.Blob.with_id("blb_leaf").read(client=client)
        self.assertEqual(gets, [[], ["blb_root"]])
        self.assertEqual(reads, [["blb_root", "blb_branch"], []])

    async def test_graph_ancestors_exclude_file_pointer(self):
        client = Client()
        reads = []

        async def get_object(id, **options):
            if id == "gph_root":
                value = {"children": [{"graph": "gph_leaf", "count": 1}]}
            else:
                self.assertEqual(id, "gph_leaf")
                self.assertEqual(options["ancestors"], ["gph_root"])
                value = {"nodes": [{"kind": "file", "contents": "blb_contents"}]}
            return {"data": {"kind": "graph", "value": value}, "permissions": []}

        async def read(id, **options):
            reads.append(options.get("ancestors", []))
            return b""

        client.get_object = get_object
        client.read = read
        file = await tg.Graph.with_id("gph_root").get(0, client)
        self.assertIsInstance(file, tg.File)
        await file.read(client=client)
        self.assertEqual(reads, [["gph_root", "gph_leaf"]])

    async def test_regenerated_module_object_ancestors(self):
        client = Client()
        ancestors = ["dir_root", "gph_parent"]
        object_ = tg.Object.with_id("blb_leaf", ancestors=ancestors)

        async def get_object(id, **options):
            self.assertEqual(id, "blb_leaf")
            self.assertEqual(options["ancestors"], ancestors)
            return {"data": {"kind": "blob", "value": {"bytes": ""}}, "permissions": []}

        client.get_object = get_object
        await object_.children(client)
        self.assertEqual(object_.id, "blb_leaf")
