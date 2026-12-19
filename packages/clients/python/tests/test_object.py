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
