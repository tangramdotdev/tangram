import unittest

from tangram.client import Client
from tangram.http import Body, Response
from tangram.process import State


class ProcessGetTests(unittest.IsolatedAsyncioTestCase):
    async def test_get_verifies_the_returned_process_id(self):
        client = Client()
        process = "pcs_00081061050r3gg28a1c60t3gf20"
        data = {"id": process}

        async def send_with_retry(request):
            return Response(
                200,
                {"content-type": "application/json"},
                Body.json({"data": data, "permissions": []}),
            )

        client.send_with_retry = send_with_retry
        output = await client.get_process(process)
        self.assertEqual(output["data"]["id"], process)
        data["id"] = "pcs_00081061050r3gg28a1c60t3gf21"
        with self.assertRaisesRegex(ValueError, "wrong id"):
            await client.get_process(process)
        del data["id"]
        with self.assertRaisesRegex(ValueError, "wrong id"):
            await client.get_process(process)

    def test_named_process_children_roundtrip_through_handles(self):
        data = {
            "cached": True,
            "process": {
                "name": {"custom": "compile", "path": "src/main.ts"},
                "node": "pcs_00081061050r3gg28a1c60t3gf20",
            },
        }
        child = State.child_from_data(data)
        self.assertEqual(State.child_to_data(child), data)
