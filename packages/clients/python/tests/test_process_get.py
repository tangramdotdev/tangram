import unittest

from tangram.client import Client
from tangram.http import Body, Response
from tangram.process import Outcome, State


class ProcessGetTests(unittest.IsolatedAsyncioTestCase):
    async def test_get_verifies_the_returned_process_id(self):
        client = Client()
        process = "pcs_00081061050r3gg28a1c60t3gf20"
        data = {"id": process}

        async def send(request):
            return Response(
                200,
                {"content-type": "application/json"},
                Body.json({"data": data, "permissions": []}),
            )

        client.send = send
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

    def test_process_object_ancestors(self):
        process = "pcs_00081061050r3gg28a1c60t3gf20"
        data = {
            "error": "err_failure",
            "exit": 1,
            "output": [{"kind": "object", "value": "dir_result"}],
        }
        state = State.from_data(
            {
                **data,
                "command": "cmd_source",
                "created_at": 0,
                "host": "test",
                "id": process,
                "log": "blb_log",
                "status": "finished",
            }
        )
        self.assertEqual(state["log"]._ancestors(), [process])
        outcome = Outcome.from_data(data, process)
        for value in (state, outcome):
            self.assertEqual(value["error"]._ancestors(), [process])
            self.assertEqual(value["output"][0]._ancestors(), [process])
        self.assertEqual(Outcome.to_data(outcome), data)
