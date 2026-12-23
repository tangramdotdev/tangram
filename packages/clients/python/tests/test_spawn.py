"""Process command paths in spawn requests."""

import unittest

import tangram as tg
from tangram.client.process.spawn import Arg
from tangram.process.spawn import (
    _command_from_arg,
    _spawn_arg_from_resolved_with_sandbox,
)


class SpawnTests(unittest.IsolatedAsyncioTestCase):
    def test_command_id(self):
        node = "cmd_child"
        arg = {"node": node, "ancestors": ["cmd_parent"]}
        for command in (node, arg, tg.Command.with_id(node, ancestors=["cmd_parent"])):
            data = Arg.to_json({"command": command})["command"]
            self.assertEqual(data, node if isinstance(command, str) else arg)
            handle = _command_from_arg(data)
            self.assertEqual(handle.id, node)
            self.assertEqual(
                handle._ancestors(), [] if isinstance(command, str) else ["cmd_parent"]
            )

    async def test_inline_command(self):
        executable = tg.File.with_id("fil_exe", ancestors=["dir_root", "dir_bin"])
        arg = tg.File.with_id("fil_arg", ancestors=["dir_args"])
        env = tg.File.with_id("fil_env", ancestors=["dir_env"])
        stdin = tg.Blob.with_id("blb_input", ancestors=["fil_input"])
        _, state = await _spawn_arg_from_resolved_with_sandbox(
            {
                "args": [arg, tg.File.with_id("fil_arg")],
                "env": {"INPUT": env},
                "executable": executable,
                "stdin": stdin,
            },
            {},
            None,
        )
        command = Arg.to_json(state)["command"]
        expected = {
            "blb_input": ["fil_input"],
            "fil_arg": ["dir_args"],
            "fil_env": ["dir_env"],
            "fil_exe": ["dir_root", "dir_bin"],
        }
        self.assertEqual(command["ancestors"], expected)
        local = _command_from_arg(command)
        for child in local._children():
            self.assertEqual(child._ancestors(), expected[child.id])
        self.assertNotIn("ancestors", local.to_data()["value"])

    async def test_inline_command_without_paths(self):
        _, state = await _spawn_arg_from_resolved_with_sandbox(
            {"executable": "sh"}, {}, None
        )
        self.assertNotIn("ancestors", Arg.to_json(state)["command"])
