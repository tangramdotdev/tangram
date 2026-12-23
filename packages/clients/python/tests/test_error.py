import unittest

from tangram.error import Error, ErrorData


class ErrorTests(unittest.TestCase):
    def test_named_source(self):
        data: ErrorData = {
            "source": {
                "name": {"custom": "compile", "path": "src/main.ts"},
                "node": {"message": "failed"},
            }
        }
        self.assertEqual(Error.from_data(data).to_data(), data)
        self.assertEqual(Error.Data.without_location(data), data)
