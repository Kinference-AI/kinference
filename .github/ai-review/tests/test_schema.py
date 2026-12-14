import unittest

from aireview.schema import extract


class ExtractTest(unittest.TestCase):
    def test_strips_a_code_fence(self):
        self.assertEqual(extract('```json\n{"a": 1}\n```'), {"a": 1})

    def test_rejects_text_without_an_object(self):
        with self.assertRaises(ValueError):
            extract("no review")


if __name__ == "__main__":
    unittest.main()
