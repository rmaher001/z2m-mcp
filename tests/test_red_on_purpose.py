import unittest


class Red(unittest.TestCase):
    def test_red_on_purpose(self):
        self.fail("red on purpose: this pull request must be refused")
