import unittest
import logging
from test_lib import *

# Before running the tests, we need to run
# "sudo /bin/python3 ~/eloq_test/Setup.py install"


class SmokeTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        test_root_dir = os.path.dirname(os.path.dirname(
            os.path.dirname(os.path.abspath(__file__))))
        setup_common(cls, test_root_dir,
                     txlog_service_list="127.0.0.1:9000", txlog_replica_num=1)

    # In single node context, verify basic redis query can work
    def test_set_get(self):
        try:
            self.conn.set("a", "b")
            res = self.conn.get("a")
            assert (res == "b")

        except Error as err:
            logging.error(f"Error executing query on connection: {err}")

    def clean_up(self):
        cleanup_common(self)


if __name__ == "__main__":
    test_root_dir = os.path.dirname(os.path.dirname(
        os.path.dirname(os.path.abspath(__file__))))
    file_name = os.path.splitext(os.path.basename(__file__))[0]
    test_prep(SmokeTest, test_root_dir, file_name, num_nodes=1)
    test_run(SmokeTest, test_root_dir)
