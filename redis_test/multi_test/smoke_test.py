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

    # In multiple nodes context, verify basic mysql query can work on all nodes
    def test_set_get(self):
        i = 0
        for conn in self.connections.values():
            conn.set(f"a{i}", f"b{i}")
            res = conn.get(f"a{i}")
            assert (res == f"b{i}")
            i += 1

    def clean_up(self):
        cleanup_common(self)


if __name__ == "__main__":
    test_root_dir = os.path.dirname(os.path.dirname(
        os.path.dirname(os.path.abspath(__file__))))
    file_name = os.path.splitext(os.path.basename(__file__))[0]

    test_prep(SmokeTest, test_root_dir, file_name, num_nodes=3)
    test_run(SmokeTest, test_root_dir)
