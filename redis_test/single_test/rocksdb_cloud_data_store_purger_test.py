import unittest
import logging
from test_lib import *
import time
import timeout_decorator
import threading

# Before running the tests, we need to run
# "sudo /bin/python3 ~/eloq_test/Setup.py install"


class RocksDBCloudDataStorePurgerTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        test_root_dir = os.path.dirname(os.path.dirname(
            os.path.dirname(os.path.abspath(__file__))))
        setup_common(cls, test_root_dir, txlog_service_list="127.0.0.1:9000", txlog_replica_num=1, enable_wal=False, enable_kv=True)

    def stop_all_nodes(self) -> None:
        for instance in self.cluster.database_instances.values():
            instance.stop()

    def start_all_nodes(self) -> None:
        # start database instance
        for instance in self.cluster.database_instances.values():
            if not instance.check_started():
                logging.info(f"starting nodes")
                instance.restart()
        self.wait_all_nodes_online()

    def wait_connections_ready(self):
        for c in self.connections:
            while True:
                try:
                    res = self.connections[c].ping()
                    self.assertTrue(res)
                    logging.info(f"connectted to node {c}")
                    break
                except redis.exceptions.ConnectionError:
                    logging.info(f"wait for connectting to node {c}")
                    time.sleep(2)
                    continue

    def wait_all_nodes_online(self):
        for c in self.connections:
            while True:
                try:
                    res = self.connections[c].get("k1")
                    if res is None or res == "v1":
                        logging.info(f"connectted to node {c}")
                        break
                    time.sleep(1)
                except redis.exceptions.ResponseError:
                    logging.info(f"wait for connectting to node {c}")
                    time.sleep(2)
                    pass
                except redis.exceptions.ConnectionError:
                    logging.info(f"wait for connectting to node {c}")
                    time.sleep(2)
                    continue

    # In single node context, verify basic redis query can work
    def test_set_get(self):
        try:
            self.conn.set("a", "b")
            res = self.conn.get("a")
            assert (res == "b")

        except Error as err:
            logging.error(f"Error executing query on connection: {err}")

    def do_set(self, node_id: int, prefix: str, key_from: int, key_end: int):
        conn = self.cluster.database_instances[node_id].get_connection(60)
        for i in range(key_from, key_end):
            conn.set(f"{prefix}_key{i}", f"{prefix}_value{i}")

    def write_data(self, node_id: int, prefix: str, key_from: int, key_end: int,
                   thread_count: int = 4):
        count_per_thread = (key_end-key_from)//thread_count + 1
        threads = []
        k_from = key_from
        for i in range(thread_count):
            k_end = min(k_from+count_per_thread, key_end)
            threads.append(threading.Thread(target=self.do_set,
                                            args=(node_id, prefix, k_from, k_end)))
            threads[i].start()
            k_from += count_per_thread
            if k_end == key_end:
                break
        for t in threads:
            t.join()

    def check_data(self, node_id: int, prefix: str, key_from: int, key_end: int):
        conn = self.connections[node_id]
        for i in range(key_from, key_end):
            res = conn.get(f"{prefix}_key{i}")
            self.assertEqual(res, f"{prefix}_value{i}")

    @timeout_decorator.timeout(20*60)
    def test_purge(self):
        logging.info(
            "Start RocksDBCloudDataStorePurgerTest.test_purge")
        self.wait_connections_ready()
        logging.info("Connections ready, now writing data")
        self.write_data(1, "test_purge", 0, 500000)
        logging.info("Data written, now checking data")
        self.check_data(1, "test_purge", 0, 500000)
        logging.info("Data checked, waiting 60 seconds to make sure that purger will be triggered")
        time.sleep(60)
        logging.info("Restarting nodes to trigger purger")
        self.stop_all_nodes()
        self.start_all_nodes()
        self.wait_connections_ready()
        logging.info("Nodes restarted, now checking data again")
        self.check_data(1, "test_purge", 0, 500000)
        logging.info("Data checked after restart")

    def clean_up(self):
        cleanup_common(self)


if __name__ == "__main__":
    test_root_dir = os.path.dirname(os.path.dirname(
        os.path.dirname(os.path.abspath(__file__))))
    file_name = os.path.splitext(os.path.basename(__file__))[0]
    test_prep(RocksDBCloudDataStorePurgerTest, test_root_dir, file_name, num_nodes=1)
    # Check if the storage engine is type of EloqDssRocksdbCloudS3
    if RocksDBCloudDataStorePurgerTest.storage != KVStore.EloqDssRocksdbCloudS3:
        logging.error("This test is only for storage eloqdss-rocksdb-cloud-s3.")
        exit(1)
    test_run(RocksDBCloudDataStorePurgerTest, test_root_dir, need_start_eloqdss_server=False)
