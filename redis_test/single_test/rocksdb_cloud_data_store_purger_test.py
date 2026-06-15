import unittest
import logging
from test_lib import *
import time
import timeout_decorator
import threading
import subprocess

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

    def start_all_nodes(self, run_purger=True) -> None:
        # start database instance
        for instance in self.cluster.database_instances.values():
            if not instance.check_started():
                logging.info(f"starting nodes")
                instance.restart(run_purger)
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

    def do_set(self, node_id: int, prefix: str, key_from: int, key_end: int):
        conn = self.cluster.database_instances[node_id].get_connection(180)
        for i in range(key_from, key_end):
            large_value = self._generate_expected_value(prefix, i)
            conn.set(f"{prefix}_key{i}", large_value)

    def _generate_expected_value(self, prefix: str, i: int) -> str:
        """Generate the expected value for a given key index."""
        # Generate larger text value for 512MB total data size with 500k rows
        # Target: ~1KB per value (512MB / 500,000 = ~1024 bytes)
        base_text = f"{prefix}_value{i}_"
        
        # Create varied patterns to resist compression
        # Use the key index to generate different but deterministic patterns
        patterns = [
            "ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789abcdefghijklmnopqrstuvwxyz",
            "ZYXWVUTSRQPONMLKJIHGFEDCBA9876543210zyxwvutsrqponmlkjihgfedcba",
            "AaBbCcDdEeFfGgHhIiJjKkLlMmNnOoPpQqRrSsTtUuVvWwXxYyZz0123456789",
            "9Z8Y7X6W5V4U3T2S1R0Q9P8O7N6M5L4K3J2I1H0G9F8E7D6C5B4A3Z2Y1X0W",
            "Lorem ipsum dolor sit amet consectetur adipiscing elit sed do eiusmod",
            "The quick brown fox jumps over the lazy dog 0123456789 ABCDEFGHIJ",
            "Pack my box with five dozen liquor jugs and test data for purging",
            "Sphinx of black quartz judge my vow and validate this test data"
        ]
        
        # Select pattern based on key index to ensure variety
        pattern = patterns[i % len(patterns)]
        
        # Add key-specific variations to make each value unique
        key_suffix = f"_{i:06d}_{i*7:08x}_{i*13:08x}_"
        
        # Combine base text with key suffix
        combined_base = base_text + key_suffix
        
        # Calculate how many repetitions needed for ~1KB
        target_size = 1024
        repetitions_needed = (target_size - len(combined_base)) // len(pattern) + 1
        
        # Generate the value with repetitions
        large_value = combined_base + pattern * repetitions_needed
        
        # Trim to exact target size if needed
        if len(large_value) > target_size:
            large_value = large_value[:target_size]
        
        # Ensure minimum size by padding if needed
        while len(large_value) < target_size:
            large_value += f"_{i%10}"
        
        return large_value

    def write_data(self, node_id: int, prefix: str, key_from: int, key_end: int,
                   thread_count: int = 8, run_purger_during_write: bool = False):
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
        
        # Run purger command 2 times during data writing if requested
        if run_purger_during_write:
            # Wait for some data to be written, then run first purger
            time.sleep(35)  # Give time for some data to be written
            logging.info("Running purger command #1 during data writing")
            self.run_purger_command()
            
            # Wait a bit more, then run second purger
            time.sleep(70)  # Give time for more data to be written
            logging.info("Running purger command #2 during data writing")
            self.run_purger_command()
        
        for t in threads:
            t.join()

    def check_data(self, node_id: int, prefix: str, key_from: int, key_end: int):
        conn = self.connections[node_id]
        for i in range(key_from, key_end):
            res = conn.get(f"{prefix}_key{i}")
            expected_value = self._generate_expected_value(prefix, i)
            self.assertEqual(res, expected_value)

    def check_data_parallel(self, node_id: int, prefix: str, key_from: int, key_end: int, thread_count: int = 8):
        """Check data in parallel using multiple threads to improve speed."""
        count_per_thread = (key_end - key_from) // thread_count + 1
        threads = []
        results = [None] * thread_count
        k_from = key_from
        
        def check_data_worker(thread_id, start_key, end_key):
            try:
                conn = self.connections[node_id]
                for i in range(start_key, end_key):
                    res = conn.get(f"{prefix}_key{i}")
                    expected_value = self._generate_expected_value(prefix, i)
                    self.assertEqual(res, expected_value)
                results[thread_id] = True
            except Exception as e:
                results[thread_id] = e
        
        for i in range(thread_count):
            k_end = min(k_from + count_per_thread, key_end)
            threads.append(threading.Thread(target=check_data_worker,
                                            args=(i, k_from, k_end)))
            threads[i].start()
            k_from += count_per_thread
            if k_end == key_end:
                break
        
        # Wait for all threads to complete
        for t in threads:
            t.join()
        
        # Check if any thread failed
        for i, result in enumerate(results):
            if result is not True:
                if isinstance(result, Exception):
                    raise result
                else:
                    raise Exception(f"Thread {i} failed with unknown error")

    def run_purger_command(self):
        """Run eloq_purger_command_s3 with parameters from configuration file."""
        # Read configuration from storage.cnf
        storage_cnf_path = f"{self.test_root_dir}/storage.cnf"
        
        bucket_prefix = read_config(storage_cnf_path, "rocksdb_cloud_bucket_prefix=")
        bucket_name = read_config(storage_cnf_path, "rocksdb_cloud_bucket_name=")
        s3_endpoint = read_config(storage_cnf_path, "rocksdb_cloud_s3_endpoint_url=")
        try:
            object_path = read_config(storage_cnf_path, "rocksdb_cloud_object_path=")
        except:
            object_path = None
        if object_path is None:
            object_path = f"rocksdb_cloud"
        aws_access_key = read_config(storage_cnf_path, "aws_access_key_id=")
        aws_secret_key = read_config(storage_cnf_path, "aws_secret_key=")
        
        # Construct S3 URL: endpoint/bucket_prefix+bucket_name/dss/
        s3_url = f"{s3_endpoint}/{bucket_prefix}{bucket_name}/{object_path}/ds_0/"
        
        # Build the command
        # make sure eloq_purger_command_s3 is in the path
        # in the docker container, the path is /usr/local/bin/eloq_purger_command_s3
        command = [
            f"eloq_purger_command_s3",
            f"--s3_url={s3_url}",
            f"--aws_access_key={aws_access_key}",
            f"--aws_secret_key={aws_secret_key}",
            f"--cloudmanifest_retention_ms=10000" # 10 seconds for quick test for cloud manifest purger
        ]
        
        logging.info(f"Running purger command: {' '.join(command)}")
        
        # Execute the command
        try:
            result = subprocess.run(command, capture_output=True, text=True, timeout=300)
            if result.returncode == 0:
                logging.info("Purger command executed successfully")
                if result.stdout:
                    logging.info(f"Purger stdout: {result.stdout}")
                    logging.info(f"Purger stderr: {result.stderr}")
                    # print the content of the file eloq_purger_log/LOG
                    with open("eloq_purger_log/LOG", "r") as f:
                        logging.info(f"Purger log: {f.read()}")
            else:
                logging.error(f"Purger command failed with return code {result.returncode}")
                if result.stderr:
                    logging.error(f"Purger stderr: {result.stderr}")
                if result.stdout:
                    logging.error(f"Purger stdout: {result.stdout}")
        except subprocess.TimeoutExpired:
            logging.error("Purger command timed out after 5 minutes")
        except Exception as e:
            logging.error(f"Error running purger command: {e}")

    @timeout_decorator.timeout(60 * 60)
    def test_purge(self):
        logging.info(
            "Start RocksDBCloudDataStorePurgerTest.test_in_process_purge")
        self.wait_connections_ready()
        logging.info("Connections ready, now writing data with purger commands during write")
        self.write_data(1, "test_purge", 0, 500000, thread_count=8)
        logging.info("Data written, waiting 180 seconds to make sure that purger will be triggered and checkpoint will be done")
        time.sleep(180)
        logging.info("Restarting nodes to trigger purger")
        # use use_kill=False to wait for checkpoint to be done
        self.stop_all_nodes()
        self.start_all_nodes()
        self.wait_connections_ready()
        logging.info("Nodes restarted, now checking data in parallel")
        self.check_data_parallel(1, "test_purge", 0, 500000, thread_count=8)
        logging.info("Data checked after restart")
        logging.info("Stopping nodes")
        self.stop_all_nodes()
        logging.info("Nodes stopped")
        logging.info("Starting RocksDBCloudDataStorePurgerTest.test_purge_command")
        self.start_all_nodes(run_purger=False)
        self.wait_connections_ready()
        logging.info("Nodes started with purger disabled")
        logging.info("Writing data with purger commands during write")
        self.write_data(1, "test_purge", 500000, 1000000, thread_count=8, run_purger_during_write=True)
        logging.info("Data written, waiting 180 seconds for checkpoint to be done")
        time.sleep(180)
        logging.info("Run eloq_purger_command to purge data")
        self.run_purger_command()
        logging.info("Stopping nodes")
        self.stop_all_nodes()
        logging.info("Nodes stopped")
        logging.info("Starting nodes with purger disabled")
        self.start_all_nodes(run_purger=False)
        self.wait_connections_ready()
        logging.info("Waiting 70 seconds for rocksdb compaction to be done")
        time.sleep(70)
        logging.info("Run eloq_purger_command to purge data")
        self.run_purger_command()
        logging.info("Checking all data in parallel after purger command")
        self.check_data_parallel(1, "test_purge", 0, 1000000, thread_count=8)
        logging.info("Data checked after purger command")

    def clean_up(self):
        cleanup_common(self)

if __name__ == "__main__":
    test_root_dir = os.path.dirname(os.path.dirname(
        os.path.dirname(os.path.abspath(__file__))))
    file_name = os.path.splitext(os.path.basename(__file__))[0]
    test_prep(RocksDBCloudDataStorePurgerTest, test_root_dir, file_name, num_nodes=1)
    # Check if the storage engine is type of EloqDssRocksdbCloudS3
    if RocksDBCloudDataStorePurgerTest.storage != KVStore.EloqDssRocksdbCloudS3:
        logging.info("Skip, this test is only for storage eloqdss-rocksdb-cloud-s3.")
        sys.exit()

    test_run(RocksDBCloudDataStorePurgerTest, test_root_dir, need_start_eloqdss_server=False)
