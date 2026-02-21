import unittest
import logging
import time
import os
import signal
from test_lib import *


class DirtyMemoryCkptTest(unittest.TestCase):
    """Test that dirty memory size threshold triggers checkpoint automatically.
    
    This test validates:
    1. Checkpoint is triggered when dirty memory exceeds size threshold
    2. Data persists after restart (proving checkpoint happened via dirty memory trigger)
    
    To isolate dirty memory trigger from interval-based checkpoint:
    - checkpointer_interval is set to 86400 seconds (1 day) to disable interval checkpoint
    - dirty memory size threshold is set to a low value to trigger quickly
    """

    # Test configuration - low threshold to trigger checkpoint quickly
    CHECKPOINTER_INTERVAL = 86400  # 1 day - effectively disables interval checkpoint
    DIRTY_MEMORY_CHECK_INTERVAL = 100  # Check every 100 AdjustDataKeyStats calls
    DIRTY_MEMORY_SIZE_THRESHOLD_MB = 5  # 5MB threshold
    MIN_CKPT_REQUEST_INTERVAL = 1  # 1 second - allow frequent checkpoint requests for test
    
    # Data to write - ~10MB to exceed 5MB threshold
    NUM_KEYS = 5000
    VALUE_SIZE = 1024  # 1KB per key = ~10MB total

    @classmethod
    def setUpClass(cls):
        test_root_dir = os.path.dirname(os.path.dirname(
            os.path.dirname(os.path.abspath(__file__))))
        
        # Setup with custom dirty memory thresholds
        # Use checkpointer_interval=86400 (1 day) to disable interval-based checkpoint
        # so the only reason for checkpoint is dirty memory trigger
        dirty_memory_config = {
            'checkpointer_interval': cls.CHECKPOINTER_INTERVAL,
            'dirty_memory_check_interval': cls.DIRTY_MEMORY_CHECK_INTERVAL,
            'dirty_memory_size_threshold_mb': cls.DIRTY_MEMORY_SIZE_THRESHOLD_MB,
            'checkpointer_min_ckpt_request_interval': cls.MIN_CKPT_REQUEST_INTERVAL
        }
        
        setup_common(
            cls, 
            test_root_dir,
            txlog_service_list="127.0.0.1:9000", 
            txlog_replica_num=1,
            enable_wal=False,
            enable_kv=True,
            dirty_memory_config=dirty_memory_config
        )

    def test_dirty_memory_size_triggers_ckpt(self):
        """Test that dirty memory size threshold triggers checkpoint.
        
        This test:
        1. Writes ~10MB of data (exceeds 5MB threshold)
        2. Waits for dirty memory check to trigger checkpoint
        3. Kills node abruptly (no graceful shutdown)
        4. Restarts node and verifies data persists
        """
        logging.info("Starting test_dirty_memory_size_triggers_ckpt")
        
        # Write data to exceed dirty memory threshold
        logging.info(f"Writing {self.NUM_KEYS} keys with {self.VALUE_SIZE} byte values")
        value = "x" * self.VALUE_SIZE
        for i in range(self.NUM_KEYS):
            key = f"dirty_ckpt_key_{i}"
            self.conn.set(key, value)
        logging.info("Data write complete")
        
        # Wait for dirty memory check to run and trigger checkpoint
        # With dirty_memory_check_interval=100, it should trigger within a few seconds
        wait_time = 30
        logging.info(f"Waiting {wait_time} seconds for dirty memory checkpoint")
        time.sleep(wait_time)
        
        # Kill node abruptly (no graceful shutdown) to ensure checkpoint was triggered
        # If checkpoint didn't happen, data will be lost after restart
        logging.info("Killing node abruptly to test checkpoint persistence")
        self.stop_all_nodes()
        
        # Restart node without bootstrap
        logging.info("Restarting node without bootstrap")
        self.start_all_nodes()
        
        # Verify data persists (proves checkpoint happened)
        logging.info("Verifying data persistence after restart")
        errors = []
        for i in range(self.NUM_KEYS):
            key = f"dirty_ckpt_key_{i}"
            actual_value = self.conn.get(key)
            if actual_value != value:
                errors.append(f"Key {key} mismatch: expected {len(value)} bytes, got {len(actual_value) if actual_value else 'None'} bytes")
                if len(errors) >= 5:  # Limit error reporting
                    break
        
        if errors:
            logging.error(f"Data verification failed with {len(errors)} errors:")
            for err in errors:
                logging.error(f"  {err}")
            self.fail("Data was not persisted - checkpoint did not trigger via dirty memory")
        
        logging.info("All data verified successfully - checkpoint triggered by dirty memory")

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

    def clean_up(self):
        cleanup_common(self)

if __name__ == "__main__":
    test_root_dir = os.path.dirname(os.path.dirname(
        os.path.dirname(os.path.abspath(__file__))))
    file_name = os.path.splitext(os.path.basename(__file__))[0]
    test_prep(DirtyMemoryCkptTest, test_root_dir, file_name, num_nodes=1)
    test_run(DirtyMemoryCkptTest, test_root_dir)
