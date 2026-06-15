import unittest
import logging
import time
import requests
import json
import os
from test_lib import *
import timeout_decorator
# Before running the tests, we need to run
# "sudo /bin/python3 ~/eloq_test/Setup.py install"


class BranchingSnapshotTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        test_root_dir = os.path.dirname(os.path.dirname(
            os.path.dirname(os.path.abspath(__file__))))
        setup_common(cls, test_root_dir, txlog_service_list="127.0.0.1:9000", txlog_replica_num=1, enable_wal=False, enable_kv=True, eloq_dss_branch_name="main")

    def stop_all_nodes(self) -> None:
        for instance in self.cluster.database_instances.values():
            instance.stop()

    def start_all_nodes(self) -> None:
        # start database instance
        for instance in self.cluster.database_instances.values():
            if not instance.check_started():
                self.assertNotEqual(self.branch_name, None)
                logging.info(f"starting nodes with branch name {self.branch_name}")
                instance.eloq_dss_branch_name = self.branch_name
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

    def setUp(self):
        """Set up test data for each test method"""
        self.data_set_0 = {
            "key1": "value1_dataset0",
            "key2": "value2_dataset0", 
            "key3": "value3_dataset0"
        }
        self.data_set_1 = {
            "key4": "value4_dataset1",
            "key5": "value5_dataset1",
            "key6": "value6_dataset1"
        }
        self.data_set_2 = {
            "key7": "value7_dataset2",
            "key8": "value8_dataset2",
            "key9": "value9_dataset2"
        }
        self.api_base_url = "http://127.0.0.1:17480/CcRpcService"
        self.snapshot_name = "test-snapshot"
        self.new_branch_name = "test-branch"

    def insert_data_set(self, data_set, dataset_name):
        """Insert a dataset into eloqkv and verify insertion"""
        logging.info(f"Inserting {dataset_name}")
        for key, value in data_set.items():
            self.conn.set(key, value)
            # Verify the insertion
            result = self.conn.get(key)
            assert result == value, f"Failed to insert {key}={value} in {dataset_name}"
        logging.info(f"Successfully inserted {dataset_name}")

    def verify_data_set(self, data_set, dataset_name, should_exist=True):
        """Verify that a dataset exists or doesn't exist in eloqkv"""
        logging.info(f"Verifying {dataset_name} - should_exist={should_exist}")
        for key, expected_value in data_set.items():
            result = self.conn.get(key)
            if should_exist:
                assert result == expected_value, f"Expected {key}={expected_value} in {dataset_name}, got {result}"
            else:
                assert result is None, f"Expected {key} to not exist in {dataset_name}, but got {result}"
        logging.info(f"Successfully verified {dataset_name}")

    def wait_for_checkpoint(self, seconds=30):
        """Wait for checkpoint to complete"""
        logging.info(f"Waiting {seconds} seconds for checkpoint...")
        time.sleep(seconds)

    def create_snapshot(self, snapshot_name):
        """Create a snapshot using CreateBackup API"""
        logging.info(f"Creating snapshot: {snapshot_name}")
        
        # Use the cloud store path as dest_path if configured.
        # For cloud EloqStore (IsSharedStorage=true) the dest_path is not used
        # (snapshot_manager returns before reaching it), but we pass the real
        # value for correctness.  For local EloqStore (IsSharedStorage=false)
        # an empty dest_path triggers the early-return path in snapshot_manager
        # that skips the rsync step and returns the branch name directly.
        dest_path = read_config_optional(
            f"{self.test_root_dir}/storage.cnf",
            "eloq_store_cloud_store_path=",
            default=""
        )

        # Call CreateBackup API
        create_backup_url = f"{self.api_base_url}/CreateBackup"
        create_payload = {
            "ng_id": 0,
            "backup_name": snapshot_name,
            "dest_path": dest_path
        }
        
        response = requests.post(create_backup_url, 
                               headers={'Content-Type': 'application/json'},
                               data=json.dumps(create_payload))
        
        assert response.status_code == 200, f"CreateBackup API failed with status {response.status_code}"
        create_result = response.json()
        assert create_result["status"] == "Inited", f"Expected status 'Inited', got {create_result['status']}"
        
        # Wait 15 seconds as specified
        time.sleep(15)
        
        # Call FetchBackup API to get the actual snapshot name
        fetch_backup_url = f"{self.api_base_url}/FetchBackup"
        fetch_payload = {
            "ng_id": 0,
            "backup_name": snapshot_name
        }
        
        response = requests.post(fetch_backup_url,
                               headers={'Content-Type': 'application/json'}, 
                               data=json.dumps(fetch_payload))
        
        assert response.status_code == 200, f"FetchBackup API failed with status {response.status_code}"
        fetch_result = response.json()
        assert fetch_result["status"] == "Finished", f"Expected status 'Finished', got {fetch_result['status']}"
        assert "backup_files" in fetch_result, "backup_files not found in response"
        assert len(fetch_result["backup_files"]) > 0, "backup_files is empty"
        
        actual_snapshot_name = fetch_result["backup_files"][0]
        logging.info(f"Snapshot created successfully: {actual_snapshot_name}")
        return actual_snapshot_name

    def start_eloqkv_with_branch(self, branch_name):
        """Start eloqkv instance with specific branch name"""
        logging.info(f"Starting eloqkv with branch: {branch_name}")
        self.branch_name = branch_name
        self.start_all_nodes()
    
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
            self.assertTrue(result.returncode == 0, "Purger command failed")
        except subprocess.TimeoutExpired:
            logging.error("Purger command timed out after 5 minutes")
        except Exception as e:
            logging.error(f"Error running purger command: {e}")

    @timeout_decorator.timeout(60 * 60)

    def test_branching_and_snapshot_flow(self):
        """Test the complete branching and snapshot flow"""
        try:
            # Step 1: Start from a branch (main)
            logging.info("=== Step 1: Starting from main branch ===")
            self.wait_connections_ready() 
            # Insert data_set_0
            self.insert_data_set(self.data_set_0, "data_set_0")
            
            # Wait for checkpoint
            self.wait_for_checkpoint(30)
            
            # Step 2: Create a snapshot
            logging.info("=== Step 2: Creating snapshot ===")
            actual_snapshot_name = self.create_snapshot(self.snapshot_name)
            
            # Insert data_set_1
            self.insert_data_set(self.data_set_1, "data_set_1")
            
            # Wait for checkpoint
            self.wait_for_checkpoint(30)

            # step 2.5: Run purger command to clean up old cloud manifests
            if self.storage == KVStore.EloqDssRocksdbCloudS3:
                self.run_purger_command()
            
            # Shutdown
            self.stop_all_nodes()

            # Step 3: Start from snapshot
            logging.info("=== Step 3: Starting from snapshot %s ===" % actual_snapshot_name)
            self.start_eloqkv_with_branch(actual_snapshot_name)
            
            # Verify data_set_0 exists, data_set_1 doesn't exist
            self.verify_data_set(self.data_set_0, "data_set_0", should_exist=True)
            self.verify_data_set(self.data_set_1, "data_set_1", should_exist=False)
            
            # Shutdown
            self.stop_all_nodes()
            
            # Step 4: Start from previous snapshot (main)
            logging.info("=== Step 4: Starting from main branch again ===")
            self.start_eloqkv_with_branch("main")
            
            # Verify both data_set_0 and data_set_1 exist
            self.verify_data_set(self.data_set_0, "data_set_0", should_exist=True)
            self.verify_data_set(self.data_set_1, "data_set_1", should_exist=True)
            
            # Insert data_set_2
            self.insert_data_set(self.data_set_2, "data_set_2")
            self.wait_for_checkpoint(30)
            
            # Step 5: Create a new branch
            logging.info("=== Step 5: Creating new branch %s ===" % self.new_branch_name)
            actual_new_branch_name = self.create_snapshot(self.new_branch_name)
            
            # Wait for checkpoint
            self.wait_for_checkpoint(30)

            # step 5.5: Run purger command to clean up old cloud manifests
            if self.storage == KVStore.EloqDssRocksdbCloudS3:
                self.run_purger_command()
            
            # Shutdown
            self.stop_all_nodes()
            
            # Step 6: Start from new branch
            logging.info("=== Step 6: Starting from new branch ===")
            self.start_eloqkv_with_branch(actual_new_branch_name)
            
            # Verify all datasets exist
            self.verify_data_set(self.data_set_0, "data_set_0", should_exist=True)
            self.verify_data_set(self.data_set_1, "data_set_1", should_exist=True)
            self.verify_data_set(self.data_set_2, "data_set_2", should_exist=True)
            
            logging.info("=== All tests passed successfully! ===")
            
        except Exception as e:
            logging.error(f"Test failed with error: {e}")
            raise
        finally:
            # Cleanup
            if hasattr(self, 'database_instance') and self.database_instance:
                self.shutdown_eloqkv()

    def clean_up(self):
        """Clean up resources"""
        cleanup_common(self)
        logging.info("Cleaned up resources")

if __name__ == "__main__":
    test_root_dir = os.path.dirname(os.path.dirname(
        os.path.dirname(os.path.abspath(__file__))))
    file_name = os.path.splitext(os.path.basename(__file__))[0]
    test_prep(BranchingSnapshotTest, test_root_dir, file_name, num_nodes=1)
    test_run(BranchingSnapshotTest, test_root_dir, need_start_eloqdss_server=False)
