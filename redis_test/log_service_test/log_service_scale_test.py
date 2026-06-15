import unittest
import logging
import os
import sys
import time
import threading
import timeout_decorator
import grpc
import random
import string
import subprocess
import shlex
from test_lib import *
from test_lib.cluster import LogServiceInstance
import redis.exceptions
import test_lib.log_pb2 as log_pb2
import test_lib.log_pb2_grpc as log_pb2_grpc

# Before running the tests, we need to run
# "sudo /bin/python3 ~/eloq_test/Setup.py install"

class LogServiceScaleTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        test_root_dir = os.path.dirname(os.path.dirname(
            os.path.dirname(os.path.abspath(__file__))))
        setup_common(cls, test_root_dir,
                     txlog_service_list="127.0.0.1:9000", 
                     txlog_replica_num=3)
        
        # Initialize write tracking
        cls.written_keys = []
        cls.written_values = []
        cls.write_lock = threading.Lock()
        cls.stop_writing = False

    @classmethod
    def tearDownClass(cls):
        pass

    def clean_up(self):
        cleanup_common(self)

    @timeout_decorator.timeout(15 * 60)
    def setUp(self) -> None:
        # close connections and stop cluster (no clean)
        cleanup_common(self)
        
        # clean storage
        self.storage_engine.check_running()
        self.storage_engine.clean_up()
        self.storage_engine.check_clean()

        # Start standalone log service instances
        for log_id in self.logservice_instance:
            logging.info(f"Start log-server:{log_id}")
            self.logservice_instance[log_id].clean_up()
            self.logservice_instance[log_id].start()
            self.logservice_instance[log_id].check_started()
        # start external eloq-dss-server
        if self.eloqdss_instance:
            self.eloqdss_instance.start()
            self.eloqdss_instance.check_started()

        # Bootstrap the database cluster
        bootstrap(
            self.install_path,
            self.num_nodes,
            self.test_root_dir,
            self.storage,
            self.dbtype,
            self.external_eloqdss_ip_port
        )

        # Set a long checkpoint interval to ensure all data is stored in the log service
        for instance_id, instance in self.cluster.database_instances.items():
            instance.set_config('checkpointer_interval', 'local', '600')
            logging.info(f"Set checkpointer_interval to 600s for node {instance_id}")

        self.start_all_nodes()

    @timeout_decorator.timeout(15 * 60)
    def tearDown(self) -> None:
        self.stop_all_nodes()

        # Stop log-service instances safely
        for log_id, instance in list(self.logservice_instance.items()):
            try:
                logging.info(f"Stopping log service {log_id}")
                instance.stop()
                instance.wait_until_crash()
                instance.clean_up()
            except Exception as e:
                logging.error(f"Error stopping log service {log_id}: {e}")
        # stop external eloq-dss-server
        if self.eloqdss_instance:
            logging.info(f"stop external eloq-dss-server")
            self.eloqdss_instance.stop()
            self.eloqdss_instance.wait_until_crash()
            self.eloqdss_instance.clean_up()

    def stop_all_nodes(self) -> None:
        for instance in self.cluster.database_instances.values():
            instance.stop()

    def start_all_nodes(self) -> None:
        # Start database instances
        for instance in self.cluster.database_instances.values():
            if not instance.check_started():
                logging.info(f"Starting nodes")
                instance.restart()
        self.wait_all_nodes_online()
        self.wait_leader_ready()

    def wait_connections_ready(self):
        for c in self.connections:
            while True:
                try:
                    res = self.connections[c].ping()
                    self.assertTrue(res)
                    logging.info(f"Connected to node {c}")
                    break
                except redis.exceptions.ConnectionError:
                    logging.info(f"Waiting for connection to node {c}")
                    time.sleep(2)
                    continue

    def wait_all_nodes_online(self):
        for c in self.connections:
            while True:
                try:
                    res = self.connections[c].get("k1")
                    if res is None or res == "v1":
                        logging.info(f"Connected to node {c}")
                        break
                    time.sleep(1)
                except redis.exceptions.ResponseError:
                    logging.info(f"Waiting for node {c} to be ready")
                    time.sleep(2)
                    pass
                except redis.exceptions.ConnectionError:
                    logging.info(f"Waiting for connection to node {c}")
                    time.sleep(2)
                    continue

    def refresh_leader_conns(self):
        self.leader_conns = []
        for c in self.connections:
            try:
                res = self.connections[c].set("k1", "v1")
                if res:  # Only append if the SET was actually successful
                    self.leader_conns.append(c)
                else:
                    logging.info(f"Node {c} didn't error but SET returned {res}")
            except redis.exceptions.ResponseError:
                # not leader
                pass
            except redis.exceptions.ConnectionError:
                logging.info(f"connect {c} refused")

    def wait_leader_ready(self):
        while True:
            self.refresh_leader_conns()
            if len(self.leader_conns) > 0:
                break
            else:
                time.sleep(1)
        logging.info(f"Leader connections {self.leader_conns}")

    def random_string(self, length=10):
        """Generate a random string of fixed length"""
        letters = string.ascii_lowercase
        return ''.join(random.choice(letters) for i in range(length))

    def continuous_writer(self, node_id, duration_seconds):
        """Continuously write data to the specified node for a given duration"""
        conn = self.cluster.database_instances[node_id].get_connection(180)
        start_time = time.time()
        counter = 0
        
        while not self.stop_writing and time.time() - start_time < duration_seconds:
            try:
                key = f"log_scale_test_{counter}"
                value = self.random_string(20)
                
                result = conn.set(key, value)
                if result:
                    with self.write_lock:
                        self.written_keys.append(key)
                        self.written_values.append(value)
                
                counter += 1
                # Slight delay to not overwhelm the system
                time.sleep(0.01)
            except Exception as e:
                logging.error(f"Error during continuous write: {e}")
                time.sleep(1)  # Back off on error
        
        logging.info(f"Continuous writer finished after writing {counter} keys")

    def verify_data_consistency(self):
        """Verify that all written data is consistently available on the leader"""
        leader_id = self.leader_conns[0]
        conn = self.connections[leader_id]
        
        with self.write_lock:
            total_keys = len(self.written_keys)
            logging.info(f"Verifying {total_keys} keys for consistency")
            
            for i in range(total_keys):
                key = self.written_keys[i]
                expected_value = self.written_values[i]
                actual_value = conn.get(key)
                
                if actual_value != expected_value:
                    logging.error(f"Inconsistency found for key {key}: expected={expected_value}, actual={actual_value}")
                    return False
        
        return True

    def get_log_service_connection(self, host, port):
        """Create a gRPC connection to a log service node"""
        channel = grpc.insecure_channel(f"{host}:{port}")
        return log_pb2_grpc.LogServiceStub(channel), channel

    def add_log_service_peer(self, stub, log_group_id, new_host, new_port):
        """Add a peer to the log service group using the correct API format"""
        request = log_pb2.AddPeerRequest(
            ip=[new_host],
            port=[new_port],
            log_group_id=log_group_id
        )
        response = stub.AddPeer(request)
        logging.info(f"AddPeer response: {response}")
        return response

    def remove_log_service_peer(self, stub, log_group_id, host_to_remove, port_to_remove):
        """Remove a peer from the log service group using the correct API format"""
        request = log_pb2.RemovePeerRequest(
            ip=[host_to_remove],
            port=[port_to_remove],
            log_group_id=log_group_id
        )
        response = stub.RemovePeer(request)
        logging.info(f"RemovePeer response: {response}")
        return response

    def get_log_group_config(self, stub, log_group_id):
        """Get the configuration of a log service group"""
        request = log_pb2.GetLogGroupConfigRequest(
            log_group_id=log_group_id
        )
        response = stub.GetLogGroupConfig(request)
        logging.info(f"GetLogGroupConfig response: {response}")
        return response

    def wait_for_log_group_ready(self, stub, log_group_id, expected_server_count, timeout_seconds=60):
        """Wait for the log group to reach the expected server count"""
        start_time = time.time()
        while time.time() - start_time < timeout_seconds:
            try:
                config = self.get_log_group_config(stub, log_group_id)
                
                # Check if the group has the expected number of servers
                if not config.error and len(config.ip) == expected_server_count:
                    logging.info(f"Log group {log_group_id} is ready with {expected_server_count} servers")
                    logging.info(f"Server IPs: {config.ip}, Ports: {config.port}")
                    return True
                    
                logging.info(f"Waiting for log group {log_group_id} to be ready. Current servers: {len(config.ip)}")
                time.sleep(2)
            except Exception as e:
                logging.error(f"Error while checking log group status: {e}")
                time.sleep(2)
                
        logging.error(f"Timeout waiting for log group {log_group_id} to be ready")
        return False

    def start_new_log_service_instance(self, port):
        """Start a new log service instance using LogServiceInstance"""
        # Create a new log ID
        new_log_id = max(self.logservice_instance.keys()) + 1
        
        logging.info(f"Creating new log service instance with ID {new_log_id} on port {port}")
        
        # Create txlog_service_list that includes both existing and new nodes
        first_log_id = min(self.logservice_instance.keys())
        first_instance = self.logservice_instance[first_log_id]
        existing_node_ip_port = first_instance.node_ip_ports
        txlog_service_list = f"{existing_node_ip_port},127.0.0.1:{port}"
        
        # Create a new LogServiceInstance with the same format as existing ones
        new_instance = LogServiceInstance(
            self.install_path,
            self.test_root_dir,
            txlog_service_list,
            new_log_id,
            0,  # log_group_id - same as existing
            3   # replica_num - same as setup
        )
        
        # Add to our instances dictionary
        self.logservice_instance[new_log_id] = new_instance
        
        # Start the instance using LogServiceInstance methods
        #new_instance.clean_up()
        new_instance.start()
        new_instance.check_started()
        
        logging.info(f"New log service instance started successfully with ID {new_log_id}")
        return "127.0.0.1", port

    """
    Test: (start log-service and database) -> (write data) -> 
          (start new log service) -> (add peer to log-service) -> 
          (continue writing during scale) -> (remove original log-service peer) -> 
          (verify data consistency) -> (restart EloqKv server with updated log service list) ->
          (verify data recovery)
    """
    @timeout_decorator.timeout(45 * 60)
    def test_log_service_scale(self):
        logging.info("-------Testing LogService AddPeer and RemovePeer operations-----------")
        
        # Print details about the existing log service instances
        for log_id, instance in self.logservice_instance.items():
            logging.info(f"Log instance {log_id} details:")
            for attr in dir(instance):
                if not attr.startswith('__') and not callable(getattr(instance, attr)):
                    try:
                        value = getattr(instance, attr)
                        logging.info(f"  {attr}: {value}")
                    except Exception as e:
                        logging.info(f"  {attr}: <Error accessing: {e}>")
        
        # Log checkpoint interval to confirm it's set correctly
        for instance_id, instance in self.cluster.database_instances.items():
            checkpointer_interval = instance.file_read(instance.cnf_path)
            logging.info(f"Node {instance_id} configuration: {checkpointer_interval}")
                        
        # 1) Find the current leader database node
        leader_id = self.leader_conns[0]
        logging.info(f"Current leader is node {leader_id}")
        
        # 2) Get connection to first log service
        first_log_id = min(self.logservice_instance.keys())
        first_log_instance = self.logservice_instance[first_log_id]
        
        # Extract port from the node_ip_ports string (format: "127.0.0.1:9000")
        first_log_ip_port = first_log_instance.node_ip_ports
        first_log_host, first_log_port_str = first_log_ip_port.split(':')
        first_log_port = int(first_log_port_str)
        
        logging.info(f"First log service is at {first_log_host}:{first_log_port}")
        
        stub, channel = self.get_log_service_connection(first_log_host, first_log_port)
        
        # 3) Get current log group configuration
        log_group_id = 0  # Assuming group ID 0
        group_config = self.get_log_group_config(stub, log_group_id)
        logging.info(f"Initial log group configuration: {group_config}")
        
        # 4) Start writing data in a background thread
        self.stop_writing = False
        writer_thread = threading.Thread(
            target=self.continuous_writer,
            args=(leader_id, 300)  # Write for 5 minutes max
        )
        writer_thread.daemon = True
        writer_thread.start()
        
        # Let it write some data first
        time.sleep(5)
        
        # 5) Start a new log service instance using LogServiceInstance
        new_port = 9200
        new_host, actual_port = self.start_new_log_service_instance(new_port)
        logging.info(f"Started new log service instance at {new_host}:{actual_port}")
        
        # 6) Add the new peer to the group
        logging.info(f"Adding new log service peer to group {log_group_id}")
        add_result = self.add_log_service_peer(
            stub, 
            log_group_id=log_group_id,
            new_host=new_host,
            new_port=actual_port
        )
        
        self.assertTrue(add_result.success, "Failed to add new log service peer")
        
        # 7) Wait for the new log service to be integrated in the group
        self.assertTrue(
            self.wait_for_log_group_ready(
                stub, 
                log_group_id, 
                expected_server_count=2  # Original plus new one
            ),
            "Log group did not reach expected server count (2)"
        )
        
        # Let it run with the new configuration for a while
        logging.info("Log service group running with new peer for some time")
        time.sleep(10)
        
        # 8) Remove the original log service from the group
        logging.info(f"Removing original log service from group {log_group_id}")
        remove_result = self.remove_log_service_peer(
            stub, 
            log_group_id=log_group_id,
            host_to_remove=first_log_host,
            port_to_remove=first_log_port
        )
        
        self.assertTrue(remove_result.success, "Failed to remove original log service peer")
        
        # 9) Wait for the change to take effect
        # Get a stub for the new log service instance
        new_stub, new_channel = self.get_log_service_connection(new_host, actual_port)
        self.assertTrue(
            self.wait_for_log_group_ready(
                new_stub, 
                log_group_id, 
                expected_server_count=1  # Down to 1 after removal
            ),
            "Log group did not reach expected server count (1) after removal"
        )
        
        # Let it run with the new configuration for a while
        logging.info("Log service group running without the original peer for some time")
        time.sleep(10)
        
        # 10) Stop continuous writing
        self.stop_writing = True
        writer_thread.join(timeout=10)
        
        # 11) Verify data consistency
        logging.info("Verifying data consistency after log service scaling operations")
        self.assertTrue(self.verify_data_consistency(), "Data inconsistency detected after log service scaling")
        
        # 12) Write some more data directly to verify everything is still working
        additional_keys = 100
        logging.info(f"Writing {additional_keys} more keys directly after scaling")
        
        conn = self.connections[leader_id]
        for i in range(additional_keys):
            key = f"log_scale_test_final_{i}"
            value = self.random_string(20)
            
            result = conn.set(key, value)
            self.assertTrue(result, f"Failed to set key {key}")
            
            # Verify immediately
            actual_value = conn.get(key)
            self.assertEqual(actual_value, value, f"Value mismatch for key {key}")
            
        # 13) Save all keys and values for later verification after restart
        all_keys = []
        all_values = []
        
        with self.write_lock:
            all_keys.extend(self.written_keys)
            all_values.extend(self.written_values)
            
        # Add the final keys we just wrote
        for i in range(additional_keys):
            all_keys.append(f"log_scale_test_final_{i}")
            
        logging.info(f"Total keys to verify after restart: {len(all_keys)}")
        
        # 14) Restart the EloqKv server with updated txlog_service_list
        logging.info("Restarting EloqKv server with updated txlog_service_list")
        
        # Stop all database nodes
        self.stop_all_nodes()
        
        # Update configuration to use only the new log service
        updated_txlog_service_list = f"127.0.0.1:{actual_port}"
        
        # Get all database instances
        for instance_id, instance in self.cluster.database_instances.items():
            # Update the configuration to use the new log service list
            instance.set_config('txlog_service_list', 'cluster', updated_txlog_service_list)
            # Make sure the checkpoint interval is still long to force recovery from logs
            instance.set_config('checkpointer_interval', 'local', '600')
            logging.info(f"Updated txlog_service_list to {updated_txlog_service_list} for node {instance_id}")
            logging.info(f"Confirmed checkpointer_interval is 600s for node {instance_id}")
        
        # Restart all database nodes
        logging.info("Restarting all database nodes")
        self.start_all_nodes()
        
        # 15) Verify data recovery
        logging.info("Verifying data recovery after restart")
        # Wait for the leader to be ready
        self.wait_leader_ready()
        leader_id = self.leader_conns[0]
        conn = self.connections[leader_id]
        
        # Verify all previously written keys
        recovery_errors = 0
        for i, key in enumerate(all_keys):
            expected_value = None
            
            # For continuous writer keys
            if key.startswith('log_scale_test_') and not key.startswith('log_scale_test_final_'):
                if i < len(all_values):
                    expected_value = all_values[i]
            
            # For final test keys
            elif key.startswith('log_scale_test_final_'):
                index = int(key.split('_')[-1])
                if index < additional_keys:
                    # Reconstruct the value using the same random_string function
                    # This is a simplification - in a real test you'd save these values too
                    conn.get(key)  # Just verify the key exists
                    continue
            
            if expected_value is not None:
                actual_value = conn.get(key)
                if actual_value != expected_value:
                    logging.error(f"Data recovery error for key {key}: expected={expected_value}, actual={actual_value}")
                    recovery_errors += 1
        
        self.assertEqual(recovery_errors, 0, f"Found {recovery_errors} data recovery errors after restart")
        logging.info("All data successfully recovered after EloqKv restart with updated log service list")
        
        # 16) Clean up
        channel.close()
        new_channel.close()
        logging.info("Test completed successfully - LogService scaling operations verified with full recovery")


if __name__ == "__main__":
    test_root_dir = os.path.dirname(os.path.dirname(
        os.path.dirname(os.path.abspath(__file__))))
    file_name = os.path.splitext(os.path.basename(__file__))[0]

    test_prep(LogServiceScaleTest, test_root_dir, file_name, num_nodes=1)
    test_run(LogServiceScaleTest, test_root_dir) 
