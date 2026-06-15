import unittest
import logging
from test_lib import *
import grpc
import test_lib.cc_request_pb2 as cc_request_pb2
import test_lib.cc_request_pb2_grpc as cc_request_pb2_grpc
import time
import timeout_decorator
import random
import threading


# Before running the tests, we need to run
# "sudo /bin/python3 ~/eloq_test/Setup.py install"


class ClusterScaleTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        test_root_dir = os.path.dirname(os.path.dirname(
            os.path.dirname(os.path.abspath(__file__))))
        setup_common(cls, test_root_dir,
                     txlog_service_list="127.0.0.1:9000", txlog_replica_num=1)

    @classmethod
    def cluster_add_node(cls, stub, delta_hosts, delta_ports, id):
        req = cc_request_pb2.ClusterAddNodeGroupRequest(
            host_list=delta_hosts, port_list=delta_ports, id=id,
        )
        resp = stub.ClusterAddNodeGroup(req)
        return resp

    @classmethod
    def cluster_remove_node(cls, stub, remove_cnt, id):
        req = cc_request_pb2.ClusterRemoveNodeRequest(
            remove_node_count=remove_cnt, id=id)
        resp = stub.ClusterRemoveNode(req)
        return resp

    @classmethod
    # Wait until cluster scale transaction reaches given status
    def wait_until_scale_status(cls, stub, id, status):
        req = cc_request_pb2.ClusterScaleStatusRequest(id=id)
        while stub.CheckClusterScaleStatus(req).status != status:
            logging.debug("wait_until_scale_status: returned status=",
                          stub.CheckClusterScaleStatus(req).status, ", expect status=", status)
            time.sleep(1)


    @classmethod
    def wait_until_node_count(cls, stub, cnt):
        req = cc_request_pb2.GetClusterNodesRequest()
        while True:
            resp = stub.GetClusterNodes(req)
            if resp.error == False and len(resp.host_list) == cnt:
                break
            time.sleep(1)

    @timeout_decorator.timeout(45 * 60)
    def setUp(self) -> None:
        # close connections and stop cluster (no clean)
        cleanup_common(self)
        # clean storage
        self.storage_engine.check_running()
        self.storage_engine.clean_up()
        self.storage_engine.check_clean()

        # start logservice
        for log_id in self.logservice_instance:
            self.logservice_instance[log_id].clean_up()
            self.logservice_instance[log_id].start()
            self.logservice_instance[log_id].check_started()
        # start external eloq-dss-server
        if self.eloqdss_instance:
            self.eloqdss_instance.clean_up()
            self.eloqdss_instance.start()
            self.eloqdss_instance.check_started()

        bootstrap(
            self.install_path,
            self.num_nodes,
            self.test_root_dir,
            self.storage,
            self.dbtype,
            self.external_eloqdss_ip_port
        )

        self.start_all_nodes()

    @timeout_decorator.timeout(45 * 60)
    def tearDown(self) -> None:
        self.stop_all_nodes()

        # stop log-service
        for instance in self.logservice_instance.values():
            if instance.check_started():
                logging.info(f"stop logservice nodes")
                instance.stop()
                instance.wait_until_crash()
                instance.clean_up()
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

    @timeout_decorator.timeout(45*60)
    def test_add_node(self):
        logging.info("-------Testing cluster scale add node-----------")

        self.write_data(1, "test_add_node", 0, 8000)
        self.check_data(1, "test_add_node", 0, 8000)

        cluster_scale_tx_node_index = len(self.cluster.database_instances)
        port = int(
            self.cluster.database_instances[cluster_scale_tx_node_index].mono_port)
        ip = self.cluster.database_instances[cluster_scale_tx_node_index].mono_ip
        channel = grpc.insecure_channel("{}:{}".format(ip, port+1))
        stub = cc_request_pb2_grpc.CcRpcServiceStub(channel)
        delta_hosts = ["127.0.0.1"]
        delta_ports = [port + 100]

        add_node_unique_id = self.cluster.get_next_cluster_id()
        logging.info(f"Unique id = {add_node_unique_id}")
        resp = ClusterScaleTest.cluster_add_node(
            stub,
            delta_hosts,
            delta_ports,
            add_node_unique_id,
        )
        self.assertEqual(
            resp.result, cc_request_pb2.ClusterScaleWriteLogResult.SUCCESS)
        cluster_config = resp.cluster_config
        # Write cluster config to config file
        config_file_path = f"{self.test_root_dir}/runtime/test_data/cluster_config{cluster_scale_tx_node_index}.cnf"
        # Create config file directory if it doesn't exist
        os.makedirs(os.path.dirname(config_file_path), exist_ok=True)
        with open(config_file_path, "w") as f:
            f.write(cluster_config)
        custom_config = {'cluster_config_file': ['cluster', config_file_path]}

        logging.info(
            f"Scale event has now reached cluster config stage. Starting new nodes...")

        # Start new node, make the new nodes connect to previous log servers.
        # Log group scaling is not supported yet.
        self.cluster.add_node(1, custom_config)
        time.sleep(3)

        # Try to connect to the new added node
        new_conn = self.cluster.get_connection(4, 180)

        try:
            # Verify new added node can run ddl.
            new_conn.set("new_node_key_1", "new_node_value_1")
            res = new_conn.get("new_node_key_1")
            self.assertEqual(res, "new_node_value_1")

        except redis.RedisError as err:
            logging.error(
                f"Error executing query on new node connection: {err}")

        logging.info(
            f"New nodes have been added into the cluster. Now starting to migrate data...")

        self.wait_until_scale_status(
            stub, add_node_unique_id, cc_request_pb2.ClusterScaleStatus.FINISHED)
        logging.info(
            f"Cluster scale is finished. Verifying data are consistent after cluster scale.")

        self.check_data(1, "test_add_node", 0, 8000)

        logging.info(f"Scale back to original cluster size ...")

        # Scale back to original cluster size
        remove_node_unique_id = self.cluster.get_next_cluster_id()
        logging.info(f"Unique id = {remove_node_unique_id}")
        resp = ClusterScaleTest.cluster_remove_node(
            stub,
            1,
            remove_node_unique_id,
        )
        self.assertEqual(
            resp.result, cc_request_pb2.ClusterScaleWriteLogResult.SUCCESS)
        self.wait_until_scale_status(
            stub, remove_node_unique_id, cc_request_pb2.ClusterScaleStatus.FINISHED)
        self.wait_until_node_count(stub, 3)
        self.cluster.remove_node(1)

        self.check_data(1, "test_add_node", 0, 8000)

        self.connections[1].flushdb()

    @timeout_decorator.timeout(45*60)
    def test_add_node_with_double_write(self):
        logging.info(
            "-------Testing cluster scale add node with double write-----------")

        self.write_data(1, "test_add_node_with_double_write", 0, 8001)
        time.sleep(1)
        self.check_data(1, "test_add_node_with_double_write", 0, 8001)

        cluster_scale_tx_node_index = len(self.cluster.database_instances)
        port = int(
            self.cluster.database_instances[cluster_scale_tx_node_index].mono_port)
        ip = self.cluster.database_instances[cluster_scale_tx_node_index].mono_ip
        channel = grpc.insecure_channel("{}:{}".format(ip, port+1))
        stub = cc_request_pb2_grpc.CcRpcServiceStub(channel)
        delta_hosts = ["127.0.0.1"]
        delta_ports = [port + 100]

        add_node_unique_id = self.cluster.get_next_cluster_id()
        logging.info(f"Unique id = {add_node_unique_id}")
        resp = ClusterScaleTest.cluster_add_node(
            stub,
            delta_hosts,
            delta_ports,
            add_node_unique_id,
        )
        self.assertEqual(
            resp.result, cc_request_pb2.ClusterScaleWriteLogResult.SUCCESS)
        cluster_config = resp.cluster_config
        # Write cluster config to config file
        config_file_path = f"{self.test_root_dir}/runtime/test_data/cluster_config{cluster_scale_tx_node_index}.cnf"
        # Create config file directory if it doesn't exist
        os.makedirs(os.path.dirname(config_file_path), exist_ok=True)
        with open(config_file_path, "w") as f:
            f.write(cluster_config)
        custom_config = {'cluster_config_file': ['cluster', config_file_path]}
        logging.info(
            f"Scale event has now reached cluster config stage. Starting new nodes...")

        # Start new node, make the new nodes connect to previous log servers.
        # Log group scaling is not supported yet.
        self.cluster.add_node(1, custom_config)
        time.sleep(5)

        # double write
        self.write_data(1, "test_add_node_with_double_write", 8001, 16000)
        # self.check_data(1, "test_add_node_with_double_write", 8001, 16000)


        # self.connections[1].execute_command(
        #    "fault_inject", "data_migration_install_dirty_continue", -1, "remove")

        self.wait_until_scale_status(
            stub, add_node_unique_id, cc_request_pb2.ClusterScaleStatus.FINISHED)
        logging.info(
            f"Cluster scale is finished. Verifying data are consistent after cluster scale.")

        self.check_data(1, "test_add_node_with_double_write", 0, 16000)

        logging.info(f"Scale back to original cluster size ...")

        # Scale back to original cluster size
        remove_node_unique_id = self.cluster.get_next_cluster_id()
        resp = ClusterScaleTest.cluster_remove_node(
            stub,
            1,
            remove_node_unique_id,
        )
        self.assertEqual(
            resp.result, cc_request_pb2.ClusterScaleWriteLogResult.SUCCESS)
        self.wait_until_scale_status(
            stub, remove_node_unique_id, cc_request_pb2.ClusterScaleStatus.FINISHED)
        self.wait_until_node_count(stub, 3)
        self.cluster.remove_node(1)
        self.connections[1].flushdb()

    @timeout_decorator.timeout(45*60)
    def test_add_node_with_duplicate_migration_tx(self):
        logging.info(
            "-------Testing cluster scale add node with duplicate migration tx-----------")

        cluster_scale_tx_node_index = len(self.cluster.database_instances)

        self.write_data(
            1, "test_add_node_with_duplicate_migration_tx", 0, 8000)
        self.check_data(
            1, "test_add_node_with_duplicate_migration_tx", 0, 8000)


        # fault inject
        self.connections[1].execute_command(
            "fault_inject", "retry_notify_migration_op", cluster_scale_tx_node_index - 1, "")

        # create cluster scale tx
        port = int(
            self.cluster.database_instances[cluster_scale_tx_node_index].mono_port)
        ip = self.cluster.database_instances[cluster_scale_tx_node_index].mono_ip

        channel = grpc.insecure_channel("{}:{}".format(ip, port+1))
        stub = cc_request_pb2_grpc.CcRpcServiceStub(channel)
        delta_hosts = ["127.0.0.1"]
        delta_ports = [port + 100]

        add_node_unique_id = self.cluster.get_next_cluster_id()
        logging.info(f"Unique id = {add_node_unique_id}")
        resp = ClusterScaleTest.cluster_add_node(
            stub,
            delta_hosts,
            delta_ports,
            add_node_unique_id,
        )
        self.assertEqual(
            resp.result, cc_request_pb2.ClusterScaleWriteLogResult.SUCCESS)
        cluster_config = resp.cluster_config
        # Write cluster config to config file
        config_file_path = f"{self.test_root_dir}/runtime/test_data/cluster_config{cluster_scale_tx_node_index}.cnf"
        # Create config file directory if it doesn't exist
        os.makedirs(os.path.dirname(config_file_path), exist_ok=True)
        with open(config_file_path, "w") as f:
            f.write(cluster_config)
        custom_config = {'cluster_config_file': ['cluster', config_file_path]}
        logging.info(
            f"Scale event has now reached cluster config stage. Starting new nodes...")

        # Start new node, make the new nodes connect to previous log servers.
        # Log group scaling is not supported yet.
        self.cluster.add_node(1, custom_config)
        time.sleep(3)
        logging.info(
            f"Now starting to migrate data.")

        self.cluster.database_instances[cluster_scale_tx_node_index].wait_duplicate_migration_tx_rejceted(
        )

        self.wait_until_scale_status(
            stub, add_node_unique_id, cc_request_pb2.ClusterScaleStatus.FINISHED)

        logging.info(
            f"Cluster scale is finished. Verifying data are consistent after cluster scale.")

        self.check_data(
            1, "test_add_node_with_duplicate_migration_tx", 0, 8000)

        # Scale back to original cluster size
        remove_node_unique_id = self.cluster.get_next_cluster_id()
        logging.info(f"Unique id = {remove_node_unique_id}")
        resp = ClusterScaleTest.cluster_remove_node(
            stub,
            1,
            remove_node_unique_id,
        )
        self.assertEqual(
            resp.result, cc_request_pb2.ClusterScaleWriteLogResult.SUCCESS)
        self.wait_until_scale_status(
            stub, remove_node_unique_id, cc_request_pb2.ClusterScaleStatus.FINISHED)
        self.wait_until_node_count(stub, 3)
        self.cluster.remove_node(1)
        self.connections[1].flushdb()
        channel.close()

    @timeout_decorator.timeout(45*60)
    def test_cluster_scale_recovery(self):
        logging.info(
            "-------Testing cluster scale recovery-----------")

        cluster_scale_tx_node_index = len(self.cluster.database_instances)

        # fault inject
        self.connections[1].execute_command(
            "fault_inject", "cluster_config_after_cluster_config_log", 2, "action=panic")

        # cursor.execute(
        #    f'SET SESSION debug_dbug="+d,eloq;cluster_config_after_cluster_config_log;node_id=2;action=panic";'
        # )

        # self.cluster.database_instances[3].set_config(
        #     "txlog_service_list", "cluster", "127.0.0.1:17481,127.0.0.1:17581,127.0.0.1:17681")

        port = int(
            self.cluster.database_instances[cluster_scale_tx_node_index].mono_port)
        ip = self.cluster.database_instances[cluster_scale_tx_node_index].mono_ip
        channel = grpc.insecure_channel("{}:{}".format(ip, port+1))
        stub = cc_request_pb2_grpc.CcRpcServiceStub(channel)
        delta_hosts = ["127.0.0.1"]
        delta_ports = [port + 100]

        add_node_unique_id = self.cluster.get_next_cluster_id()
        logging.info(f"Unique id = {add_node_unique_id}")
        resp = ClusterScaleTest.cluster_add_node(
            stub,
            delta_hosts,
            delta_ports,
            add_node_unique_id,
        )
        self.assertEqual(
            resp.result, cc_request_pb2.ClusterScaleWriteLogResult.SUCCESS)
        cluster_config = resp.cluster_config
        # Write cluster config to config file
        config_file_path = f"{self.test_root_dir}/runtime/test_data/cluster_config{cluster_scale_tx_node_index}.cnf"
        # Create config file directory if it doesn't exist
        os.makedirs(os.path.dirname(config_file_path), exist_ok=True)
        with open(config_file_path, "w") as f:
            f.write(cluster_config)
        custom_config = {'cluster_config_file': ['cluster', config_file_path]}

        crash_reconnect(self, 2, {})
        # Refresh channel and stub after restart.
        channel = grpc.insecure_channel("{}:{}".format(ip, port+1))
        stub = cc_request_pb2_grpc.CcRpcServiceStub(channel)
        logging.info(
            f"Scale event has now reached cluster config stage. Starting new nodes...")

        # Start new node, make the new nodes connect to previous log servers.
        # Log group scaling is not supported yet.
        self.cluster.add_node(1, custom_config)
        time.sleep(3)

        # Wait for new cluster to be joined
        logging.info(
            f"New nodes have been added into the cluster. Now starting to migrate data...")

        self.wait_until_scale_status(
            stub, add_node_unique_id, cc_request_pb2.ClusterScaleStatus.FINISHED)
        logging.info(f"Cluster scale is finished.")

        logging.info(
            "-------Testing cluster scale crash at cluster config post write all-----------")
        # cursor.execute(
        #    f'SET SESSION debug_dbug="+d,eloq;cluster_config_PostWriteAll_local;node_id=2;action=panic";'
        # )

        # fault inject
        self.connections[1].execute_command(
            "fault_inject", "cluster_config_PostWriteAll_local", 2, "action=panic")

        remove_node_unique_id = self.cluster.get_next_cluster_id()
        logging.info(f"Unique id = {remove_node_unique_id}")
        resp = ClusterScaleTest.cluster_remove_node(
            stub,
            1,
            remove_node_unique_id,
        )
        self.assertEqual(
            resp.result, cc_request_pb2.ClusterScaleWriteLogResult.SUCCESS)
        logging.info("scale down started")

        # Node 3 will crash recover and finish data migration
        crash_reconnect(self, 2, {})

        # Refresh channel and stub after restart.
        channel = grpc.insecure_channel("{}:{}".format(ip, port+1))
        stub = cc_request_pb2_grpc.CcRpcServiceStub(channel)
        self.wait_until_scale_status(
            stub, remove_node_unique_id, cc_request_pb2.ClusterScaleStatus.FINISHED)
        self.wait_until_node_count(stub, 3)
        self.cluster.remove_node(1)
        self.connections[1].flushdb()
        logging.info("Cluster scale is finished")
        channel.close()

    @timeout_decorator.timeout(90*60)
    def test_data_migrate_recovery(self):
        logging.info(
            "-------Testing cluster scale crash before prepare log-----------")
        # cursor = self.connections[1].cursor()
        cluster_scale_tx_node_index = len(self.cluster.database_instances)

        # fault inject
        self.connections[1].execute_command(
            "fault_inject", "data_migrate_before_prepare_log", 1, "action=panic")

        # cursor.execute(
        #    f'SET SESSION debug_dbug="+d,eloq;data_migrate_before_prepare_log;node_id=1;action=panic";'
        # )

        port = int(
            self.cluster.database_instances[cluster_scale_tx_node_index].mono_port)
        ip = self.cluster.database_instances[cluster_scale_tx_node_index].mono_ip
        channel = grpc.insecure_channel("{}:{}".format(ip, port+1))
        stub = cc_request_pb2_grpc.CcRpcServiceStub(channel)
        delta_hosts = ["127.0.0.1"]
        delta_ports = [port + 100]

        add_node_unique_id = self.cluster.get_next_cluster_id()
        logging.info(f"Unique id = {add_node_unique_id}")
        resp = ClusterScaleTest.cluster_add_node(
            stub,
            delta_hosts,
            delta_ports,
            add_node_unique_id,
        )
        self.assertEqual(
            resp.result, cc_request_pb2.ClusterScaleWriteLogResult.SUCCESS)
        cluster_config = resp.cluster_config
        # Write cluster config to config file
        config_file_path = f"{self.test_root_dir}/runtime/test_data/cluster_config{cluster_scale_tx_node_index}.cnf"
        # Create config file directory if it doesn't exist
        os.makedirs(os.path.dirname(config_file_path), exist_ok=True)
        with open(config_file_path, "w") as f:
            f.write(cluster_config)
        custom_config = {'cluster_config_file': ['cluster', config_file_path]}

        logging.info(
            f"Scale event has now reached cluster config stage. Starting new nodes...")

        # Start new node, make the new nodes connect to previous log servers.
        # Log group scaling is not supported yet.
        self.cluster.add_node(1, custom_config)
        time.sleep(10)
        logging.info(
            f"New nodes have been added into the cluster. Now starting to migrate data...")

        crash_reconnect(self, 1, {})

        self.wait_until_scale_status(
            stub, add_node_unique_id, cc_request_pb2.ClusterScaleStatus.FINISHED)
        logging.info(
            f"Cluster scale is finished.")

        logging.info(
            "-------Testing cluster scale crash after install dirty bucket-----------")

        self.connections[1].execute_command(
            "fault_inject", "data_migrate_after_install_dirty", len(self.cluster.database_instances)-1, "action=panic")

        # cursor.execute(
        #    f'SET SESSION debug_dbug="+d,eloq;data_migrate_after_install_dirty;node_id={len(self.cluster.database_instances)-1};action=panic";'
        # )

        remove_node_unique_id = self.cluster.get_next_cluster_id()
        logging.info(f"Unique id = {remove_node_unique_id}")
        resp = ClusterScaleTest.cluster_remove_node(
            stub,
            1,
            remove_node_unique_id,
        )
        self.assertEqual(
            resp.result, cc_request_pb2.ClusterScaleWriteLogResult.SUCCESS)

        # Node 4 will crash recover and finish data migration
        self.wait_until_scale_status(
            stub, remove_node_unique_id, cc_request_pb2.ClusterScaleStatus.FINISHED)
        self.wait_until_node_count(stub, 3)
        self.cluster.remove_node(1)
        self.connections[1].flushdb()
        logging.info("Cluster scale is finished")
        channel.close()

    def clean_up(self):
        cleanup_common(self)

    def do_set(self, node_id: int, prefix: str, key_from: int, key_end: int):
        conn = self.cluster.database_instances[node_id].get_connection(180)
        failed_ids = []
        for i in range(key_from, key_end):
            try:
                conn.set(f"{prefix}_key{i}", f"{prefix}_value{i}")
            except redis.exceptions.ResponseError as e:
                logging.info(
                    f"Response error on set key {prefix}_key{i}, error:{e}")
                failed_ids.append(i)

        time.sleep(1)
        for i in failed_ids:
            logging.info(f"retry set key {prefix}_key{i}")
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

if __name__ == "__main__":
    test_root_dir = os.path.dirname(os.path.dirname(
        os.path.dirname(os.path.abspath(__file__))))
    file_name = os.path.splitext(os.path.basename(__file__))[0]

    test_prep(ClusterScaleTest, test_root_dir, file_name, num_nodes=3)
    if not ClusterScaleTest.storage.is_shared():
        logging.info("Skip ClusterScaleTest for storage is non-shared")
        sys.exit()

    test_run(ClusterScaleTest, test_root_dir)
