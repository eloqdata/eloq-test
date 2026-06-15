import unittest
import logging
from test_lib import *
import grpc
import test_lib.cc_request_pb2 as cc_request_pb2
import test_lib.cc_request_pb2_grpc as cc_request_pb2_grpc
import time
import timeout_decorator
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
            remove_node_count=remove_cnt, id=id,)
        resp = stub.ClusterRemoveNode(req)
        return resp

    @classmethod
    def cluster_remove_node2(cls, stub, host_list, port_list, id):
        req = cc_request_pb2.ClusterRemoveNodeRequest(id=id,
                                                      host_list=host_list,
                                                      port_list=port_list)
        resp = stub.ClusterRemoveNode(req)
        return resp

    @classmethod
    # Wait until cluster scale transaction reaches given status
    def wait_until_scale_status(cls, stub, id, status):
        req = cc_request_pb2.ClusterScaleStatusRequest(id=id)
        while stub.CheckClusterScaleStatus(req).status != status:
            time.sleep(1)

    @classmethod
    def wait_util_config_updated(cls, stub, new_cluster_size):
        req = cc_request_pb2.CheckClusterConfigIsUpdatedRequest(
            cluster_size=new_cluster_size)
        while stub.CheckClusterConfigIsUpdated(req).finished == False:
            time.sleep(1)

    @classmethod
    def wait_until_node_count(cls, stub, cnt):
        req = cc_request_pb2.GetClusterNodesRequest()
        while True:
            resp = stub.GetClusterNodes(req)
            if resp.error == False and len(resp.host_list) == cnt:
                break
            time.sleep(1)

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

        # start logservice
        for log_id in self.logservice_instance:
            self.logservice_instance[log_id].clean_up()
            self.logservice_instance[log_id].start()
            self.logservice_instance[log_id].check_started()
        # start external eloq-dss-server
        if self.eloqdss_instance:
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

    @timeout_decorator.timeout(15 * 60)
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

    def do_set(self, node_id: int, prefix: str, key_from: int, key_end: int):
        conn = self.cluster.database_instances[node_id].get_connection(180)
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

    @timeout_decorator.timeout(45 * 60)
    def test_add_node(self):
        logging.info(
            "-------Testing cluster scale add node-----------")
        self.write_data(1, "test_add_node", 0, 8000)
        self.check_data(1, "test_add_node", 0, 8000)

        port = int(self.cluster.database_instances[1].mono_port)
        ip = self.cluster.database_instances[1].mono_ip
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
        config_file_path = f"{self.test_root_dir}/runtime/test_data/cluster_config.cnf"
        custom_config = {'cluster_config_file': ['cluster', config_file_path]}
        # Create config file directory if it doesn't exist
        os.makedirs(os.path.dirname(config_file_path), exist_ok=True)
        with open(config_file_path, "w") as f:
            f.write(cluster_config)

        # Wait until cluster scale reaches cluster config update phase.
        # self.wait_until_scale_status(
        #    stub, txn, cc_request_pb2.ClusterScaleStatus.CLUSTER_CONFIG_UPDATE)
        logging.info(
            f"Scale event has now reached cluster config stage. Starting new nodes...")

        # Start new node, make the new nodes connect to previous log servers.
        # Log group scaling is not supported yet.
        # custom_config = {'txlog_service_list': [
        #     'cluster', '127.0.0.1:17481']}
        # self.cluster.add_node(1, custom_config)
        self.cluster.add_node(1, custom_config)
        self.wait_until_node_count(stub, 2)
        time.sleep(3)

        # Try to connect to the new added node
        new_conn = self.cluster.get_connection(2, 180)

        try:
            logging.info(
                f"Executing simple Redis set and get on new added node")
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

        for i in range(8000):
            res = self.conn.get(
                f"test_add_node_key{i}")
            self.assertEqual(res, f"test_add_node_value{i}")

        logging.info(f"Cluster scale is finished.")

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
        self.wait_until_node_count(stub, 1)
        self.cluster.remove_node(1)

        self.check_data(1, "test_add_node", 0, 8000)

        self.conn.flushdb()
        channel.close()

    @timeout_decorator.timeout(45 * 60)
    def test_add_node_with_double_write(self):
        logging.info(
            "-------Testing cluster scale add node with double write-----------")

        self.write_data(1, "test_add_node_with_double_write", 0, 8000)
        self.check_data(1, "test_add_node_with_double_write", 0, 8000)

        # fault inject
        # self.conn.execute_command(
        #    "fault_inject", "data_migration_install_dirty_continue", -1, "")

        port = int(self.cluster.database_instances[1].mono_port)
        ip = self.cluster.database_instances[1].mono_ip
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
        config_file_path = f"{self.test_root_dir}/runtime/test_data/cluster_config.cnf"
        custom_config = {'cluster_config_file': ['cluster', config_file_path]}
        # Create config file directory if it doesn't exist
        os.makedirs(os.path.dirname(config_file_path), exist_ok=True)
        with open(config_file_path, "w") as f:
            f.write(cluster_config)
        logging.info(
            f"Scale event has now reached cluster config stage. Starting new nodes...")

        # Start new node, make the new nodes connect to previous log servers.
        # Log group scaling is not supported yet.
        self.cluster.add_node(1, custom_config)
        self.wait_until_node_count(stub, 2)
        logging.info(
            f"New nodes have been added into the cluster. Now starting to migrate data...")

        time.sleep(5)

        # double write
        self.write_data(
            1, "test_add_node_with_double_write", 8000, 16000)
        self.check_data(
            1, "test_add_node_with_double_write", 8000, 16000)

        # unset fault inject entry
        # cursor.execute(
        #    'SET SESSION debug_dbug="-d,eloq;split_flush_range_install_dirty_continue;node_id=-1";'
        # )

        # TODO(lokax): remove comment
        # self.conn.execute_command(
        #    "fault_inject", "data_migration_install_dirty_continue", -1, "remove")

        self.wait_until_scale_status(
            stub, add_node_unique_id, cc_request_pb2.ClusterScaleStatus.FINISHED)

        self.check_data(
            1, "test_add_node_with_double_write", 0, 16000)

        logging.info(f"Cluster scale is finished.")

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
        self.wait_until_node_count(stub, 1)
        self.cluster.remove_node(1)

        """
        for i in range(16000):
            res = self.conn.get(
                f"test_add_node_key{i}")
            self.assertEqual(res, f"test_add_node_value{i}")
        """
        self.conn.flushdb()
        channel.close()


if __name__ == "__main__":
    test_root_dir = os.path.dirname(os.path.dirname(
        os.path.dirname(os.path.abspath(__file__))))
    file_name = os.path.splitext(os.path.basename(__file__))[0]

    test_prep(ClusterScaleTest, test_root_dir, file_name, num_nodes=1)
    if not ClusterScaleTest.storage.is_shared():
        logging.info("Skip ClusterScaleTest for storage is non-shared")
        sys.exit()

    test_run(ClusterScaleTest, test_root_dir)
