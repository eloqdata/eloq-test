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

    """
    test: (start nodes-{1,2,3})-(write data)
            ->(add node-4)-(check data)->(remove node-1)-(check data)
            ->(add node-5)-(check data)->(remove node-2)-(check data)
            ->(add node-6)-(check data)->(remove node-3)-(check data)
    """
    @timeout_decorator.timeout(45*60)
    def test_rolling_upgrade(self):
        logging.info(
            "-------Testing cluster scale rolling upgrade-----------")
        self.write_data(1, "test_rolling_upgrade", 0, 1000)
        self.check_data(1, "test_rolling_upgrade", 0, 1000)

        for x in range(1, 4):
            nid = self.cluster.get_max_nid()
            # 1) add node
            port = int(self.cluster.database_instances[nid].mono_port)
            ip = self.cluster.database_instances[nid].mono_ip
            channel = grpc.insecure_channel("{}:{}".format(ip, port+1))
            stub = cc_request_pb2_grpc.CcRpcServiceStub(channel)
            delta_hosts = ["127.0.0.1"]
            delta_ports = [port + 100]

            # 1.1) add node to cluster
            add_node_unique_id = self.cluster.get_next_cluster_id()
            logging.info(f"AddNode Unique id = {add_node_unique_id}")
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
            config_file_path = f"{self.test_root_dir}/runtime/test_data/cluster_config{nid}.cnf"
            # Create config file directory if it doesn't exist
            os.makedirs(os.path.dirname(config_file_path), exist_ok=True)
            with open(config_file_path, "w") as f:
                f.write(cluster_config)
            custom_config = {'cluster_config_file': ['cluster', config_file_path]}
            logging.info(
                f"Scale event has now reached cluster config stage. Starting new node-{nid+1}...")

            # 1.2) Start new node, make the new nodes connect to previous log servers.
            new_mono_port = delta_ports[0]
            new_server_port = new_mono_port - 10000
            new_nid = self.cluster.add_single_node(
                new_server_port, new_mono_port, custom_config)
            assert new_nid == nid + 1
            self.wait_until_node_count(stub, 4)
            time.sleep(1)
            # Try to connect to the new added node
            self.connections[new_nid] = self.cluster.get_connection(
                new_nid, 180)

            logging.info(
                f"New nodes have been added into the cluster. Now starting to migrate data...")
            self.wait_until_scale_status(
                stub, add_node_unique_id, cc_request_pb2.ClusterScaleStatus.FINISHED)

            # 1.3) check data through node-1
            self.check_data(nid, "test_rolling_upgrade", 0, 1000*x)
            # check data through node-2
            self.check_data(new_nid, "test_rolling_upgrade", 0,  1000*x)
            logging.info(f"Cluster scale add-node-{nid} is finished.")

            # 1.4) write data on node-2
            self.write_data(new_nid, "test_rolling_upgrade",
                            1000*x,  1000*(x+1))
            self.check_data(new_nid, "test_rolling_upgrade", 0,  1000*(x+1))

            # 2) remove node
            rm_nid = self.cluster.get_min_nid()
            port2 = int(self.cluster.database_instances[new_nid].mono_port)
            ip2 = self.cluster.database_instances[new_nid].mono_ip
            channel2 = grpc.insecure_channel("{}:{}".format(ip2, port2+1))
            stub2 = cc_request_pb2_grpc.CcRpcServiceStub(channel2)
            remove_node_unique_id = self.cluster.get_next_cluster_id()
            logging.info(f"RemoveNode Unique id = {remove_node_unique_id}")
            resp = ClusterScaleTest.cluster_remove_node2(
                stub2,
                [self.cluster.database_instances[rm_nid].mono_ip],
                [int(self.cluster.database_instances[rm_nid].mono_port)],
                remove_node_unique_id,
            )
            self.assertEqual(
                resp.result, cc_request_pb2.ClusterScaleWriteLogResult.SUCCESS)
            self.wait_until_scale_status(
                stub2, remove_node_unique_id, cc_request_pb2.ClusterScaleStatus.FINISHED)
            self.wait_until_node_count(stub2, 3)
            self.cluster.remove_node_by_id(rm_nid)
            self.connections.pop(rm_nid)

            self.check_data(new_nid, "test_rolling_upgrade", 0,  1000*(x+1))
            logging.info(f"Cluster scale remove-node-{rm_nid} is finished.")

            channel.close()


if __name__ == "__main__":
    test_root_dir = os.path.dirname(os.path.dirname(
        os.path.dirname(os.path.abspath(__file__))))
    file_name = os.path.splitext(os.path.basename(__file__))[0]

    test_prep(ClusterScaleTest, test_root_dir, file_name, num_nodes=3)
    if not ClusterScaleTest.storage.is_shared():
        logging.info("Skip ClusterScaleTest for storage is non-shared")
        sys.exit()

    test_run(ClusterScaleTest, test_root_dir)
