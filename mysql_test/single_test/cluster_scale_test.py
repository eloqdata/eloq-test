import unittest
import logging
from test_lib import *
import grpc
import test_lib.cc_request_pb2 as cc_request_pb2
import test_lib.cc_request_pb2_grpc as cc_request_pb2_grpc
import time
import timeout_decorator

# Before running the tests, we need to run
# "sudo /bin/python3 ~/eloq_test/Setup.py install"


class ClusterScaleTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        test_root_dir = os.path.dirname(os.path.dirname(
            os.path.dirname(os.path.abspath(__file__))))
        setup_common(cls, test_root_dir)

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
    def wait_until_scale_status(cls, stub, cid, status):
        req = cc_request_pb2.ClusterScaleStatusRequest(id=cid)
        while stub.CheckClusterScaleStatus(req).status != status:
            time.sleep(1)

    @classmethod
    def wait_until_node_count(cls, stub, cnt):
        req = cc_request_pb2.GetClusterNodesRequest()
        while True:
            resp = stub.GetClusterNodes(req)
            if resp.error == False and len(resp.host_list) == cnt:
                break
            time.sleep(1)

    @timeout_decorator.timeout(15*60)
    def test_add_node(self):
        add_node_unique_id = self.cluster.get_next_cluster_id()
        logging.info(f"unique id = {add_node_unique_id}")

        port = int(self.cluster.database_instances[1].mono_port)
        ip = self.cluster.database_instances[1].mono_ip
        channel = grpc.insecure_channel("{}:{}".format(ip, port+1))
        stub = cc_request_pb2_grpc.CcRpcServiceStub(channel)
        delta_hosts = ["127.0.0.1"]
        delta_ports = [port + 10]
        resp = ClusterScaleTest.cluster_add_node(
            stub,
            delta_hosts,
            delta_ports,
            add_node_unique_id,
        )
        self.assertEqual(
            resp.result, cc_request_pb2.ClusterScaleWriteLogResult.SUCCESS)
        logging.info(
            f"Scale event has now reached cluster config stage. Starting new nodes...")

        # Start new node, make the new nodes connect to previous log servers.
        # Log group scaling is not supported yet.
        cluster_config = resp.cluster_config
        # Write cluster config to config file
        config_file_path = f"{self.test_root_dir}/runtime/test_data/cluster_config2.cnf"
        # Create config file directory if it doesn't exist
        os.makedirs(os.path.dirname(config_file_path), exist_ok=True)
        with open(config_file_path, "w") as f:
            f.write(cluster_config)
        custom_config = {
            'eloq_txlog_service_list': ['mariadb', '127.0.0.1:8012'],
            'eloq_cluster_config_file': ['mariadb', config_file_path]
        }
        self.cluster.add_node(1, custom_config)
        self.wait_until_node_count(stub, 2)
        time.sleep(3)

        # Try to connect to the new added node
        try:
            new_conn = self.cluster.get_connection(2, 60)
        except Error as e:
            logging.error(e)

        try:
            cursor = new_conn.cursor()
            query = "SELECT * FROM mysql.user"
            logging.info(f"Executing simple MySQL SELECT on new added node")
            cursor.execute(query)

            rows = cursor.fetchall()
            self.assertGreater(len(rows), 0)

            cursor.close()
        except mysql.connector.Error as err:
            logging.error(
                f"Error executing query on new node connection: {err}")

        logging.info(
            f"New nodes have been added into the cluster. Now starting to migrate data...")

        self.wait_until_scale_status(
            stub, add_node_unique_id, cc_request_pb2.ClusterScaleStatus.FINISHED)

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
        # txn = resp.tx_number
        self.wait_until_scale_status(
            stub, remove_node_unique_id, cc_request_pb2.ClusterScaleStatus.FINISHED)
        self.wait_until_node_count(stub, 1)
        channel.close()

    def clean_up(self):
        cleanup_common(self)


if __name__ == "__main__":
    test_root_dir = os.path.dirname(os.path.dirname(
        os.path.dirname(os.path.abspath(__file__))))
    file_name = os.path.splitext(os.path.basename(__file__))[0]

    test_prep(ClusterScaleTest, test_root_dir, file_name, num_nodes=1)
    test_run(ClusterScaleTest, test_root_dir)
