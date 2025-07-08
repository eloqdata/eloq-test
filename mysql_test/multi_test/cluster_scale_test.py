import unittest
import logging
from test_lib import *
import grpc
import test_lib.cc_request_pb2 as cc_request_pb2
import test_lib.cc_request_pb2_grpc as cc_request_pb2_grpc
import time
import timeout_decorator
import random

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
    def wait_until_scale_status(cls, stub, id, status):
        req = cc_request_pb2.ClusterScaleStatusRequest(id=id)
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
        logging.info("-------Testing cluster scale add node-----------")
        cursor = self.connections[1].cursor()
        cursor.execute(
            "CREATE TABLE users (c1 char(250), c2 char(250), c3 int primary key)")
        for i in range(8000):
            cursor.execute(
                f"INSERT INTO users values (\"c1\", \"c2\", {i})")
        self.connections[1].commit()
        cluster_scale_tx_node_index = len(self.cluster.database_instances)
        port = int(
            self.cluster.database_instances[cluster_scale_tx_node_index].mono_port)
        ip = self.cluster.database_instances[cluster_scale_tx_node_index].mono_ip
        channel = grpc.insecure_channel("{}:{}".format(ip, port+1))
        stub = cc_request_pb2_grpc.CcRpcServiceStub(channel)
        delta_hosts = ["127.0.0.1"]
        delta_ports = [port + 10]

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

        # Wait until cluster scale reaches cluster config update phase.
        logging.info(
            f"Scale event has now reached cluster config stage. Starting new nodes...")

        # Start new node, make the new nodes connect to previous log servers.
        cluster_config = resp.cluster_config
        # Write cluster config to config file
        config_file_path = f"{self.test_root_dir}/runtime/test_data/cluster_config2.cnf"
        # Create config file directory if it doesn't exist
        os.makedirs(os.path.dirname(config_file_path), exist_ok=True)
        with open(config_file_path, "w") as f:
            f.write(cluster_config)
        custom_config = {
            'eloq_txlog_service_list': ['mariadb', '127.0.0.1:8012 127.0.0.1:8022 127.0.0.1:8032'],
            'eloq_cluster_config_file': ['mariadb', config_file_path]
        }
        self.cluster.add_node(1, custom_config)
        time.sleep(3)

        # Try to connect to the new added node
        try:
            new_conn = self.cluster.get_connection(4, 60)
        except Error as e:
            logging.error(e)

        try:
            new_cursor = new_conn.cursor()
            # Verify new added node can run ddl.
            new_cursor.execute("CREATE TABLE t1 (c1 int)")

            # Verify new added node can run dml.
            new_cursor.execute("INSERT INTO t1 VALUES (1)")

            new_cursor.execute("SELECT * FROM t1")
            rows = new_cursor.fetchall()
            self.assertEqual(rows[0][0], 1)
            new_cursor.execute("DROP TABLE t1")

            new_cursor.close()
        except mysql.connector.Error as err:
            logging.error(
                f"Error executing query on new node connection: {err}")
        logging.info(
            f"New nodes have been added into the cluster. Now starting to migrate data...")

        self.wait_until_scale_status(
            stub, add_node_unique_id, cc_request_pb2.ClusterScaleStatus.FINISHED)
        logging.info(
            f"Cluster scale is finished. Verifying data are consistent after cluster scale.")
        cursor.execute("SELECT count(*) FROM users")
        row = cursor.fetchall()
        self.assertEqual(row[0][0], 8000)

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
        cursor.execute("SELECT count(*) FROM users")
        row = cursor.fetchall()
        self.assertEqual(row[0][0], 8000)
        cursor.execute("DROP TABLE users")
        channel.close()

    @timeout_decorator.timeout(15*60)
    def test_add_node_with_range_splitting(self):
        logging.info(
            "-------Testing cluster scale add node with range splitting-----------")
        cursor = self.connections[1].cursor()
        # create table
        cursor.execute(
            self.data.CREATE_TABLE_QUERY)
        self.connections[1].commit()

        logging.info(
            f"self.data.MULTI_RANGE_ROW_NUM: {self.data.MULTI_RANGE_ROW_NUM}")

        # random insert
        insert_count = 0
        for i in range(self.data.MULTI_RANGE_ROW_NUM * 4):
            if i % 10 != 0:
                values = (i, self.data.ROW_NAME)
                cursor.execute(
                    self.data.INSERT_TABLE_QUERY, values
                )
                insert_count += 1
        self.connections[1].commit()

        cursor.execute(
            f"SELECT count(*) FROM {self.data.TABLE_NAME}")
        row = cursor.fetchall()
        self.assertEqual(
            row[0][0], insert_count)
        self.connections[1].commit()

        # fault inject
        cursor.execute(
            'SET SESSION debug_dbug="+d,eloq;split_flush_range_install_dirty_continue;node_id=-1";'
        )

        # create cluster scale tx
        cluster_scale_tx_node_index = len(self.cluster.database_instances)
        port = int(
            self.cluster.database_instances[cluster_scale_tx_node_index].mono_port)
        ip = self.cluster.database_instances[cluster_scale_tx_node_index].mono_ip
        channel = grpc.insecure_channel("{}:{}".format(ip, port+1))
        stub = cc_request_pb2_grpc.CcRpcServiceStub(channel)
        delta_hosts = ["127.0.0.1"]
        delta_ports = [port + 10]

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
            'eloq_txlog_service_list': ['mariadb', '127.0.0.1:8012 127.0.0.1:8022 127.0.0.1:8032'],
            'eloq_cluster_config_file': ['mariadb', config_file_path]
        }
        self.cluster.add_node(1, custom_config)
        time.sleep(3)
        # sleep 5 seconds
        time.sleep(5)

        # double write
        for i in range(self.data.MULTI_RANGE_ROW_NUM * 4):
            if i % 10 == 0:
                values = (i, self.data.ROW_NAME)
                cursor.execute(
                    self.data.INSERT_TABLE_QUERY, values
                )
        self.connections[1].commit()

        # unset fault inject entry
        cursor.execute(
            'SET SESSION debug_dbug="-d,eloq;split_flush_range_install_dirty_continue;node_id=-1";'
        )

        self.wait_until_scale_status(
            stub, add_node_unique_id, cc_request_pb2.ClusterScaleStatus.FINISHED)
        logging.info(
            f"Cluster scale is finished. Verifying data are consistent after cluster scale.")

        cursor.execute(
            f"SELECT count(*) FROM {self.data.TABLE_NAME}")
        row = cursor.fetchall()
        self.assertEqual(
            row[0][0], self.data.MULTI_RANGE_ROW_NUM * 4)
        self.connections[1].commit()

        cursor.execute(self.data.DROP_TABLE_QUERY)
        self.connections[1].commit()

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
        # close rpc channel
        channel.close()

    @timeout_decorator.timeout(15*60)
    def test_add_node_with_duplicate_migration_tx(self):
        logging.info(
            "-------Testing cluster scale add node with duplicate migration tx-----------")

        cluster_scale_tx_node_index = len(self.cluster.database_instances)

        cursor = self.connections[1].cursor()
        # create table
        cursor.execute(
            self.data.CREATE_TABLE_QUERY)
        self.connections[1].commit()

        for i in range(self.data.SINGLE_RANGE_ROW_NUM):
            values = (i, self.data.ROW_NAME)
            cursor.execute(
                self.data.INSERT_TABLE_QUERY, values
            )
        self.connections[1].commit()

        # set code fault injector
        cursor.execute(
            f'SET SESSION debug_dbug="+d,eloq;retry_notify_migration_op;node_id={cluster_scale_tx_node_index - 1}";'
        )

        # create cluster scale tx
        port = int(
            self.cluster.database_instances[cluster_scale_tx_node_index].mono_port)
        ip = self.cluster.database_instances[cluster_scale_tx_node_index].mono_ip
        channel = grpc.insecure_channel("{}:{}".format(ip, port+1))
        stub = cc_request_pb2_grpc.CcRpcServiceStub(channel)
        delta_hosts = ["127.0.0.1"]
        delta_ports = [port + 10]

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
            'eloq_txlog_service_list': ['mariadb', '127.0.0.1:8012 127.0.0.1:8022 127.0.0.1:8032'],
            'eloq_cluster_config_file': ['mariadb', config_file_path]
        }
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

        new_conn = self.cluster.get_connection(4, 60)
        cursor = new_conn.cursor()
        cursor.execute(
            f"SELECT count(*) FROM {self.data.TABLE_NAME}")
        row = cursor.fetchall()
        self.assertEqual(
            row[0][0], self.data.SINGLE_RANGE_ROW_NUM)
        self.connections[1].commit()

        cursor.execute(self.data.DROP_TABLE_QUERY)
        self.connections[1].commit()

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

        channel.close()

    @timeout_decorator.timeout(15*60)
    def test_cluster_scale_recovery(self):
        logging.info(
            "-------Testing cluster scale recovery-----------")
        cursor = self.connections[1].cursor()
        cluster_scale_tx_node_index = len(self.cluster.database_instances)
        cursor.execute(
            f'SET SESSION debug_dbug="+d,eloq;cluster_config_after_cluster_config_log;node_id=2;action=panic";'
        )
        self.cluster.database_instances[3].set_config(
            "eloq_txlog_service_list", "mariadb", "127.0.0.1:8012 127.0.0.1:8022 127.0.0.1:8032")
        port = int(
            self.cluster.database_instances[cluster_scale_tx_node_index].mono_port)
        ip = self.cluster.database_instances[cluster_scale_tx_node_index].mono_ip
        channel = grpc.insecure_channel("{}:{}".format(ip, port+1))
        stub = cc_request_pb2_grpc.CcRpcServiceStub(channel)
        delta_hosts = ["127.0.0.1"]
        delta_ports = [port + 10]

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

        crash_reconnect(self, 2, {})
        # Refresh channel and stub after restart.
        channel = grpc.insecure_channel("{}:{}".format(ip, port+1))
        stub = cc_request_pb2_grpc.CcRpcServiceStub(channel)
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
            'eloq_txlog_service_list': ['mariadb', '127.0.0.1:8012 127.0.0.1:8022 127.0.0.1:8032'],
            'eloq_cluster_config_file': ['mariadb', config_file_path]
        }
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
        cursor.execute(
            f'SET SESSION debug_dbug="+d,eloq;cluster_config_PostWriteAll_local;node_id=2;action=panic";'
        )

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
        logging.info("Cluster scale is finished")
        channel.close()

    @timeout_decorator.timeout(15*60)
    def test_data_migrate_recovery(self):
        logging.info(
            "-------Testing cluster scale crash before prepare log-----------")
        cursor = self.connections[1].cursor()
        cluster_scale_tx_node_index = len(self.cluster.database_instances)
        cursor.execute(
            f'SET SESSION debug_dbug="+d,eloq;data_migrate_before_prepare_log;node_id=1;action=panic";'
        )
        self.cluster.database_instances[2].set_config(
            "eloq_txlog_service_list", "mariadb", "127.0.0.1:8012 127.0.0.1:8022 127.0.0.1:8032")
        port = int(
            self.cluster.database_instances[cluster_scale_tx_node_index].mono_port)
        ip = self.cluster.database_instances[cluster_scale_tx_node_index].mono_ip
        channel = grpc.insecure_channel("{}:{}".format(ip, port+1))
        stub = cc_request_pb2_grpc.CcRpcServiceStub(channel)
        delta_hosts = ["127.0.0.1"]
        delta_ports = [port + 10]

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
            'eloq_txlog_service_list': ['mariadb', '127.0.0.1:8012 127.0.0.1:8022 127.0.0.1:8032'],
            'eloq_cluster_config_file': ['mariadb', config_file_path]
        }
        self.cluster.add_node(1, custom_config)
        time.sleep(3)
        logging.info(
            f"New nodes have been added into the cluster. Now starting to migrate data...")

        crash_reconnect(self, 1, {})

        self.wait_until_scale_status(
            stub, add_node_unique_id, cc_request_pb2.ClusterScaleStatus.FINISHED)
        logging.info(
            f"Cluster scale is finished.")

        logging.info(
            "-------Testing cluster scale crash after install dirty bucket-----------")
        cursor.execute(
            f'SET SESSION debug_dbug="+d,eloq;data_migrate_after_install_dirty;node_id={len(self.cluster.database_instances)-1};action=panic";'
        )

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
        logging.info("Cluster scale is finished")
        channel.close()

    # def test_add_node_with_drop_table(self):
    #     logging.info(
    #         "-------Testing cluster scale add node with drop table-----------")
    #     cursor = self.connections[1].cursor()
    #     cursor.execute(
    #         "CREATE TABLE test_table (c1 char(250), c2 char(250), c3 int primary key)")
    #     for i in range(8000):
    #         cursor.execute(
    #             f"INSERT INTO test_table values (\"c1\", \"c2\", {i})")

    #     self.connections[1].commit()

    #     cursor.execute(
    #         'SET SESSION debug_dbug="+d,eloq;add_dropped_table_for_test;node_id=-1";'
    #     )

    #     # create cluster scale tx
    #     cluster_scale_tx_node_index = len(self.cluster.database_instances)
    #     port = int(
    #         self.cluster.database_instances[cluster_scale_tx_node_index].mono_port)
    #     ip = self.cluster.database_instances[cluster_scale_tx_node_index].mono_ip
    #     channel = grpc.insecure_channel("{}:{}".format(ip, port+1))
    #     stub = cc_request_pb2_grpc.CcRpcServiceStub(channel)
    #     delta_hosts = ["127.0.0.1"]
    #     delta_ports = [port + 10]

    #     add_node_unique_id = self.cluster.get_next_cluster_id()
    #     logging.info(f"Unique id = {add_node_unique_id}")

    #     resp = ClusterScaleTest.cluster_add_node(
    #         stub,
    #         delta_hosts,
    #         delta_ports,
    #         add_node_unique_id,
    #     )
    #     self.assertEqual(
    #         resp.result, cc_request_pb2.ClusterScaleWriteLogResult.SUCCESS)
    #     # record cluster scale txn

    #     logging.info(
    #         f"Scale event has now reached cluster config stage. Starting new nodes...")

    #     # Start new node, make the new nodes connect to previous log servers.
    #     # Log group scaling is not supported yet.
    #     custom_config = {
    #         'eloq_txlog_service_list': ['mariadb', '127.0.0.1:8012 127.0.0.1:8022 127.0.0.1:8032']}
    #     self.cluster.add_node(1, custom_config)
    #     logging.info(
    #         f"New nodes have been started, notifying cluster scale tx...")

    #     self.wait_until_scale_status(
    #         stub, add_node_unique_id, cc_request_pb2.ClusterScaleStatus.FINISHED)
    #     logging.info(
    #         f"Cluster scale is finished. Verifying data are consistent after cluster scale.")
    #     cursor.execute("SELECT count(*) FROM test_table")
    #     row = cursor.fetchall()
    #     self.assertEqual(row[0][0], 8000)
    #     cursor.execute("DROP TABLE test_table")
    #     cursor.execute(
    #         'SET SESSION debug_dbug="-d,eloq;add_dropped_table_for_test;node_id=-1";'
    #     )

    #     # Scale back to original cluster size
    #     remove_node_unique_id = self.cluster.get_next_cluster_id()
    #     logging.info(f"Unique id = {remove_node_unique_id}")
    #     resp = ClusterScaleTest.cluster_remove_node(
    #         stub,
    #         1,
    #         remove_node_unique_id,
    #     )
    #     self.assertEqual(
    #         resp.result, cc_request_pb2.ClusterScaleWriteLogResult.SUCCESS)
    #     txn = resp.tx_number
    #     self.wait_until_scale_status(
    #         stub, remove_node_unique_id, cc_request_pb2.ClusterScaleStatus.FINISHED)
    #     self.wait_until_node_count(stub, 3)
    #     self.cluster.remove_node(1)
    #     # close rpc channel
    #     channel.close()

    def clean_up(self):
        cleanup_common(self)


if __name__ == "__main__":
    test_root_dir = os.path.dirname(os.path.dirname(
        os.path.dirname(os.path.abspath(__file__))))
    file_name = os.path.splitext(os.path.basename(__file__))[0]

    test_prep(ClusterScaleTest, test_root_dir, file_name, num_nodes=3)
    test_run(ClusterScaleTest, test_root_dir)
