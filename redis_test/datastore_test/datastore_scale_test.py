import unittest
import logging

import redis.exceptions
from test_lib import *
import grpc
import test_lib.cc_request_pb2 as cc_request_pb2
import test_lib.cc_request_pb2_grpc as cc_request_pb2_grpc
import test_lib.ds_request_pb2 as ds_request_pb2
import test_lib.ds_request_pb2_grpc as ds_request_pb2_grpc
import time
import timeout_decorator
import threading


# Before running the tests, we need to run
# "sudo /bin/python3 ~/monograph_test/Setup.py install"


class DataStoreScaleTest(unittest.TestCase):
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
        while True:
            st = stub.CheckClusterScaleStatus(req).status
            if st == status:
                break
            logging.info(f"waiting scale status, event {id}, status {st}, expect {status}")
            time.sleep(1)

    # @classmethod
    # def wait_util_config_updated(cls, stub, new_cluster_size):
    #     req = cc_request_pb2.CheckClusterConfigIsUpdatedRequest(
    #         cluster_size=new_cluster_size)
    #     while stub.CheckClusterConfigIsUpdated(req).finished == False:
    #         time.sleep(1)

    @classmethod
    def wait_until_node_count(cls, stub, cnt):
        req = cc_request_pb2.GetClusterNodesRequest()
        while True:
            resp = stub.GetClusterNodes(req)
            if resp.error == False and len(resp.host_list) == cnt:
                break
            time.sleep(1)
    
    def new_ds_migration_event_id(self):
        cid = f"migration_id#{uuid.uuid1()}"
        return cid

    def wait_datastore_migration(self, stub, event_id):
        req = ds_request_pb2.ShardMigrateStatusRequest(event_id=event_id)
        while stub.ShardMigrateStatus(req).finished == False:
            time.sleep(1)
    
    def wait_datastore_migration2(self, node_id, event_id):
        ip = self.cluster.database_instances[node_id].mono_ip
        port = int(self.cluster.database_instances[node_id].mono_port)
        ds_port = port + 7
        ds_channel = grpc.insecure_channel(f"{ip}:{ds_port}")
        ds_stub = ds_request_pb2_grpc.DataStoreRpcServiceStub(ds_channel)
        
        req = ds_request_pb2.ShardMigrateStatusRequest(event_id=event_id)
        while ds_stub.ShardMigrateStatus(req).finished == False:
            time.sleep(1)

        ds_channel.close()

    def fault_inject_to_datastore_service(self, node_id, fault_name, fault_paras):
        ip = self.cluster.database_instances[node_id].mono_ip
        port = int(self.cluster.database_instances[node_id].mono_port)
        ds_port = port + 7
        ds_channel = grpc.insecure_channel(f"{ip}:{ds_port}")
        ds_stub = ds_request_pb2_grpc.DataStoreRpcServiceStub(ds_channel)
        
        req = ds_request_pb2.FaultInjectRequest(fault_name=fault_name,fault_paras=fault_paras)
        while ds_stub.FaultInjectForTest(req).finished == False:
            time.sleep(1)
        ds_channel.close()
        logging.info(f"fault inject to DataStore node {node_id}")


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

        bootstrap(
            self.install_path,
            self.num_nodes,
            self.test_root_dir,
            self.storage,
            self.dbtype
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
        
        self.remove_all_nodes()
        # restore to node1
        nid = self.cluster.add_single_node(7479, 17479, do_start=False)
        self.assertEqual(nid, 1)

    def stop_all_nodes(self) -> None:
        for instance in self.cluster.database_instances.values():
            instance.stop()
    
    def remove_all_nodes(self) -> None:
        nodes = list(self.cluster.database_instances.keys())
        for nid in nodes:
            self.cluster.remove_node_by_id(nid)
            self.connections.pop(nid)

    def start_all_nodes(self) -> None:
        # start database instance
        for instance in self.cluster.database_instances.values():
            if not instance.check_started():
                logging.info(f"starting nodes")
                instance.restart()
        for nid in self.cluster.database_instances:
            if nid not in self.connections:
                self.connections[nid]=self.cluster.get_connection(nid, 180)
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
        # for i in range(key_from, key_end):
        #     conn.set(f"{prefix}_key{i}", f"{prefix}_value{i}")
        i=key_from
        while i < key_end :
            try:
                conn.set(f"{prefix}_key{i}", f"{prefix}_value{i}")            
            except redis.exceptions.ResponseError as e:
                logging.info(
                    f"Response error on set key {prefix}_key{i}, error:{e}")
                time.sleep(0.1)
                continue
            i += 1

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
        # for i in range(key_from, key_end):
        #     res = conn.get(f"{prefix}_key{i}")
        #     self.assertEqual(res, f"{prefix}_value{i}")
        i = key_from
        while i < key_end:
            try:
                res = conn.get(f"{prefix}_key{i}")
                self.assertEqual(res, f"{prefix}_value{i}")          
            except redis.exceptions.ResponseError as e:
                logging.info(
                    f"Response error on get key {prefix}_key{i}, error:{e}")
                time.sleep(0.1)
                continue
            i += 1
    
    def check_data_miss_keys(
        self, node_id: int, prefix: str, key_from: int, key_end: int
    ) -> List[str]:
        conn = self.connections[node_id]
        miss_keys = []
        i = key_from
        while i < key_end:
            try:
                res = conn.get(f"{prefix}_key{i}")
                if not res:
                    miss_keys.append(f"{prefix}_key{i}")
            except redis.exceptions.ResponseError as e:
                print(e)
            i += 1
        return miss_keys

    """
     add new node after server-nid, server port of new node is {"port of nid" + 100}
    """
    def _add_new_node(self, nid):
        port = int(self.cluster.database_instances[nid].mono_port)
        ip = self.cluster.database_instances[nid].mono_ip
        channel = grpc.insecure_channel(f"{ip}:{port+1}")
        stub = cc_request_pb2_grpc.CcRpcServiceStub(channel)
        
        delta_hosts = ["127.0.0.1"]
        delta_ports = [port + 100]
        node_cnt = len(self.cluster.database_instances)

        # Add node to cluster
        add_node_unique_id = self.cluster.get_next_cluster_id()
        logging.info(f"Unique id = {add_node_unique_id}")
        resp = self.cluster_add_node(stub, delta_hosts, delta_ports, add_node_unique_id)
        self.assertEqual(resp.result, cc_request_pb2.ClusterScaleWriteLogResult.SUCCESS)

        cluster_config = resp.cluster_config
        # Write cluster config to config file
        config_file_path = f"{self.test_root_dir}/runtime/test_data/cluster_config.cnf"
        custom_config = {'cluster_config_file': ['cluster', config_file_path]}
        # Create config file directory if it doesn't exist
        os.makedirs(os.path.dirname(config_file_path), exist_ok=True)
        with open(config_file_path, "w") as f:
            f.write(cluster_config)

        # Wait for cluster config update
        # self.wait_util_config_updated(stub, 2)
        logging.info("Scale event has now reached cluster config stage. Starting new node-2...")

        # Start new node
        new_mono_port = delta_ports[0]
        new_server_port = new_mono_port - 10000
        new_nid = self.cluster.add_single_node(new_server_port, new_mono_port,
                                                custom_config=custom_config)
        assert new_nid == nid + 1
        
        self.wait_until_node_count(stub, node_cnt+1)
        time.sleep(1)
        self.connections[new_nid] = self.cluster.get_connection(new_nid, 180)
        
        logging.info("New nodes have been added into the cluster. Now starting to migrate data...")
        self.wait_until_scale_status(stub, add_node_unique_id, cc_request_pb2.ClusterScaleStatus.FINISHED)
        
        channel.close()
        return new_nid, new_mono_port

    # return migration event_id
    def _migrate_datastore(self, migrate_shard, from_nid, to_nid, wait_migrating=True):
        ip = self.cluster.database_instances[from_nid].mono_ip
        port1 = int(self.cluster.database_instances[from_nid].mono_port)
        from_ds_port = port1 + 7

        port2 = int(self.cluster.database_instances[to_nid].mono_port)
        to_ds_port = port2 + 7


        event_1 = self.new_ds_migration_event_id()
        ds_channel1 = grpc.insecure_channel(f"{ip}:{from_ds_port}")
        ds_stub1 = ds_request_pb2_grpc.DataStoreRpcServiceStub(ds_channel1)
        ds_req1 = ds_request_pb2.ShardMigrateRequest(
            event_id=event_1,
            shard_id=migrate_shard,
            to_node_host=ip,
            to_node_port=to_ds_port
        )
        resp = ds_stub1.ShardMigrate(request=ds_req1)
        self.assertEqual(resp.error_code, 0)

        # Wait for migration
        if wait_migrating:
            self.wait_datastore_migration(ds_stub1, event_id=event_1)
            logging.info("Data store migration finished.")

        ds_channel1.close()
        return event_1

    """
        - server_nid: the server to handler the request
        - remove_nid: the node to remove
    """
    def _remove_node(self, server_nid, remove_nid):
        server_port = int(self.cluster.database_instances[server_nid].mono_port)
        server_ip = self.cluster.database_instances[server_nid].mono_ip
        channel = grpc.insecure_channel(f"{server_ip}:{server_port+1}")
        stub = cc_request_pb2_grpc.CcRpcServiceStub(channel)
        node_cnt = len(self.cluster.database_instances)
        
        remove_node_unique_id = self.cluster.get_next_cluster_id()
        logging.info(f"Unique id = {remove_node_unique_id}")
        resp = self.cluster_remove_node2(
            stub,
            [self.cluster.database_instances[remove_nid].mono_ip],
            [int(self.cluster.database_instances[remove_nid].mono_port)],
            remove_node_unique_id,
        )
        self.assertEqual(resp.result, cc_request_pb2.ClusterScaleWriteLogResult.SUCCESS)
        
        self.wait_until_scale_status(stub, remove_node_unique_id, cc_request_pb2.ClusterScaleStatus.FINISHED)
        self.wait_until_node_count(stub, node_cnt-1)
        self.cluster.remove_node_by_id(remove_nid)
        self.connections.pop(remove_nid)
        
        channel.close()

    """
    test: (start node-1)-(write data)->(add node-2)-(check data)
            ->(migrate data_store and wait)-(check data)->(remove node-1)
            ->(check data)
    """
    @timeout_decorator.timeout(45 * 60)
    def test_ds_migrate(self):
        logging.info("-------Testing data store migration-----------")
        self.write_data(1, "test_ds_migrate", 0, 5000)
        self.check_data(1, "test_ds_migrate", 0, 5000)

        nid = self.cluster.get_max_nid()
        port = int(self.cluster.database_instances[nid].mono_port)
        ip = self.cluster.database_instances[nid].mono_ip

        # 1) Add new node
        new_nid, new_mono_port = self._add_new_node(nid)

        # Check data through both nodes
        self.check_data(nid, "test_ds_migrate", 0, 5000)
        self.check_data(new_nid, "test_ds_migrate", 0, 5000)
        logging.info(f"Cluster scale add-node-{new_nid} is finished.")

        # Write data on node-2
        self.write_data(new_nid, "test_ds_migrate", 5000, 5000*2)
        self.check_data(new_nid, "test_ds_migrate", 0, 5000*2)

        # 2) Migrate DataStore
        self._migrate_datastore(0, nid, new_nid, wait_migrating=True)
        
        time.sleep(2)
        # Check data after migration
        self.check_data(nid, "test_ds_migrate", 0, 5000*2)
        self.check_data(new_nid, "test_ds_migrate", 0, 5000*2)

        # Write more data
        self.write_data(nid, "test_ds_migrate", 5000*2, 5000*3)
        self.check_data(new_nid, "test_ds_migrate", 0, 5000*3)

        # 3) Remove node-1
        self._remove_node(new_nid, nid)
        logging.info(f"Cluster scale remove-node-{nid} is finished.")

        time.sleep(2)
        self.check_data(new_nid, "test_ds_migrate", 0, 5000*3)
    

    """
    test: (start node-1)-(write data)->(add node-2)-(check data)
            ->(migrate data_store)-(writing data)-(wait for migrate)-(check data)
            ->(remove node-1)->(check data)
    """
    @timeout_decorator.timeout(45 * 60)
    def test_ds_migrate_with_write(self):
        logging.info("-------Testing data store migration with write-----------")
        self.write_data(1, "test_ds_migrate_with_write", 0, 5000)
        self.check_data(1, "test_ds_migrate_with_write", 0, 5000)

        nid = self.cluster.get_max_nid()
        port = int(self.cluster.database_instances[nid].mono_port)
        ip = self.cluster.database_instances[nid].mono_ip

        # 1) Add new node
        new_nid, new_mono_port = self._add_new_node(nid)

        # Check data through both nodes
        self.check_data(nid, "test_ds_migrate_with_write", 0, 5000)
        self.check_data(new_nid, "test_ds_migrate_with_write", 0, 5000)
        logging.info("Cluster scale add-node-2 is finished.")

        # Write data on node-2
        self.write_data(new_nid, "test_ds_migrate_with_write", 5000, 5000*2)
        self.check_data(new_nid, "test_ds_migrate_with_write", 0, 5000*2)

        # 2) Migrate DataStore
        event_1 = self._migrate_datastore(0, nid, new_nid,wait_migrating=False)

        # 2.1) write data during migration
        self.write_data(new_nid, "test_ds_migrate_with_write", 5000*2, 5000*3)

        # 2.2) wait
        self.wait_datastore_migration2(nid, event_id=event_1)

        # 2.3) Check data after migration
        self.check_data(nid, "test_ds_migrate_with_write", 0, 5000*3)
        self.check_data(new_nid, "test_ds_migrate_with_write", 0, 5000*3)

        # Write more data
        self.write_data(nid, "test_ds_migrate_with_write", 5000*3, 5000*4)
        self.check_data(new_nid, "test_ds_migrate_with_write", 0, 5000*4)

        # 3) Remove node-1
        self._remove_node(new_nid, nid)
        logging.info(f"Cluster scale remove-node-{nid} is finished.")

        time.sleep(2)
        self.check_data(new_nid, "test_ds_migrate_with_write", 0, 5000*4)


    """
    test: (start node-1)-(write data)->(add node-2)-(check data)
            ->(fault inject)
            ->(migrate data_store)-(node will crash)-(wait for migrate)-(check data)
            ->(remove node-1)->(check data)
    """
    def t_ds_migrate_recover(self, fault_inject_name, nid_to_crash):
        logging.info("-------Testing data store migration recover-----------")
        self.write_data(1, "t_ds_migrate_recover", 0, 5000)
        self.check_data(1, "t_ds_migrate_recover", 0, 5000)
        
        nid = self.cluster.get_max_nid()
        assert (nid == 1)
        port = int(self.cluster.database_instances[nid].mono_port)
        ip = self.cluster.database_instances[nid].mono_ip

        # 1) Add new node
        new_nid, new_mono_port = self._add_new_node(nid)
        # Check data through both nodes
        self.check_data(nid, "t_ds_migrate_recover", 0, 5000)
        self.check_data(new_nid, "t_ds_migrate_recover", 0, 5000)
        logging.info("Cluster scale add-node-2 is finished.")
        # Write data on node-2
        self.write_data(new_nid, "t_ds_migrate_recover", 5000, 5000*2)
        self.check_data(new_nid, "t_ds_migrate_recover", 0, 5000*2)

        if nid_to_crash > new_nid:
            # start node3 if necessary
            new_nid2, new_mono_port2 = self._add_new_node(new_nid)
            self.assertEqual(nid_to_crash, new_nid2)
        assert (nid_to_crash in self.connections)

        # 2) Fault inject 
        # conn = self.connections[nid]
        # conn.execute_command("fault_inject", fault_inject_name, -1, "action=panic")
        self.fault_inject_to_datastore_service(nid, fault_inject_name, "action=panic")
        self.fault_inject_to_datastore_service(new_nid, fault_inject_name, "action=panic")
        time.sleep(1)

        # 3) Migrate DataStore from node1->node2
        event_1 = self._migrate_datastore(0, nid, new_nid, wait_migrating=False)
        # 3.1) wait crash and restart node
        crash_reconnect(self, nid_to_crash-1, {})
        # 3.2) wait migration
        self.wait_datastore_migration2(nid, event_1)
        # 3.3) check data
        time.sleep(5)

        self.check_data(new_nid, "t_ds_migrate_recover", 0, 5000*2)
        self.check_data(nid, "t_ds_migrate_recover", 0, 5000*2)
        
        self.write_data(new_nid, "t_ds_migrate_recover", 5000*2, 5000*3)
        self.check_data(new_nid, "t_ds_migrate_recover", 0, 5000*3)
        
        # 4) remove fault inject
        # conn = self.connections[nid]
        # conn.execute_command("fault_inject", fault_inject_name, -1, "remove")
        self.fault_inject_to_datastore_service(nid, fault_inject_name, "remove")
        self.fault_inject_to_datastore_service(new_nid, fault_inject_name, "remove")
        time.sleep(1)

        # 5) Remove node-1
        self._remove_node(new_nid, nid)
        logging.info(f"Cluster scale remove-node-{nid} is finished.")

        time.sleep(2)
        self.check_data(new_nid, "t_ds_migrate_recover", 0, 5000*3)
        

    @timeout_decorator.timeout(45 * 60)
    def test_from_node_crash_before_step1(self):
        from_nid = self.cluster.get_max_nid()
        self.t_ds_migrate_recover(fault_inject_name= "panic_before_ds_migration_1", nid_to_crash=from_nid)
    
    @timeout_decorator.timeout(45 * 60)
    def test_from_node_crash_before_step2(self):
        from_nid = self.cluster.get_max_nid()
        self.t_ds_migrate_recover(fault_inject_name= "panic_before_ds_migration_2", nid_to_crash=from_nid)
    
    @timeout_decorator.timeout(45 * 60)
    def test_from_node_crash_before_step3(self):
        from_nid = self.cluster.get_max_nid()
        self.t_ds_migrate_recover(fault_inject_name= "panic_before_ds_migration_3", nid_to_crash=from_nid)
    
    @timeout_decorator.timeout(45 * 60)
    def test_from_node_crash_before_step4(self):
        from_nid = self.cluster.get_max_nid()
        self.t_ds_migrate_recover(fault_inject_name= "panic_before_ds_migration_4", nid_to_crash=from_nid)
       
    @timeout_decorator.timeout(45 * 60)
    def test_target_node_crash_after_open_ds(self):
        target_nid = self.cluster.get_max_nid() + 1 
        self.t_ds_migrate_recover(fault_inject_name= "panic_after_target_open_dsshard", nid_to_crash=target_nid)
    
    @timeout_decorator.timeout(45 * 60)
    def test_target_node_crash_after_switch_rw(self):
        target_nid = self.cluster.get_max_nid() + 1 
        self.t_ds_migrate_recover(fault_inject_name= "panic_after_target_switch_rw", nid_to_crash=target_nid)

    @timeout_decorator.timeout(45 * 60)
    def test_node_crash_before_update_ds_config(self):
        # another_nid = self.cluster.get_max_nid() + 2
        target_nid = self.cluster.get_max_nid() + 1 
        self.t_ds_migrate_recover(fault_inject_name= "panic_before_update_ds_config", nid_to_crash=target_nid)
    
#    @timeout_decorator.timeout(45 * 60)
#    def test_node_crash_after_update_ds_config(self):
#        # another_nid = self.cluster.get_max_nid() + 2
#        target_nid = self.cluster.get_max_nid() + 1 
#        self.t_ds_migrate_recover(fault_inject_name= "panic_after_update_ds_config", nid_to_crash=target_nid)





if __name__ == "__main__":
    test_root_dir = os.path.dirname(os.path.dirname(
        os.path.dirname(os.path.abspath(__file__))))
    file_name = os.path.splitext(os.path.basename(__file__))[0]

    test_prep(DataStoreScaleTest, test_root_dir, file_name, num_nodes=1)
    if DataStoreScaleTest.storage not in [
        KVStore.EloqDssRocksdbCloudS3,
        KVStore.EloqDssEloqStoreLocal,
        KVStore.EloqDssEloqStoreCloud,
    ]:
        logging.info(f"Skip DataStoreScaleTest for storage {DataStoreScaleTest.storage}")
        sys.exit()

    test_run(DataStoreScaleTest, test_root_dir, need_start_eloqdss_server=False)
