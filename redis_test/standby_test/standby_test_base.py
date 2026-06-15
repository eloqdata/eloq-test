import unittest
import logging

import redis.exceptions
from test_lib import *
import grpc
import test_lib.cc_request_pb2 as cc_request_pb2
import test_lib.cc_request_pb2_grpc as cc_request_pb2_grpc
import time
import timeout_decorator
import threading


# Before running the tests, we need to run
# "sudo /bin/python3 ~/eloq_test/Setup.py install"


class StandbyTest(unittest.TestCase):
    setup_config = EloqkvConfig()

    @classmethod
    def setUpClass(cls):
        test_root_dir = os.path.dirname(
            os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        )
        setup_common(cls, test_root_dir)
        if not hasattr(cls, "use_inprocess_eloqdss"):
            cls.use_inprocess_eloqdss = (
                getattr(cls, "storage", None) == KVStore.EloqDssRocksdbCloudS3
            )

    @classmethod
    def tearDownClass(cls):
        pass

    def clean_up(self):
        cleanup_common(self)

    @timeout_decorator.timeout(15 * 60)
    def setUp(self) -> None:
        logging.info(f"setup test case {self._testMethodName}")
        # close connections and stop cluster (no clean)
        cleanup_common(self)
        # clean storage
        if self.setup_config.enable_data_store == "true":
            self.storage_engine.check_running()
            self.storage_engine.clean_up()
            self.storage_engine.check_clean()

        # start logservice
        if self.setup_config.enable_wal == "true":
            for log_id in self.logservice_instance:
                logging.debug(f"start log-server:{log_id}")
                self.logservice_instance[log_id].clean_up()
                self.logservice_instance[log_id].start()
                self.logservice_instance[log_id].check_started()
        # start external eloq-dss-server
        if self.eloqdss_instance:
            self.eloqdss_instance.start()
            self.eloqdss_instance.check_started()

        if self.setup_config.enable_data_store == "true":
            default_inprocess = self.storage == KVStore.EloqDssRocksdbCloudS3
            use_inprocess_eloqdss = getattr(self, "use_inprocess_eloqdss", default_inprocess)
            if self.storage == KVStore.EloqDssRocksdbCloudS3 and not use_inprocess_eloqdss:
                use_inprocess_eloqdss = True
                self.use_inprocess_eloqdss = True
            elif self.storage != KVStore.EloqDssRocksdbCloudS3:
                use_inprocess_eloqdss = False
                self.use_inprocess_eloqdss = False
            if use_inprocess_eloqdss:
                self.external_eloqdss_ip_port = None

            logging.info(f"ip_port_list: {self.setup_config.ip_port_list}")
            logging.info(f"standby_ip_port_list: {self.setup_config.standby_ip_port_list}")
            logging.info(f"voter_ip_port_list: {self.setup_config.voter_ip_port_list}")
            logging.info(f"use_inprocess_eloqdss: {use_inprocess_eloqdss}")
            bootstrap(
                self.install_path,
                self.num_nodes,
                self.test_root_dir,
                self.storage,
                self.dbtype,
                self.external_eloqdss_ip_port,
                self.setup_config.ip_port_list,
                self.setup_config.standby_ip_port_list,
                self.setup_config.voter_ip_port_list,
                use_inprocess_eloqdss=use_inprocess_eloqdss
            )

        self.start_all_nodes()

    @timeout_decorator.timeout(15 * 60)
    def tearDown(self) -> None:
        self.stop_all_nodes()

        if self.setup_config.enable_wal == "true":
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
        self.wait_leader_ready()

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

    def wait_node_online(self, node_id):
        while True:
            try:
                res = self.connections[node_id].get("k1")
                if res is None or res == "v1":
                    logging.info(f"connectted to node {node_id}")
                    break
                time.sleep(1)
            except redis.exceptions.ResponseError:
                logging.info(f"wait for connectting to node {node_id}")
                time.sleep(2)
                pass
            except redis.exceptions.ConnectionError:
                logging.info(f"wait for connectting to node {node_id}")
                time.sleep(2)
                continue

    def is_node_online(self, node_id) -> bool:
        try:
            res = self.connections[node_id].get("k1")
            if res is None or res == "v1":
                return True
        except redis.exceptions.ResponseError:
            return False
        except redis.exceptions.ConnectionError:
            return False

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
        logging.info(f"leader connections {self.leader_conns}")

    def do_set(self, node_id: int, prefix: str, key_from: int, key_end: int):
        conn = self.cluster.database_instances[node_id].get_connection(180)
        for i in range(key_from, key_end):
            conn.set(f"{prefix}_key{i}", f"{prefix}_value{i}")

    def write_data(
        self,
        node_id: int,
        prefix: str,
        key_from: int,
        key_end: int,
        thread_count: int = 4,
    ):
        count_per_thread = (key_end - key_from) // thread_count + 1
        threads = []
        k_from = key_from
        for i in range(thread_count):
            k_end = min(k_from + count_per_thread, key_end)
            threads.append(
                threading.Thread(
                    target=self.do_set, args=(node_id, prefix, k_from, k_end)
                )
            )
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

    def check_data_miss_cnt(
        self, node_id: int, prefix: str, key_from: int, key_end: int
    ) -> int:
        conn = self.connections[node_id]
        miss_cnt = 0
        for i in range(key_from, key_end):
            res = conn.get(f"{prefix}_key{i}")
            if not res:
                miss_cnt += 1
        return miss_cnt

    def do_lpush(self, node_id: int, list_key: str, key_from: int, key_end: int):
        conn = self.cluster.database_instances[node_id].get_connection(180)
        for i in range(key_from, key_end):
            conn.lpush(list_key, str(i))

    def write_lpush(self, node_id: int, list_key: str, key_from: int, key_end: int,
                    thread_count: int = 4):
        count_per_thread = (key_end-key_from)//thread_count
        if count_per_thread == 0:
            count_per_thread = 1
        threads = []
        k_from = key_from
        for i in range(thread_count):
            k_end = min(k_from+count_per_thread, key_end)
            threads.append(threading.Thread(target=self.do_lpush,
                                            args=(node_id, list_key, k_from, k_end)))
            threads[i].start()
            k_from += count_per_thread
            if k_end == key_end:
                break
        for t in threads:
            t.join()

    def check_llen(self, node_id: int, list_key: str) -> int:
        conn = self.connections[node_id]
        res = conn.llen(list_key)
        return res

    """
    test: (write data1 to leader-N1)->(kill N1)->(check data1 in new leader-N2)
           ->(start N1)->(write data2 to N2)->(kill N2)->(check data2 in N1/N3)
    """

    @timeout_decorator.timeout(90 * 60)
    def t_standby_datasync(self):
        leader_id1 = self.leader_conns[0]

        # 1) write items to leader_node
        print("1-writting items to node ", leader_id1)
        self.write_data(leader_id1, "test_standby_datasync", 0, 10240, 8)
        self.check_data(leader_id1, "test_standby_datasync", 0, 10240)
        print("inserted items 10240")

        time.sleep(2)

        # 2) check data on standby nodes
        print("2-check data on standby nodes")
        for s_id in self.connections:
            if s_id != leader_id1:
                self.check_data(s_id, "test_standby_datasync", 0, 10240)
        print("checked data on standby nodes")

        # 3) kill leader
        self.cluster.database_instances[leader_id1].stop()
        self.cluster.database_instances[leader_id1].wait_until_crash()
        print("3-killed leader node ", leader_id1)

        self.wait_leader_ready()

        # 4) check items in new leader
        leader_id2 = self.leader_conns[0]
        print("4-checking items in new leader ", leader_id2)
        self.check_data(leader_id2, "test_standby_datasync", 0, 10240)
        print("checked items in new leader ", leader_id2)

        # 5) start above-killed leader node
        print("5-starting node ", leader_id1)
        self.cluster.database_instances[leader_id1].restart()
        time.sleep(2)
        self.wait_all_nodes_online()
        self.wait_leader_ready()
        print("restarted node ", leader_id1)

        # 6) insert items and check on all nodes
        if self.leader_conns[0] != leader_id2:
            print(f"leader changed: {leader_id2}->{self.leader_conns[0]}")
            leader_id2 = self.leader_conns[0]
        print("6-writting items to node ", leader_id2)
        self.write_data(leader_id2, "test_standby_datasync", 10240, 20480, 8)
        self.check_data(leader_id2, "test_standby_datasync", 10240, 20480)
        print("inserted items 10240-20480")
        time.sleep(2)
        for s_id in self.connections:
            if s_id != leader_id2:
                self.check_data(s_id, "test_standby_datasync", 10240, 20480)
        print("checked data on standby nodes")

    """
    test: (Let leader-N1 trigger eagain when forwarding msg)->(write data to N1)
            ->(wait N2 fetched discarded msg)->(kill N1)->()
    """

    @timeout_decorator.timeout(45 * 60)
    def t_standby_send_msg_eagain(self):
        # 1) let leader discard some standby messages.
        print("1-FaultInject forward_standby_message_eagain")
        leader_id1 = self.leader_conns[0]
        conn = self.connections[leader_id1]
        conn.execute_command(
            "fault_inject", "forward_standby_message_eagain", -1)
        time.sleep(2)

        # 2) insert items (leader will descard half of standby msgs to send)
        print("2-writting items to node ", leader_id1)
        self.write_data(leader_id1, "test_standby_send_msg_eagain", 0, 2000, 4)
        self.check_data(leader_id1, "test_standby_send_msg_eagain", 0, 2000)
        print("2-inserted items 2000")

        # 3) check data on standby node: must miss some records.
        print("3-check items on standby nodes")
        conn.execute_command(
            "fault_inject", "disable_fetch_record_from_kv", -1)
        time.sleep(2)
        for s_id in self.connections:
            if s_id != leader_id1:
                print(f"checking standby node{s_id} miss message")
                self.check_data(s_id, "test_standby_send_msg_eagain", 0, 2000)
        conn.execute_command(
            "fault_inject", "disable_fetch_record_from_kv", -1, "remove"
        )
        print("checked items on standby nodes")

    """
    test: (Let leader-N1 random discard forward-msg, trigger ckpt)->
          (restart all nodes, primary rocksdb sync to standby, restore to TX) ->
          (disable Record Fetch) -> (check data on all nodes) -> (stop one standby node) ->
          (write to primary) -> (restart standby, disable Record Fetch) -> (check data on standby)
    """

    @timeout_decorator.timeout(45 * 60)
    def t_disable_cache_replacement(self):
        # 1) let leader discard some standby messages.
        leader_id1 = self.leader_conns[0]
        conn = self.connections[leader_id1]
        conn.execute_command(
            "fault_inject", "discard_forward_standby_message", -1)
        time.sleep(2)

        # 2) insert items
        print("2-writting items to node ", leader_id1)
        self.write_data(
            leader_id1, "test_disable_cache_replacement", 0, 10000, 4)
        self.check_data(leader_id1, "test_disable_cache_replacement", 0, 10000)
        print("inserted items 10000")
        for s_id in self.connections:
            if s_id != leader_id1:
                print(f"checking standby node{s_id} miss message")
                miss_cnt = self.check_data_miss_cnt(
                    s_id, "test_disable_cache_replacement", 0, 10000
                )
                self.assertGreaterEqual(miss_cnt, 5000)
                print("standby miss msg count ", miss_cnt)
        # 2) trigger ckpt
        conn.execute_command(
            "fault_inject", "at_once", -1, "action=NOTIFY_CHECKPOINTER"
        )
        # sleep for ckpt
        time.sleep(10)

        # kill standby at first
        for s_id in self.connections:
            if s_id != leader_id1:
                self.cluster.database_instances[s_id].stop()
                self.cluster.database_instances[s_id].wait_until_crash()
        # kill leader later, so leader node will still be
        # the leader node after restart
        self.cluster.database_instances[leader_id1].stop()
        self.cluster.database_instances[leader_id1].wait_until_crash()

        # restart database instances
        for s_id in self.connections:
            self.cluster.database_instances[s_id].restart()

        self.wait_leader_ready()
        self.wait_connections_ready()
        time.sleep(15)
        self.refresh_leader_conns()
        leader_id1 = self.leader_conns[0]

        # disable fetch record from primary node and kv
        for s_id in self.connections:
            conn = self.connections[s_id]
            conn.execute_command("fault_inject", "disable_fetch_record", -1)

        # check data from primary and standby
        for s_id in self.connections:
            self.check_data(s_id, "test_disable_cache_replacement", 0, 10000)

        print("Kill standby and insert another 10000")
        # kill a standby
        sby_id = -1
        for s_id in self.connections:
            if s_id != leader_id1:
                sby_id = s_id
                self.cluster.database_instances[s_id].stop()
                self.cluster.database_instances[s_id].wait_until_crash()
                break
        time.sleep(5)
        self.refresh_leader_conns()
        leader_id1 = self.leader_conns[0]
        print("inserted another items 10000")
        self.write_data(
            leader_id1, "test_disable_cache_replacement", 10000, 20000, 4)
        # 2) trigger ckpt
        conn = self.connections[leader_id1]
        conn.execute_command(
            "fault_inject", "at_once", -1, "action=NOTIFY_CHECKPOINTER"
        )
        # sleep for ckpt
        time.sleep(10)

        # restart sby_id
        self.cluster.database_instances[sby_id].restart()
        self.wait_connections_ready()
        # wait tx cache restore finish
        time.sleep(15)
        self.refresh_leader_conns()

        # disable fetch record from primary node and kv
        conn = self.connections[sby_id]
        conn.execute_command("fault_inject", "disable_fetch_record", -1)

        # check data from primary and standby
        self.check_data(sby_id, "test_disable_cache_replacement", 0, 20000)

    """
    test: (Let leader-N1 random discard forward-msg and disable resend)->(write data to N1)
            ->(wait N2 trigger on_start_following)->(kill N1)->(check N2)
    """

    @timeout_decorator.timeout(90 * 60)
    def t_start_follow_after_missing(self):
        # 1) let leader discard some standby messages.
        leader_id1 = self.leader_conns[0]
        conn = self.connections[leader_id1]

        # 2) insert items
        print("2-writting items to node ", leader_id1)
        self.write_lpush(
            leader_id1, "test_start_follow_after_missing", 0, 100, 4)
        leader_llen = self.check_llen(
            leader_id1, "test_start_follow_after_missing")
        self.assertEqual(leader_llen, 100)
        print("leader node: item count 100")

        time.sleep(2)

        # fault inject:
        conn.execute_command(
            "fault_inject", "discard_forward_standby_message", -1)
        time.sleep(2)

        print("3-writting items to node ", leader_id1)
        self.write_lpush(
            leader_id1, "test_start_follow_after_missing", 100, 20200, 4)
        leader_llen = self.check_llen(
            leader_id1, "test_start_follow_after_missing")
        self.assertEqual(leader_llen, 20200)
        print("leader node: item count 20200")

        time.sleep(2)
        for s_id in self.connections:
            if s_id != leader_id1:
                print(f"checking standby node{s_id} miss message")
                llen = self.check_llen(s_id, "test_start_follow_after_missing")
                self.assertEqual(llen, 100)
                print("standby llen ", llen)

        # 4) insert new items to trigger on_start_following(also clear ccm)
        # if the "buffered_cmd_cnt_" is more than "max_standby_lag",
        # then trigger OnStartFollowing. Now, "max_standby_lag" is set to 10000 in this tests.
        conn.execute_command(
            "fault_inject", "discard_forward_standby_message", -1, "remove"
        )
        time.sleep(2)

        print("4-inserting items 22000-22100")
        self.write_lpush(
            leader_id1, "test_start_follow_after_missing", 20200, 20220, 4)
        leader_llen = self.check_llen(
            leader_id1, "test_start_follow_after_missing")
        self.assertEqual(leader_llen, 20220)
        print(f"checked llen on leader{leader_id1} : {leader_llen}")

        # standby must have resubscribed. wait for snaphshot to sync
        time.sleep(10)
        self.wait_all_nodes_online()

        # self.do_lpush(
        #    leader_id1, "test_start_follow_after_missing", 22100, 22200)
        # time.sleep(2)
        for s_id in self.connections:
            if s_id != leader_id1:
                print(f"checking standby node{s_id} llen")
                llen = self.check_llen(s_id, "test_start_follow_after_missing")
                self.assertEqual(llen, 20220)
                print("standby llen ", llen)

    """
    test: (fault inject to all nodes)->(flushdb)->(standby nodes trigger on_start_following)
            ->(check catalogs version on standby nodes)
    """

    @timeout_decorator.timeout(90 * 60)
    def t_start_following_along_with_flushdb(self):
        # 1) let leader discard some standby messages.
        leader_id1 = self.leader_conns[0]
        conn = self.connections[leader_id1]
        conn.execute_command(
            "fault_inject", "standby_forward_ddl_trigger_start_following", -1
        )
        time.sleep(1)

        # 2) insert data and flushdb
        self.write_data(
            leader_id1, "test_ddl_trigger_start_following", 0, 100, 4)
        conn.flushdb()

        # wait flushdb finish on standby nodes
        time.sleep(5)

        self.write_data(
            leader_id1, "test_ddl_trigger_start_following", 1000, 2000, 4)
        time.sleep(1)
        print("2-checking items(0-100) must not on leader ", leader_id1)
        miss_cnt = self.check_data_miss_cnt(
            leader_id1, "test_ddl_trigger_start_following", 0, 100
        )
        self.assertEqual(100, miss_cnt)
        print("checking items(1000-2000) must on leader ", leader_id1)
        self.check_data(
            leader_id1, "test_ddl_trigger_start_following", 1000, 2000)

        # 3) kill leader
        self.cluster.database_instances[leader_id1].stop()
        self.cluster.database_instances[leader_id1].wait_until_crash()
        print("3-killed leader node ", leader_id1)

        self.wait_leader_ready()

        # 4) check data on new leader (0-100 must not on; 1000-2000 must on;)
        leader_id2 = self.leader_conns[0]
        conn = self.connections[leader_id2]
        print("4-checking items(0-100) must not in new leader ", leader_id2)
        time.sleep(5)
        miss_cnt = self.check_data_miss_cnt(
            leader_id2, "test_ddl_trigger_start_following", 0, 100
        )
        self.assertEqual(100, miss_cnt)

        print("4-checking items(1000-2000) must in new leader ", leader_id2)
        self.check_data(
            leader_id2, "test_ddl_trigger_start_following", 1000, 2000)

    """
    test: (start all nodes)->(insert data)->(trigger checkpoint on all nodes)
            ->(kill one standby node and clear its storage) -> (insert new data)
            ->(start the node)->(check all data must be on the node)
    """

    @timeout_decorator.timeout(90 * 60)
    def t_sync_snapshot_rocksdb_storage(self):
        if (
            self.setup_config.enable_data_store == "false"
            or self.storage.is_shared()
        ):
            print("skip this test case")
            return

        leader_id1 = self.leader_conns[0]
        conn = self.connections[leader_id1]

        # 1) write items to leader_node
        print("1-writting items to node ", leader_id1)
        self.write_data(
            leader_id1, "test_sync_snapshot_rocksdb_storage", 0, 1000, 4)
        self.check_data(
            leader_id1, "test_sync_snapshot_rocksdb_storage", 0, 1000)
        print("inserted items 1000")
        time.sleep(2)

        for s_id in self.connections:
            if s_id != leader_id1:
                self.check_data(
                    s_id, "test_sync_snapshot_rocksdb_storage", 0, 1000)

        # 2) trigger ckpt
        conn.execute_command(
            "fault_inject", "at_once", -1, "action=NOTIFY_CHECKPOINTER"
        )
        # wait ckpt
        time.sleep(5)

        # 3) stop one standby node
        s_id = None
        for s_id in self.connections:
            if s_id != leader_id1:
                break
        self.cluster.database_instances[s_id].stop()
        self.cluster.database_instances[s_id].wait_until_crash()
        self.storage_engine.clean_up_node(s_id)
        print("3-killed standby node ", s_id)

        # 4) write new items to leader_node
        print("4-writting new items to node ", leader_id1)
        self.write_data(
            leader_id1, "test_sync_snapshot_rocksdb_storage", 1000, 2000, 4)
        self.check_data(
            leader_id1, "test_sync_snapshot_rocksdb_storage", 1000, 2000)
        print("inserted items 1000-2000")

        # 5) restart the killed node
        self.cluster.database_instances[s_id].restart()
        self.wait_node_online(s_id)
        print(f"5-restarted node {s_id}")

        # 6) check data on the killed node
        print(f"6-checking items 1000 on node {s_id}")
        self.check_data(s_id, "test_sync_snapshot_rocksdb_storage", 0, 2000)
        print("checked items 2000")

    """
    test: (start all nodes)->(insert data to leader1)->(FaultInject disable_sync_snapshot_to_standby)->
            (kill 2 standby nodes)->(remove rocksdb_data of the 2 standby nodes)->
            (restart the 2 standby nodes)->(leader1 must be voted as leader)->(kill leader)->
            (the other two node cant be leader)->(restart the leader, it must be voted as leader)
    """

    @timeout_decorator.timeout(90 * 60)
    def t_no_snapshot_cant_be_leader(self):
        if (
            self.setup_config.enable_data_store == "false"
            or self.storage.is_shared()
        ):
            print("skip this test")
            return

        leader_id1 = self.leader_conns[0]
        conn = self.connections[leader_id1]

        # 1) write items to leader_node
        print("1-writting items to node ", leader_id1)
        self.write_data(
            leader_id1, "test_no_snapshot_cant_be_leader", 0, 1000, 4)
        self.check_data(leader_id1, "test_no_snapshot_cant_be_leader", 0, 1000)
        time.sleep(2)

        # 2) trigger ckpt
        conn.execute_command(
            "fault_inject", "at_once", -1, "action=NOTIFY_CHECKPOINTER"
        )
        # wait ckpt
        time.sleep(5)

        # 3) disable_sync_snapshot_to_standby
        conn.execute_command(
            "fault_inject", "disable_sync_snapshot_to_standby", -1)

        # 4) kill standby nodes, remove their rocksdb_storage and restart
        for s_id in self.connections:
            if s_id != leader_id1:
                self.cluster.database_instances[s_id].stop()
                self.cluster.database_instances[s_id].wait_until_crash()
                self.storage_engine.clean_up_node(s_id)
                print("4-killed standby node and remove its rocksdb_data ", s_id)

        for s_id in self.connections:
            if s_id != leader_id1:
                self.cluster.database_instances[s_id].restart()

        self.wait_leader_ready()
        self.wait_connections_ready()

        # 5) check new leader data
        leader_id2 = self.leader_conns[0]
        self.assertEqual(leader_id1, leader_id2)
        self.check_data(leader_id2, "test_no_snapshot_cant_be_leader", 0, 1000)

        # 6) kill leader2, two standby cant be leader
        self.cluster.database_instances[leader_id2].stop()
        self.cluster.database_instances[leader_id2].wait_until_crash()
        time.sleep(10)

        self.refresh_leader_conns()
        self.refresh_leader_conns()
        self.refresh_leader_conns()
        self.assertEqual(len(self.leader_conns), 0)
        print("checked no leader after kill leader ", leader_id2)

        # 7) start leader2, leader2 will be leader
        self.cluster.database_instances[leader_id2].restart()
        print("restart leader ", leader_id2)
        self.wait_leader_ready()
        leader_id3 = self.leader_conns[0]
        self.assertEqual(leader_id3, leader_id2)
        conn = self.connections[leader_id3]
        self.check_data(leader_id3, "test_no_snapshot_cant_be_leader", 0, 1000)
        print("7-checked items 1000 on new leader ", leader_id3)

        conn.execute_command(
            "fault_inject", "disable_sync_snapshot_to_standby", -1, "remove"
        )
        time.sleep(5)
        self.wait_all_nodes_online()
        for s_id in self.connections:
            if s_id != leader_id1:
                self.check_data(
                    leader_id3, "test_no_snapshot_cant_be_leader", 0, 1000)
                print("7-checked items 1000 on standby node ", s_id)

    """
    test: (start all nodes)->(insert data to leader1)->(FaultInject disable_sync_snapshot_to_standby)->
         (restart one standby node)->(the standby node must remain candidate)->(remove FaultInject)
         -> (the standby node is online)  
    """
    @timeout_decorator.timeout(90 * 60)
    def t_standby_reserve_candidate_until_kv_synced(self):
        if self.setup_config.enable_data_store == "false":
            print("skip this test")
            return

        leader_id1 = self.leader_conns[0]
        conn = self.connections[leader_id1]

        # 1) write items to leader_node
        print("1-writting items to node ", leader_id1)
        self.write_data(
            leader_id1, "t_standby_reserve_candidate_until_kv_synced", 0, 1000, 4)
        self.check_data(
            leader_id1, "t_standby_reserve_candidate_until_kv_synced", 0, 1000)
        time.sleep(2)
        # check data on standby nodes
        for s_id in self.connections:
            if s_id != leader_id1:
                self.check_data(
                    s_id, "t_standby_reserve_candidate_until_kv_synced", 0, 1000)

        # 2) FaultInject disable_sync_snapshot_to_standby
        conn.execute_command(
            "fault_inject", "disable_sync_snapshot_to_standby", -1)

        # 3) restart standby node
        standby_node = None
        for s_id in self.connections:
            if s_id != leader_id1:
                standby_node = s_id
                break
        self.cluster.database_instances[standby_node].stop()
        self.cluster.database_instances[standby_node].wait_until_crash()
        self.cluster.database_instances[s_id].restart()

        self.wait_connections_ready()

        # 4) check killed-node not online
        self.assertEqual(self.is_node_online(standby_node), False)
        time.sleep(5)
        self.assertEqual(self.is_node_online(standby_node), False)

        # 5) remove FaultInject, trigger RequestStorageSnapshotSync through checkpoint
        conn.execute_command(
            "fault_inject", "disable_sync_snapshot_to_standby", -1, "remove")
        time.sleep(1)

        # trigger retry "RequestStorageSnapshotSync" through checkpointer
        conn.execute_command("fault_inject", "at_once", -1,
                             "action=NOTIFY_CHECKPOINTER")
        retry = 60
        is_online = False
        while not is_online and retry > 0:
            retry -= 1
            is_online = self.is_node_online(standby_node)
            if is_online:
                print(f"standby node {standby_node} is online")
                break
            print(f"standby node {standby_node} is not online")
            time.sleep(1)

        self.assertEqual(is_online, True)

        self.check_data(
            standby_node, "t_standby_reserve_candidate_until_kv_synced", 0, 1000)

    @classmethod
    def node_group_add_peers(cls, stub, ng_id, delta_hosts, delta_ports, is_candidates, id):
        req = cc_request_pb2.NodeGroupAddPeersRequest(
            ng_id=ng_id,
            host_list=delta_hosts,
            port_list=delta_ports,
            is_candidate=is_candidates,
            id=id,
        )
        resp = stub.NodeGroupAddPeers(req)
        logging.info(f"node_group_add_peers full response = {resp}")
        logging.info(f"response type = {type(resp)}")
        logging.info(f"response dir = {dir(resp)}")
        logging.info(f"node_group_add_peers resp.cluster_config = {resp.cluster_config}")
        return resp

    @classmethod
    def cluster_remove_node_by_id(cls, stub, id, host_list, port_list):
        req = cc_request_pb2.ClusterRemoveNodeRequest(
            id=id,
            host_list=host_list,
            port_list=port_list
        )
        resp = stub.ClusterRemoveNode(req)
        logging.info(f"cluster_remove_node full response = {resp}")
        logging.info(f"response type = {type(resp)}")
        logging.info(f"response dir = {dir(resp)}")
        logging.info(f"cluster_remove_node resp.cluster_config = {resp.cluster_config}")
        return resp

    """
    test: (insert data to leader) -> (add a peer to existing node group) -> 
          (verify data synchronized) -> (remove current leader) -> 
          (verify new leader elected) -> (verify data consistency across all nodes)
    """
    @timeout_decorator.timeout(90 * 60)
    def t_node_group_add_peers_and_remove_node(self):
        logging.info("-------Testing NodeGroupAddPeers and ClusterRemoveNode-----------")
        
        # 1) Find the current leader
        leader_id = self.leader_conns[0]
        logging.info(f"Current leader is node {leader_id}")
        
        # 2) Write data to the leader
        logging.info(f"Writing data to leader node {leader_id}")
        test_prefix = "test_node_group_ops"
        key_count = 5000
        self.write_data(leader_id, test_prefix, 0, key_count)
        
        # 3) Verify data on leader
        logging.info(f"Verifying data on leader node {leader_id}")
        self.check_data(leader_id, test_prefix, 0, key_count)
        
        # 4) Verify data on standby nodes
        logging.info("Verifying data on standby nodes")
        for s_id in self.connections:
            if s_id != leader_id:
                self.check_data(s_id, test_prefix, 0, key_count)
        
        # 5) Setup gRPC channel to leader for admin operations
        port = int(self.cluster.database_instances[leader_id].mono_port)
        ip = self.cluster.database_instances[leader_id].mono_ip
        channel = grpc.insecure_channel(f"{ip}:{port+1}")
        stub = cc_request_pb2_grpc.CcRpcServiceStub(channel)
        
        # 6) Add a new peer to the node group
        logging.info("Adding a new peer to the node group")
        new_peer_port = port + 300  # Use a different port than existing nodes
        unique_id = self.cluster.get_next_cluster_id()
        logging.info(f"Add node operation unique ID: {unique_id}")
        
        # Assume node group ID 0 (usually the default)
        ng_id = 0
        delta_hosts = ["127.0.0.1"]
        delta_ports = [new_peer_port]
        is_candidates = [True]  # Set as a candidate that can be elected as leader
        
        resp = self.node_group_add_peers(
            stub, 
            ng_id, 
            delta_hosts, 
            delta_ports, 
            is_candidates, 
            unique_id
        )
        
        self.assertEqual(resp.result, cc_request_pb2.ClusterScaleWriteLogResult.SUCCESS)
        
        # Get the cluster config from response
        cluster_config = resp.cluster_config
        config_file_path = f"{self.test_root_dir}/runtime/test_data/cluster_config_add_node.cnf"
        os.makedirs(os.path.dirname(config_file_path), exist_ok=True)
        with open(config_file_path, "w") as f:
            f.write(cluster_config)
        
        # 7) Start the new node
        logging.info(f"Starting new node with port {new_peer_port}")
        new_server_port = new_peer_port - 10000
        custom_config = {'cluster_config_file': ['cluster', config_file_path], 'tx_nodegroup_replica_num': ['cluster', '1']}
        new_node_id = self.cluster.add_single_node(
            new_server_port, 
            new_peer_port, 
            custom_config
        )
        
        # 8) Wait for the new node to join and synchronize
        logging.info(f"Waiting for new node {new_node_id} to join and synchronize")
        self.connections[new_node_id] = self.cluster.get_connection(
            new_node_id, 180)
        self.wait_node_online(new_node_id)
        
        # 9) Verify data on the new node
        logging.info(f"Verifying data on new node {new_node_id}")
        self.check_data(new_node_id, test_prefix, 0, key_count)
        
        # 10) Write more data to ensure replication is working
        logging.info(f"Writing more data to node {leader_id}")
        self.write_data(leader_id, test_prefix, key_count, key_count*2)
        
        # 11) Verify new data across all nodes
        logging.info("Verifying new data across all nodes")
        for node_id in self.connections:
            self.check_data(node_id, test_prefix, key_count, key_count*2)
        
        # 12) Remove the current leader from the node group
        logging.info(f"Removing new node {new_node_id} from the node group")
        remove_id = self.cluster.get_next_cluster_id()
        resp = self.cluster_remove_node_by_id(
            stub,
            remove_id,
            [self.cluster.database_instances[new_node_id].mono_ip],
            [int(self.cluster.database_instances[new_node_id].mono_port)]
        )
        
        self.assertEqual(resp.result, cc_request_pb2.ClusterScaleWriteLogResult.SUCCESS)
        
        # 13) Wait for removal to complete and new leader election
        logging.info("Waiting for leader removal to complete and new leader election")
        req = cc_request_pb2.ClusterScaleStatusRequest(id=remove_id)
        while stub.CheckClusterScaleStatus(req).status != cc_request_pb2.ClusterScaleStatus.FINISHED:
            time.sleep(1)
            
        # Close the channel to the removed leader
        channel.close()
        
        # 14) Wait for new leader election
        logging.info("Waiting for new leader election")
        self.refresh_leader_conns()
        retry_count = 0
        while len(self.leader_conns) == 0 and retry_count < 30:
            time.sleep(1)
            self.refresh_leader_conns()
            retry_count += 1
            
        self.assertGreater(len(self.leader_conns), 0, "No new leader was elected after removing the previous leader")
        new_leader_id = self.leader_conns[0]
        logging.info(f"New leader elected: node {new_leader_id}")
        
        # 15) Verify all data is accessible from the new leader
        logging.info(f"Verifying all data is accessible from new leader {new_leader_id}")
        self.check_data(new_leader_id, test_prefix, 0, key_count*2)
        
        # 16) Write additional data to the new leader
        logging.info(f"Writing additional data to new leader {new_leader_id}")
        self.write_data(new_leader_id, test_prefix, key_count*2, key_count*3)
        
        # 17) Verify all data across remaining nodes
        logging.info("Verifying all data across remaining nodes")
        for node_id in self.connections:
            if node_id != new_node_id:  # Skip the removed node
                self.check_data(node_id, test_prefix, 0, key_count*3)
                
        # 18) Cleanup - remove the new node from our tracking
        self.cluster.remove_node_by_id(new_node_id)
        self.connections.pop(new_node_id)
        
        logging.info("Test completed successfully - NodeGroupAddPeers and ClusterRemoveNode operations verified")

# if __name__ == "__main__":
#     test_root_dir = os.path.dirname(os.path.dirname(
#         os.path.dirname(os.path.abspath(__file__))))
#     file_name = os.path.splitext(os.path.basename(__file__))[0]

#     # StandbyTest.bootstrap = "true"
#     StandbyTest.setup_config.cmd_read_catalog = False
#     StandbyTest.setup_config.checkpointer_interval = 10000
#     StandbyTest.setup_config.enable_data_store = "true"
#     StandbyTest.setup_config.enable_wal = "true"
#     StandbyTest.setup_config.max_standby_lag = 10000
#     StandbyTest.setup_config.ip_port_list = "127.0.0.1:7479"
#     StandbyTest.setup_config.standby_ip_port_list = "127.0.0.1:7579|127.0.0.1:7679"
#     StandbyTest.setup_config.nodes_to_start = [("127.0.0.1", 7479),
#                                                ("127.0.0.1", 7579), ("127.0.0.1", 7679)]
#     StandbyTest.setup_config.txlog_service_list = "127.0.0.1:9000,127.0.0.1:9100,127.0.0.1:9200"
#     StandbyTest.setup_config.txlog_group_replica_num = 1
#     node_count = len(StandbyTest.setup_config.nodes_to_start)

#     # clean runtime dir
#     # runtime_dir = f"{test_root_dir}/runtime"
#     # if os.path.exists(runtime_dir):
#     #     if len(os.listdir(runtime_dir)) > 0:
#     #         shutil.rmtree(runtime_dir)
#     # os.makedirs(runtime_dir)
#     test_prep(StandbyTest, test_root_dir, file_name, num_nodes=node_count)
#     test_run(StandbyTest, test_root_dir)
