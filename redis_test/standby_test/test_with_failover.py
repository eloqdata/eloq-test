from test_lib import *
from standby_test_base import StandbyTest
import time
import os
import timeout_decorator
import threading
import redis.exceptions
import redis


class StandbyTestWithFailover(StandbyTest):

    def test_01_failover_to_standby(self):
        # Refresh leader connections and identify current leader
        self.refresh_leader_conns()
        leader_id = self.leader_conns[0]
        # Identify standby nodes
        standby_ids = [i for i in self.connections if i != leader_id]
        self.assertTrue(len(standby_ids) > 0, "No standby node found")
        standby_id = standby_ids[0]
        # Resolve standby address (nodes_to_start is 0-indexed, connections keys start at 1)
        ip, port = self.setup_config.nodes_to_start[standby_id - 1]
        standby_addr = f"{ip}:{port}"
        # Trigger a manual failover on the current leader
        conn = self.connections[leader_id]
        conn.execute_command("failover", "to", standby_addr)
        # Allow some time for leader election to complete
        time.sleep(2)
        self.wait_all_nodes_online()
        self.wait_leader_ready()
        new_leader_id = self.leader_conns[0]
        # The standby should now be the leader
        self.assertEqual(
            new_leader_id,
            standby_id,
            f"Expected new leader {standby_id}, got {new_leader_id}",
        )
        # Verify writes on new leader replicate to all nodes
        conn_new = self.connections[new_leader_id]
        test_key = "failover_test_key"
        test_val = "failover_test_val"
        conn_new.set(test_key, test_val)
        for node_id, c in self.connections.items():
            val = c.get(test_key)
            self.assertEqual(val, test_val)

    @timeout_decorator.timeout(5 * 60)
    def test_02_failover_between_transactions(self):
        # Do half of the writes before the failover
        self.refresh_leader_conns()
        old_leader = self.leader_conns[0]
        # Identify standby and its address
        standby_ids = [i for i in self.connections if i != old_leader]
        self.assertTrue(standby_ids, "No standby to failover to")
        standby_id = standby_ids[0]
        ip, port = self.setup_config.nodes_to_start[standby_id - 1]
        standby_addr = f"{ip}:{port}"
        total_keys = 1000
        split = total_keys // 2
        # write first half to the current leader using base method
        self.write_data(old_leader, "failover_tx", 0, split, thread_count=4)
        # trigger a manual failover
        self.connections[old_leader].execute_command("failover", "to", standby_addr)
        # wait until the standby is promoted
        time.sleep(2)
        self.wait_all_nodes_online()
        self.wait_leader_ready()
        new_leader = self.leader_conns[0]
        # write the second half to the new leader
        self.write_data(new_leader, "failover_tx", split, total_keys, thread_count=4)
        # ensure the new leader's writes are replicated: set a marker and wait
        self.refresh_leader_conns()
        self.wait_all_nodes_online()
        # verify all data across all nodes without data loss
        for node_id in self.connections:
            self.check_data(node_id, "failover_tx", 0, total_keys)

    @timeout_decorator.timeout(5 * 60)
    def test_03_failover_abort_incomplete_transactions(self):
        # Trigger failover during concurrent Redis transactions and verify incomplete ones abort
        self.refresh_leader_conns()
        old_leader = self.leader_conns[0]
        standby_ids = [i for i in self.connections if i != old_leader]
        self.assertTrue(standby_ids, "No standby to failover to")
        standby_id = standby_ids[0]
        ip, port = self.setup_config.nodes_to_start[standby_id - 1]
        standby_addr = f"{ip}:{port}"
        txn_count = 10
        # decide how many txns should finish before failover
        commit_threshold = txn_count // 3
        committed = []

        def txn_worker(tid):
            conn = self.connections[old_leader]
            pipe = conn.pipeline(transaction=True)
            k1 = f"txn_{tid}_k1"
            k2 = f"txn_{tid}_k2"
            pipe.set(k1, f"v{tid}_1")
            # vary sleep: first third finish quickly, others wait longer
            if tid < commit_threshold:
                time.sleep(0.1)
            else:
                time.sleep(0.4)
            pipe.set(k2, f"v{tid}_2")
            try:
                pipe.execute()
                committed.append(tid)
            except (redis.exceptions.ResponseError, redis.exceptions.ConnectionError, redis.exceptions.WatchError) as e:
                # swallow pipeline WatchError on transaction abort and log the error
                print(f"Transaction {tid} aborted during failover: {e}")

        # start all transactions concurrently
        threads = []
        for tid in range(txn_count):
            t = threading.Thread(target=txn_worker, args=(tid,))
            t.start()
            threads.append(t)

        # let the first batch start/complete before failover
        time.sleep(0.2)

        # mid-flight failover while transactions still running
        self.connections[old_leader].execute_command(
            "failover", "to", standby_addr
        )
        # wait for the new leader to be ready before verifying results
        time.sleep(2)
        self.wait_all_nodes_online()
        self.wait_leader_ready()

        # wait for all transaction threads to finish
        for t in threads:
            t.join()
        new_leader = self.leader_conns[0]
        # verify only fully committed transactions persist
        for tid in committed:
            for suffix, idx in [("k1", 1), ("k2", 2)]:
                key = f"txn_{tid}_{suffix}"
                val = self.connections[new_leader].get(key)
                self.assertEqual(val, f"v{tid}_{idx}")
        # incomplete transactions should not have any keys
        for tid in set(range(txn_count)) - set(committed):
            for suffix in ["k1", "k2"]:
                key = f"txn_{tid}_{suffix}"
                val = self.connections[new_leader].get(key)
                self.assertIsNone(val)


if __name__ == "__main__":
    test_root_dir = os.path.dirname(
        os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    )
    file_name = os.path.splitext(os.path.basename(__file__))[0]

    # init configs
    StandbyTestWithFailover.setup_config.cmd_read_catalog = True
    StandbyTestWithFailover.setup_config.checkpointer_interval = 10000
    StandbyTestWithFailover.setup_config.enable_data_store = "true"
    StandbyTestWithFailover.setup_config.enable_wal = "false"
    StandbyTestWithFailover.setup_config.max_standby_lag = 10000
    StandbyTestWithFailover.setup_config.ip_port_list = "127.0.0.1:7479"
    StandbyTestWithFailover.setup_config.standby_ip_port_list = (
        "127.0.0.1:7579|127.0.0.1:7679"
    )
    StandbyTestWithFailover.setup_config.nodes_to_start = [
        ("127.0.0.1", 7479),
        ("127.0.0.1", 7579),
        ("127.0.0.1", 7679),
    ]
    StandbyTestWithFailover.setup_config.txlog_service_list = ""
    StandbyTestWithFailover.setup_config.txlog_group_replica_num = 3
    node_count = len(StandbyTestWithFailover.setup_config.nodes_to_start)

    test_prep(StandbyTestWithFailover, test_root_dir, file_name, num_nodes=node_count)
    # need_start_eloqdss_server = True
    # if StandbyTestWithFailover.storage == KVStore.EloqDssEloqStore:
    #     need_start_eloqdss_server = False
    # test_run(StandbyTestWithFailover, test_root_dir, 
    #         need_start_eloqdss_server=need_start_eloqdss_server)
    test_run(StandbyTestWithFailover, test_root_dir, need_start_eloqdss_server=False)