
from test_lib import *
from standby_test_base import StandbyTest


class StandbyTestWithWalAndCass(StandbyTest):

    def test_standby_datasync(self):
        super().t_standby_datasync()

    def test_standby_send_msg_eagain(self):
        super().t_standby_send_msg_eagain()

    def test_start_follow_after_missing(self):
        super().t_start_follow_after_missing()

    def test_start_following_along_with_flushdb(self):
        super().t_start_following_along_with_flushdb()

    # @unittest.skip("only run on rocksdb storage enabled")
    # def test_sync_snapshot_rocksdb_storage(self):
    #     super().t_sync_snapshot_rocksdb_storage()

    # @unittest.skip("only run on rocksdb storage enabled")
    # def test_no_snapshot_cant_be_leader(self):
    #     super().t_no_snapshot_cant_be_leader()

    def test_standby_reserve_candidate_until_kv_synced(self):
        super().t_standby_reserve_candidate_until_kv_synced()
    
    def test_node_group_add_peers_and_remove_node(self):
        super().t_node_group_add_peers_and_remove_node()


if __name__ == "__main__":
    test_root_dir = os.path.dirname(os.path.dirname(
        os.path.dirname(os.path.abspath(__file__))))
    file_name = os.path.splitext(os.path.basename(__file__))[0]

    # init configs
    StandbyTestWithWalAndCass.setup_config.cmd_read_catalog = True
    StandbyTestWithWalAndCass.setup_config.checkpointer_interval = 10000
    StandbyTestWithWalAndCass.setup_config.enable_data_store = "true"
    StandbyTestWithWalAndCass.setup_config.enable_wal = "true"
    StandbyTestWithWalAndCass.setup_config.max_standby_lag = 10000
    StandbyTestWithWalAndCass.setup_config.ip_port_list = "127.0.0.1:7479"
    StandbyTestWithWalAndCass.setup_config.standby_ip_port_list = "127.0.0.1:7579|127.0.0.1:7679"
    StandbyTestWithWalAndCass.setup_config.nodes_to_start = [("127.0.0.1", 7479),
                                                             ("127.0.0.1", 7579), ("127.0.0.1", 7679)]
    StandbyTestWithWalAndCass.setup_config.txlog_service_list = "127.0.0.1:9000"
    StandbyTestWithWalAndCass.setup_config.txlog_group_replica_num = 3
    node_count = len(StandbyTestWithWalAndCass.setup_config.nodes_to_start)

    test_prep(StandbyTestWithWalAndCass, test_root_dir,
              file_name, num_nodes=node_count)

    if StandbyTestWithWalAndCass.storage != KVStore.Cassandra:
        print("skip this test for storage is not Cassandra")
        sys.exit(0)
    test_run(StandbyTestWithWalAndCass, test_root_dir)
