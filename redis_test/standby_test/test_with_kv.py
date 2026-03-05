
from test_lib import *
from standby_test_base import StandbyTest


class StandbyTestWithKv(StandbyTest):

    def test_standby_datasync(self):
        super().t_standby_datasync()

    def test_standby_send_msg_eagain(self):
        super().t_standby_send_msg_eagain()

    def test_start_follow_after_missing(self):
        super().t_start_follow_after_missing()

    def test_start_following_along_with_flushdb(self):
        super().t_start_following_along_with_flushdb()

    def test_sync_snapshot_rocksdb_storage(self):
        super().t_sync_snapshot_rocksdb_storage()

    def test_no_snapshot_cant_be_leader(self):
        super().t_no_snapshot_cant_be_leader()

    def test_standby_reserve_candidate_until_kv_synced(self):
        super().t_standby_reserve_candidate_until_kv_synced()


if __name__ == "__main__":
    test_root_dir = os.path.dirname(os.path.dirname(
        os.path.dirname(os.path.abspath(__file__))))
    file_name = os.path.splitext(os.path.basename(__file__))[0]

    # init configs
    StandbyTestWithKv.setup_config.cmd_read_catalog = True
    StandbyTestWithKv.setup_config.checkpointer_interval = 10000
    StandbyTestWithKv.setup_config.enable_data_store = "true"
    StandbyTestWithKv.setup_config.enable_wal = "false"
    StandbyTestWithKv.setup_config.max_standby_lag = 10000
    StandbyTestWithKv.setup_config.ip_port_list = "127.0.0.1:7479"
    StandbyTestWithKv.setup_config.standby_ip_port_list = "127.0.0.1:7579|127.0.0.1:7679"
    StandbyTestWithKv.setup_config.nodes_to_start = [("127.0.0.1", 7479),
                                                     ("127.0.0.1", 7579), ("127.0.0.1", 7679)]
    StandbyTestWithKv.setup_config.txlog_service_list = ""
    StandbyTestWithKv.setup_config.txlog_group_replica_num = 3
    node_count = len(StandbyTestWithKv.setup_config.nodes_to_start)

    test_prep(StandbyTestWithKv, test_root_dir,
              file_name, num_nodes=node_count)

    # need_start_eloqdss_server = True
    # if StandbyTestWithKv.storage == KVStore.EloqDssEloqStore:
    #     need_start_eloqdss_server = False
    # test_run(StandbyTestWithKv, test_root_dir, 
    #     need_start_eloqdss_server=need_start_eloqdss_server)
    test_run(StandbyTestWithKv, test_root_dir, need_start_eloqdss_server=False)