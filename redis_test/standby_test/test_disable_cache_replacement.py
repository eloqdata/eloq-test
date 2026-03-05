
from test_lib import *
from standby_test_base import StandbyTest


class StandbyTestWithoutCacheReplacement(StandbyTest):

    def test_disable_cache_replacement(self):
        super().t_disable_cache_replacement()

if __name__ == "__main__":
    test_root_dir = os.path.dirname(os.path.dirname(
        os.path.dirname(os.path.abspath(__file__))))
    file_name = os.path.splitext(os.path.basename(__file__))[0]

    # init configs
    StandbyTestWithoutCacheReplacement.setup_config.cmd_read_catalog = True
    StandbyTestWithoutCacheReplacement.setup_config.checkpointer_interval = 10
    StandbyTestWithoutCacheReplacement.setup_config.enable_data_store = "true"
    StandbyTestWithoutCacheReplacement.setup_config.enable_wal = "false"
    StandbyTestWithoutCacheReplacement.setup_config.enable_cache_replacement = "false"
    StandbyTestWithoutCacheReplacement.setup_config.max_standby_lag = 10000
    StandbyTestWithoutCacheReplacement.setup_config.ip_port_list = "127.0.0.1:7479"
    StandbyTestWithoutCacheReplacement.setup_config.standby_ip_port_list = "127.0.0.1:7579|127.0.0.1:7679"
    StandbyTestWithoutCacheReplacement.setup_config.nodes_to_start = [("127.0.0.1", 7479),
                                                    ("127.0.0.1", 7579), ("127.0.0.1", 7679)]
    StandbyTestWithoutCacheReplacement.setup_config.txlog_service_list = ""
    StandbyTestWithoutCacheReplacement.setup_config.txlog_group_replica_num = 3
    node_count = len(StandbyTestWithoutCacheReplacement.setup_config.nodes_to_start)

    test_prep(StandbyTestWithoutCacheReplacement, test_root_dir,
              file_name, num_nodes=node_count)
    # need_start_eloqdss_server = True
    # if StandbyTestWithoutCacheReplacement.storage == KVStore.EloqDssEloqStore:
    #     need_start_eloqdss_server = False
    # test_run(StandbyTestWithoutCacheReplacement, test_root_dir, 
    #         need_start_eloqdss_server=need_start_eloqdss_server)
    test_run(StandbyTestWithoutCacheReplacement, test_root_dir, need_start_eloqdss_server=False)