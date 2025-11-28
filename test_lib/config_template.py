

class EloqkvConfig:
    def __init__(self) -> None:
        self.checkpointer_interval = None  # 86400
        self.enable_data_store = "true"
        self.enable_wal = "true"

        # cluster
        self.max_standby_lag = 10000
        self.ip_port_list = "127.0.0.1:6379"
        self.standby_ip_port_list = "127.0.0.1:7379"
        self.voter_ip_port_list = "127.0.0.1:8379"
        self.txlog_service_list = None
        self.txlog_group_replica_num = None

        # nodes ip-port to start
        self.nodes_to_start = [("127.0.0.1", 6379),
                               ("127.0.0.1", 7379), ("127.0.0.1", 8379)]
