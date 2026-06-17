import argparse
import logging
import sys
import unittest
import warnings
import ctypes
from boto3.dynamodb.conditions import Key
from dataclasses import dataclass
import os
from collections import OrderedDict
import subprocess
from .cluster import *
import shutil
import signal
import traceback
import random
from enum import Enum


# A library of shared funtcionalities used by tests

# Store constants used by range split test


@dataclass
class RangeTestData:
    TABLE_NAME = "users"
    ROW_ESTIMATE_SIZE = 200
    ROW_NAME = "a" * ROW_ESTIMATE_SIZE
    CREATE_TABLE_QUERY = f"""
        CREATE TABLE {TABLE_NAME} (
            id INT AUTO_INCREMENT PRIMARY KEY,
            name VARCHAR({ROW_ESTIMATE_SIZE}) NOT NULL
        )
        """
    INSERT_TABLE_QUERY = f"INSERT INTO test.{TABLE_NAME} (name) VALUES (%s)"
    DROP_TABLE_QUERY = f"DROP TABLE IF EXISTS {TABLE_NAME}"
    # Use small range size/row size to estimate the num of rows to trigger or not trigger split
    # therefore this test should be run under SMALL_RANGE
    SINGLE_RANGE_ROW_NUM = int(1024 * 1024 / ROW_ESTIMATE_SIZE * 0.8)
    MULTI_RANGE_ROW_NUM = int(1024 * 1024 / ROW_ESTIMATE_SIZE * 1.2)

    # Inserting rows in a group of numbers
    NUM_ROWS_SINGLE = [
        SINGLE_RANGE_ROW_NUM,
        int(SINGLE_RANGE_ROW_NUM * 0.8),
        int(SINGLE_RANGE_ROW_NUM * 0.3),
    ]
    NUM_ROWS_MULTI = [
        MULTI_RANGE_ROW_NUM,
        int(MULTI_RANGE_ROW_NUM * 2),
        int(MULTI_RANGE_ROW_NUM * 4),
    ]


# Store constants used by range split test
@dataclass
class RecoveryTestData:
    TABLE_NAME = "users"
    ROW_ESTIMATE_SIZE = 200
    ROW_NAME = "a" * ROW_ESTIMATE_SIZE
    CREATE_TABLE_QUERY = f"""
        CREATE TABLE {TABLE_NAME} (
            id INT AUTO_INCREMENT PRIMARY KEY,
            name VARCHAR({ROW_ESTIMATE_SIZE}) NOT NULL,
            counter INT
        )
        """
    INSERT_TABLE_QUERY = (
        f"INSERT INTO test.{TABLE_NAME} (name, counter) VALUES (%s, %s)"
    )
    DROP_TABLE_QUERY = f"DROP TABLE IF EXISTS {TABLE_NAME}"
    # Use small range size/row size to estimate the num of rows to trigger or not trigger split
    # therefore this test should be run under SMALL_RANGE
    SINGLE_RANGE_ROW_NUM = int(1024 * 1024 / ROW_ESTIMATE_SIZE * 0.8)
    MULTI_RANGE_ROW_NUM = int(1024 * 1024 / ROW_ESTIMATE_SIZE * 1.2)

    # Inserting rows in a group of numbers
    NUM_ROWS_SINGLE = [
        SINGLE_RANGE_ROW_NUM,
        int(SINGLE_RANGE_ROW_NUM * 0.8),
        int(SINGLE_RANGE_ROW_NUM * 0.3),
    ]
    NUM_ROWS_MULTI = [
        MULTI_RANGE_ROW_NUM,
        int(MULTI_RANGE_ROW_NUM * 2),
        int(MULTI_RANGE_ROW_NUM * 4),
    ]

    TOTAL_RANGE_BUCKETS = 4096
    SEED = -1
    cpplib = None
    bucket_infos = {}


@dataclass
class ClusterScaleTestData:
    TABLE_NAME = "users"
    ROW_ESTIMATE_SIZE = 200
    ROW_NAME = "a" * ROW_ESTIMATE_SIZE
    CREATE_TABLE_QUERY = f"""
        CREATE TABLE {TABLE_NAME} (
            id INT PRIMARY KEY,
            name VARCHAR({ROW_ESTIMATE_SIZE}) NOT NULL
        )
        """
    INSERT_TABLE_QUERY = f"INSERT INTO test.{TABLE_NAME} (id, name) VALUES (%s, %s)"
    DROP_TABLE_QUERY = f"DROP TABLE IF EXISTS {TABLE_NAME}"

    SINGLE_RANGE_ROW_NUM = int(1024 * 1024 / ROW_ESTIMATE_SIZE * 0.8)
    MULTI_RANGE_ROW_NUM = int(1024 * 1024 / ROW_ESTIMATE_SIZE * 1.2)


# Assign constant data according to test case
def set_data(case: unittest.TestCase):
    if case.__name__ == "RangeTest":
        case.data = RangeTestData()
    elif case.__name__ == "RecoveryTest":
        case.data = RecoveryTestData()
    elif case.__name__ == "ClusterScaleTest":
        logging.info("Initialize ClusterScaleTEstData")
        case.data = ClusterScaleTestData()


# Parsing args for individual tests
class BaseParser:
    def __init__(self):
        self.parser = argparse.ArgumentParser()
        self.add_args(self.parser)

    def add_args(self, parser):
        parser.add_argument(
            "--install_path", required=True, help="Eloq install path"
        )

        parser.add_argument(
            "--dbtype",
            choices=["mariadb", "redis"],
            required=True,
            help="Specify the database engine",
        )

        parser.add_argument(
            "--bootstrap",
            choices=["true", "false"],
            default="true",
            help=f"(User should not set this flag!! The scripts will take care of this flag)\n If this test runs singly or by run_tests. "
            "In the latter case, run_tests will set this flag to false, meaning single tests don't need to bootstrap themselves.",
        )
        parser.add_argument(
            "--repeat",
            type=check_positive,
            default=1,
            help="Number of times to repeat the test, cannot be smaller than 1.",
        )
        parser.add_argument(
            "--method",
            default=None,
            help="Specify the paticular test method to run",
        )
        parser.add_argument(
            "--storage",
            choices=[
                "cassandra",
                "dynamo",
                "rocksdb",
                "eloqdss-rocksdb-cloud-s3",
                "eloqdss-eloqstore-local",
                "eloqdss-eloqstore-cloud",
            ],
            default="cassandra",
            help="Specify the storage engine",
        )

        parser.add_argument(
            "--force",
            choices=["true", "false"],
            default="false",
            help="Continue to run tests if one test fails.",
        )
# For parser to check if an int arg is positive
def check_positive(value):
    ivalue = int(value)
    if ivalue <= 0:
        raise argparse.ArgumentTypeError(
            "%s is an invalid positive int value" % value)
    return ivalue


# Parsing args for run_tests
class SuiteParser:
    def __init__(self):
        self.parser = BaseParser().parser
        self.add_args(self.parser)

    def add_args(self, parser):
        parser.add_argument(
            "--group",
            choices=["single", "multiple", "standby"],
            default=None,
            help="For run_tests only. Specify running single-node tests or multi-nodes tests. If this arg is absent, run both(which is the default behavior)",
        )


def kill_server(dbtype: DBType):
    if dbtype == DBType.Mariadb:
        subprocess.run(["pkill", "-9", "mysqld"])
    elif dbtype == DBType.Redis:
        subprocess.run(["pkill", "-9", "eloqkv"])



# To enable auto-cleanup upon keyboard interrupt
class SignalHandler:
    def __init__(self, test_root_dir, storage, dbtype: DBType):
        self.storage = storage
        self.test_root_dir = test_root_dir
        self.dbtype = dbtype

    def sigint_handler(self, sig, frame):
        logging.error(
            "Received keyboard interrupt, cleaning up resources. No need to do more interrupt."
        )
        storage_engine = None
        if self.storage == "cassandra":
            storage_engine = CassandraStorage(self.test_root_dir)
        elif self.storage == "dynamo":
            storage_engine = DynamoStorage(self.test_root_dir)
        elif self.storage == "rocksdb":
            storage_engine = RocksdbStorage(self.test_root_dir)
        elif self.storage == "eloqdss-rocksdb-cloud-s3":
            storage_engine = EloqDssRocksdbCloudS3Storage(self.test_root_dir)
        elif self.storage == "eloqdss-eloqstore-local":
            storage_engine = EloqDssEloqStoreLocalStorage(self.test_root_dir)
        elif self.storage == "eloqdss-eloqstore-cloud":
            storage_engine = EloqDssEloqStoreCloudStorage(self.test_root_dir)

        storage_engine.clean_up()

        kill_server(self.dbtype)

        exit(130)


def test_prep(case: unittest.TestCase, test_root_dir, test_file_name, num_nodes):
    parser = BaseParser().parser
    args = parser.parse_args()
    case.install_path = args.install_path
    case.bootstrap = args.bootstrap
    case.method = args.method
    case.force = args.force
    case.num_nodes = num_nodes
    case.repeat = args.repeat
    case.storage = KVStore.from_arg(args.storage)
    case.dbtype = DBType.from_arg(args.dbtype)
    default_inprocess = case.storage == KVStore.EloqDssRocksdbCloudS3
    case.use_inprocess_eloqdss = getattr(case, "use_inprocess_eloqdss", default_inprocess)
    if case.storage != KVStore.EloqDssRocksdbCloudS3:
        case.use_inprocess_eloqdss = False

    logging.info(f"test root dir = {test_root_dir}")

    case.keyspace = read_config(        f"{test_root_dir}/storage.cnf", "eloq_keyspace_name")

    runtime_dir = f"{test_root_dir}/runtime"
    if case.bootstrap == "true":
        # if test runs standalone it needs to clean prev /runtime itself
        if os.path.exists(runtime_dir):
            shutil.rmtree(runtime_dir)
        os.makedirs(runtime_dir)

    logging.basicConfig(level=logging.INFO)
    # Reset the logger
    logger = logging.getLogger()
    logger.setLevel(logging.INFO)
    for handler in logger.handlers[:]:
        logger.removeHandler(handler)
    prefix = "single_" if num_nodes == 1 else "multi_"
    handler = logging.FileHandler(
        f"{test_root_dir}/runtime/{prefix}{test_file_name}_log"
    )
    handler.setLevel(logging.INFO)
    formatter = logging.Formatter(
        "%(asctime)s - %(name)s - %(levelname)s - %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )
    handler.setFormatter(formatter)
    logger.addHandler(handler)

    storage_engine = None
    if args.storage == "cassandra":
        storage_engine = CassandraStorage(test_root_dir)
    elif args.storage == "dynamo":
        storage_engine = DynamoStorage(test_root_dir)
    elif args.storage == "rocksdb":
        storage_engine = RocksdbStorage(test_root_dir)
    elif args.storage == "eloqdss-rocksdb-cloud-s3":
        storage_engine = EloqDssRocksdbCloudS3Storage(test_root_dir)
    elif args.storage == "eloqdss-eloqstore-local":
        storage_engine = EloqDssEloqStoreLocalStorage(test_root_dir)
    elif args.storage == "eloqdss-eloqstore-cloud":
        storage_engine = EloqDssEloqStoreCloudStorage(test_root_dir)
    case.storage_engine = storage_engine
    logging.info(f"test_prep: Set storage_engine on {case}: {storage_engine}")
    handler = SignalHandler(test_root_dir, args.storage, case.dbtype)
    signal.signal(signal.SIGINT, handler.sigint_handler)
    set_data(case)


def test_run(case: unittest.TestCase, test_root_dir, need_start_eloqdss_server = True):
    logging.info(f"test_run: case.storage_engine = {case.storage_engine}")
    try:
        # start an external EloqDss-server only when required
        case.external_eloqdss_ip_port = None
        case.eloqdss_instance = None
        use_inprocess_eloqdss = getattr(case, "use_inprocess_eloqdss", False)
        if use_inprocess_eloqdss and case.storage != KVStore.EloqDssRocksdbCloudS3:
            logging.warning(
                "use_inprocess_eloqdss is true for storage %s; resetting to False.",
                case.storage,
            )
            use_inprocess_eloqdss = False
            case.use_inprocess_eloqdss = False

        requires_standalone = (
            (case.storage == KVStore.EloqDssRocksdbCloudS3 and not use_inprocess_eloqdss)
            or case.storage == KVStore.EloqDssEloqStoreLocal
            or case.storage == KVStore.EloqDssEloqStoreCloud
        )

        if requires_standalone and need_start_eloqdss_server:
            case.eloqdss_instance = EloqDssInstance(case.install_path, test_root_dir, case.storage)
            case.external_eloqdss_ip_port = "127.0.0.1:9100"

        need_bootstrap = case.bootstrap == "true"
        logging.info(f"test_run: need_bootstrap = {need_bootstrap}, case.bootstrap = {case.bootstrap}")
        # bootstrap database
        if need_bootstrap:
            check_proc_clean(case.dbtype)

            case.storage_engine.check_running()
            case.storage_engine.clean_up()
            case.storage_engine.check_clean()

            if case.eloqdss_instance is not None:
                case.eloqdss_instance.start()
                case.eloqdss_instance.wait_connected()

            setup_config = getattr(case, 'setup_config', None)
            bootstrap_kwargs = {}
            if setup_config is not None:
                logging.info(f"ip_port_list: {setup_config.ip_port_list}")
                logging.info(f"standby_ip_port_list: {setup_config.standby_ip_port_list}")
                logging.info(f"voter_ip_port_list: {setup_config.voter_ip_port_list}")
                bootstrap_kwargs = {
                    "ip_port_list": setup_config.ip_port_list,
                    "standby_ip_port_list": setup_config.standby_ip_port_list,
                    "voter_ip_port_list": setup_config.voter_ip_port_list,
                }
            else:
                logging.info("setup_config is not available")

            logging.info(f"use_inprocess_eloqdss: {use_inprocess_eloqdss}")
            bootstrap(
                case.install_path,
                case.num_nodes,
                test_root_dir,
                case.storage,
                case.dbtype,
                case.external_eloqdss_ip_port,
                use_inprocess_eloqdss=use_inprocess_eloqdss,
                **bootstrap_kwargs
            )

        successful = True
        fail_fast = case.force == "false"
        for i in range(case.repeat):
            if not successful and fail_fast:
                break
            suite = None
            if case.method is not None:
                suite = unittest.TestSuite()
                suite.addTest(case(f"{case.method}"))
            else:
                suite = unittest.TestSuite()
                suite.addTests(
                    unittest.TestLoader().loadTestsFromTestCase(case))

            successful = (
                unittest.TextTestRunner(verbosity=2, failfast=fail_fast)
                .run(suite)
                .wasSuccessful()
            )

        if need_bootstrap:
            case.storage_engine.clean_up()
        if not successful:
            exit(1)

    except Exception as e:
        logging.error(
            "Error occurred in test prep or flow control. They are considered untolerable even under --force, the entire test will be stopped."
        )
        logging.error(f"Printing the error: {e}")
        logging.error(traceback.format_exc())
        case.storage_engine.clean_up()
        kill_server(case.dbtype)
        exit(1)


def setup_common(case: unittest.TestCase, test_root_dir,
                 txlog_service_list: str = None, txlog_replica_num: int = 0,
                 enable_wal=True, enable_kv=True, eloq_dss_branch_name=None,
                 archive_config=None):
    setup_config = case.setup_config if hasattr(
        case, "setup_config") else None
    case.test_root_dir = test_root_dir
    case.enable_wal = enable_wal
    case.enable_kv = enable_kv
    case.eloq_dss_branch_name = eloq_dss_branch_name

    # start eloqdss server
    if case.eloqdss_instance is not None and not case.eloqdss_instance.check_started():
        case.eloqdss_instance.start()
        case.eloqdss_instance.wait_connected()

    # start log-server
    case.logservice_instance = {}
    if not txlog_service_list and setup_config is not None:
        txlog_service_list = setup_config.txlog_service_list
        txlog_replica_num = setup_config.txlog_group_replica_num
        logging.info(f"txlog_service_list: {txlog_service_list}")
        logging.info(f"txlog_replica_num: {txlog_replica_num}")

    if txlog_service_list:
        log_node_count = len(txlog_service_list.split(","))
        assert (txlog_replica_num > 0)
        #assert (txlog_replica_num <= log_node_count)
        assert (log_node_count > 0)
        for i in range(log_node_count):
            log_group_id = i % txlog_replica_num
            log_node_idx = i
            log_node = LogServiceInstance(case.install_path, test_root_dir,
                                          txlog_service_list,
                                          log_node_idx, log_group_id, txlog_replica_num)
            log_node.start()
            case.logservice_instance[i] = log_node

    if case.num_nodes == 1:
        case.conn = None
        case.cluster = None
        case.addClassCleanup(case.clean_up, case)

        warnings.filterwarnings("ignore", category=ResourceWarning)

        case.cluster = MonoCluster(
            case.install_path,
            case.num_nodes,
            test_root_dir,
            case.storage,
            case.dbtype,
            setup_config,
            external_eloqdss_ip_port=case.external_eloqdss_ip_port,
            enable_wal=case.enable_wal,
            enable_kv=case.enable_kv,
            eloq_dss_branch_name=eloq_dss_branch_name,
            archive_config=archive_config,
            txlog_service_list=txlog_service_list,
            txlog_group_replica_num=txlog_replica_num
        )
        case.cluster.start_cluster()

        # Get the connection
        case.conn = case.cluster.get_connection(1, 60)

        # Get connections
        case.connections = {}
        num_nodes = case.num_nodes
        for i in range(1, num_nodes + 1):
            case.connections[i] = case.cluster.get_connection(i, 60)

    elif case.num_nodes > 1:
        case.connections = {}
        case.cluster = None
        case.addClassCleanup(case.clean_up, case)
        warnings.filterwarnings("ignore", category=ResourceWarning)

        case.cluster = MonoCluster(
            case.install_path,
            case.num_nodes,
            test_root_dir,
            case.storage,
            case.dbtype,
            setup_config,
            external_eloqdss_ip_port=case.external_eloqdss_ip_port,
            enable_wal=case.enable_wal,
            enable_kv=case.enable_kv,
            archive_config=archive_config,
            txlog_service_list=txlog_service_list,
            txlog_group_replica_num=txlog_replica_num
        )
        case.cluster.start_cluster()

        # Get connections
        num_nodes = case.num_nodes
        for i in range(1, num_nodes + 1):
            case.connections[i] = case.cluster.get_connection(i, 60)

    else:
        raise ValueError("num_nodes <= 0, which is invalid.")


def setup_bucket_info(case: unittest.TestCase, test_root_dir):
    def init_range_buckets():
        rand_num_to_ng = {}
        for ng_id in range(3):
            generated = 0
            while generated < 64:
                random_number = (
                    case.cpplib.generate_random() % case.data.TOTAL_RANGE_BUCKETS
                )
                if random_number not in rand_num_to_ng.keys():
                    rand_num_to_ng[random_number] = ng_id
                    generated += 1
        dic_keys = list(rand_num_to_ng.keys())
        dic_keys.sort()
        rand_num_to_ng = {i: rand_num_to_ng[i] for i in dic_keys}
        idx = 0

        for bucket_id in range(case.data.TOTAL_RANGE_BUCKETS):
            if idx < len(rand_num_to_ng) and dic_keys[idx] <= bucket_id:
                idx += 1
            ng = (
                rand_num_to_ng[dic_keys[0]]
                if idx >= len(rand_num_to_ng)
                else rand_num_to_ng[dic_keys[idx]]
            )
            case.data.bucket_infos[bucket_id] = ng

    case.cpplib = ctypes.CDLL(f"{test_root_dir}/test_lib/cpp_lib/lib.so")

    # Declare the return type and argument types of hash_string
    case.cpplib.hash_string.restype = ctypes.c_size_t
    case.cpplib.hash_string.argtypes = [ctypes.c_char_p]
    case.cpplib.seed_random.argtypes = [ctypes.c_uint]
    case.cpplib.generate_random.restype = ctypes.c_int
    case.cpplib.seed_random(
        get_bucket_seed(case.cluster.cass_instance.connect(case.keyspace))
    )
    init_range_buckets()


def cleanup_common(case: unittest.TestCase):
    if case.num_nodes == 1:
        logging.info("Cleaning up resources")
        try:
            if case.dbtype == DBType.Mariadb:
                if case.conn is not None and case.conn.is_connected():
                    port = case.conn.get_server_info().split(":")[-1]
                    case.conn.close()
                    logging.info(f"Closed connection to MySQL at {port}")
            elif case.dbtype == DBType.Redis:
                if case.conn is not None:
                    try:
                        case.conn.ping()
                        port = case.conn.connection.port
                        case.conn.close()
                        logging.info(f"Closed connection to Redis at {port}")
                    except Exception as e:
                        pass

            if case.cluster is not None:
                case.cluster.shutdown_cluster()

        except Exception as e:
            # The ideal is we never need to maually clean up things, so
            # this should happen very sparsely(in case like cassandra server suddenly fails)
            raise RuntimeError(
                "Error happened during automatic clean up, please manually clean up resources."
            ) from e
        time.sleep(1)
    elif case.num_nodes > 1:
        logging.info("Cleaning up resources")
        try:
            if case.dbtype == DBType.Mariadb:
                if len(case.connections) > 0:
                    for conn in case.connections.values():
                        if conn is not None and conn.is_connected():
                            port = conn.get_server_info().split(":")[-1]
                            conn.close()
                            logging.info(
                                f"Closed connection to MySQL at {port}")
            elif case.dbtype == DBType.Redis:
                if len(case.connections) > 0:
                    for conn in case.connections.values():
                        if conn is not None:
                            try:
                                conn.ping()
                                port = conn.connection.port
                                conn.close()
                                logging.info(
                                    f"Closed connection to Redis at {port}")
                            except Exception as e:
                                pass

            if case.cluster is not None:
                case.cluster.shutdown_cluster()
        except Exception as e:
            # The ideal is we never need to maually clean up things, so
            # this should happen very sparsely(in case like cassandra server suddenly fails)
            raise RuntimeError(
                "Error happened during automatic clean up, please manually clean up resources."
            ) from e
        time.sleep(1)
    else:
        raise ValueError("num_nodes <= 0, which is invalid.")

    for log_id in case.logservice_instance:
        logging.debug(f"stopping log-server:{log_id}")
        case.logservice_instance[log_id].stop()
        case.logservice_instance[log_id].wait_until_crash()
    
    if case.eloqdss_instance:
        logging.info(f"stopping external eloq-dss-server")
        case.eloqdss_instance.stop()
        case.eloqdss_instance.wait_until_crash()
        case.eloqdss_instance.clean_up()
    
    # Clean up storage engine (including cloud storage)
    logging.info(f"cleanup_common: checking storage_engine on case {case}")
    logging.info(f"cleanup_common: hasattr(case, 'storage_engine') = {hasattr(case, 'storage_engine')}")
    if hasattr(case, 'storage_engine'):
        logging.info(f"cleanup_common: case.storage_engine = {case.storage_engine}")
    if hasattr(case, 'storage_engine') and case.storage_engine:
        logging.info("Cleaning up storage engine")
        case.storage_engine.clean_up()
    else:
        logging.error("storage_engine not found or is None, cannot clean up")


def parse_slice_sizes(data):
    data_len = len(data)
    offset = 0
    sum = 0
    while offset < data_len:
        int_data = int.from_bytes(
            data[offset:(offset + 4)], byteorder=sys.byteorder)
        sum += int_data
        offset += 4

    return sum


# Get the sum size of all slices of a table when using Cassandra
def get_sum_cass(table_name, cass_session):
    table_key = ""
    table_key += table_name
    # EloqSql Engine Type
    table_key += 'S'

    rows = cass_session.execute(
        f"SELECT kvtablename FROM table_catalogs WHERE  tablename = './test/{table_key}' ALLOW FILTERING;"
    )

    physical_table_name = None
    kv_table_name = "eloq_kv_table"
    for row in rows:
        physical_table_name = row[0]
    if physical_table_name == None:
        raise RuntimeError(
            "Cannot find the kvtableuuid of the test mysql table")

    logging.info(f"physical table name is {physical_table_name}")

    rows = cass_session.execute(
        f"SELECT DISTINCT (kvtablename, pk1_, pk2_) FROM {kv_table_name} WHERE kvtablename = '{physical_table_name}' ALLOW FILTERING;"
    )
    pk1s = []

    for row in rows:
        pk1s.append(row[0][1])
    if len(pk1s) == 0:
        raise RuntimeError("Cannot find the pk1_ of the inserted row")

    logging.info(f"Parition keys are {pk1s}")

    calc_size = 0
    for j in range(len(pk1s)):
        rows = cass_session.execute(
            f'SELECT "___slice_sizes___", "___segment_cnt___" from table_ranges where "___partition_id___"={str(pk1s[j])} AND tablename = \'./test/{table_key}\' ALLOW FILTERING;'
        )

        loop_cnt = 0
        for row in rows:
            segment_cnt = row[1]
            calc_size += parse_slice_sizes(row[0])
            loop_cnt += 1
            if loop_cnt >= segment_cnt:
                break

    if calc_size == 0:
        raise RuntimeError(
            "Cannot find the ___slice_sizes___ of the partition of the inserted row"
        )
    return calc_size

# Get the sum size of all slices of a table when using Dynamo


def get_sum_dynamo(table_name, dyn_resource):
    table_name = "mono.table_ranges"
    projection_expression = "segment_cnt, slice_sizes"

    response = dyn_resource.meta.client.query(
        TableName=table_name,
        KeyConditionExpression=Key("tablename").eq(f"./test/{table_name}"),
        ProjectionExpression=projection_expression,
    )

    # Process the response
    items = response["Items"]
    total_slice_sizes = 0
    loop_cnt = 0
    for item in items:
        segment_cnt = item["segment_cnt"]
        slice_sizes = item["slice_sizes"]
        for size in slice_sizes:
            total_slice_sizes += int(size)

        loop_cnt += 1
        if loop_cnt >= segment_cnt:
            break

    return total_slice_sizes


# Get the seed in cluster_config table
def get_bucket_seed(cass_session):
    rows = cass_session.execute(f"SELECT seed FROM cluster_config;")
    return rows[0][0]


# Given an range id, return the leader node of this range
def get_leader(case: unittest.TestCase, range_id):
    bucket_id = (
        case.cpplib.hash_string(str(range_id).encode("utf-8"))
        % case.data.TOTAL_RANGE_BUCKETS
    )
    ng_id = case.data.bucket_infos[bucket_id]
    return ng_id


# Given an range id, return a random participant node of this range
def get_participant(case: unittest.TestCase, range_id):
    bucket_id = (
        case.cpplib.hash_string(str(range_id).encode("utf-8"))
        % case.data.TOTAL_RANGE_BUCKETS
    )
    ng_id = case.data.bucket_infos[bucket_id]
    ptcp_id = random.choice([i for i in range(case.num_nodes) if i != ng_id])
    return ptcp_id


def crash_reconnect(case: unittest.TestCase, killed_id, cursors):
    logging.info(f"crash_reconnect begin, killed_id {killed_id}")
    killed_idx = killed_id + 1
    case.cluster.database_instances[killed_idx].wait_until_crash()
    case.cluster.database_instances[killed_idx].save_log()
    case.cluster.database_instances[killed_idx].start()
    case.connections[killed_idx] = case.cluster.database_instances[
        killed_idx
    ].get_connection(90)
    logging.info(f"crash_reconnect end, killed_id {killed_id}")

    if case.dbtype == DBType.Mariadb:
        cursors[killed_idx] = case.connections[killed_idx].cursor()
