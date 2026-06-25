import os
import signal
import logging
import subprocess
import shutil
from abc import ABC, abstractmethod
import time
import google.protobuf.empty_pb2
import grpc._channel
import psutil
from mysql.connector import Error
import mysql.connector
from cassandra.cluster import Cluster as CassCluster
from cassandra.cluster import ExecutionProfile, EXEC_PROFILE_DEFAULT
import shlex
import boto3
from enum import Enum
import warnings
import getpass
import redis
import uuid
import re
import minio
from typing import List # for comments of type

import grpc
import google.protobuf
import test_lib.ds_request_pb2 as ds_request_pb2
import test_lib.ds_request_pb2_grpc as ds_request_pb2_grpc


redis_single_cass_config_name = "redis_cass.cnf"
redis_single_dynamo_config_name = "redis_dynamo.cnf"
redis_single_rocksdb_config_name = "redis_rocksdb.cnf"
redis_single_eloqdss_rocksdb_cloud_s3_config_name = "redis_eloqdss_rocksdb_cloud_s3.cnf"
redis_single_eloqdss_eloqstore_local_config_name = "redis_eloqdss_eloqstore_local.cnf"
redis_single_eloqdss_eloqstore_cloud_config_name = "redis_eloqdss_eloqstore_cloud.cnf"
redis_multi_cass_config_name = "multi_redis_cass.cnf"
redis_multi_dynamo_config_name = "multi_redis_dynamo.cnf"
redis_multi_rocksdb_config_name = "multi_redis_rocksdb.cnf"
redis_multi_eloqdss_rocksdb_cloud_s3_config_name = "multi_redis_eloqdss_rocksdb_cloud_s3.cnf"
redis_multi_eloqdss_eloqstore_local_config_name = "multi_redis_eloqdss_eloqstore_local.cnf"
redis_multi_eloqdss_eloqstore_cloud_config_name = "multi_redis_eloqdss_eloqstore_cloud.cnf"

mariadb_single_cass_config_name = "mariadb_cass.cnf"
mariadb_single_dynamo_config_name = "mariadb_dynamo.cnf"
mariadb_single_eloqdss_rocksdb_cloud_s3_config_name = "mariadb_eloqdss_rocksdb_cloud_s3.cnf"
mariadb_single_eloqdss_eloqstore_local_config_name = "mariadb_eloqdss_eloqstore_local.cnf"
mariadb_single_eloqdss_eloqstore_cloud_config_name = "mariadb_eloqdss_eloqstore_cloud.cnf"
mariadb_multi_cass_config_name = "multi_mariadb_cass.cnf"
mariadb_multi_dynamo_config_name = "multi_mariadb_dynamo.cnf"
mariadb_multi_eloqdss_rocksdb_cloud_s3_config_name = "multi_mariadb_eloqdss_rocksdb_cloud_s3.cnf"
mariadb_multi_eloqdss_eloqstore_local_config_name = "multi_mariadb_eloqdss_eloqstore_local.cnf"
mariadb_multi_eloqdss_eloqstore_cloud_config_name = "multi_mariadb_eloqdss_eloqstore_cloud.cnf"


class DBType(Enum):
    Mariadb = 1
    Redis = 2

    def from_arg(arg):
        if arg == "mariadb":
            return DBType.Mariadb
        elif arg == "redis":
            return DBType.Redis
        else:
            raise ValueError(
                "Unsupported string passed by 'dbtype' option, please check with -h."
            )


class KVStore(Enum):
    Cassandra = 1
    Dynamo = 2
    Rocksdb = 3
    EloqDssRocksdbCloudS3 = 4
    EloqDssEloqStoreLocal = 5
    EloqDssEloqStoreCloud = 6

    def from_arg(arg):
        if arg == "cassandra":
            return KVStore.Cassandra
        elif arg == "dynamo":
            return KVStore.Dynamo
        elif arg == "rocksdb":
            return KVStore.Rocksdb
        elif arg == "eloqdss-rocksdb-cloud-s3":
            return KVStore.EloqDssRocksdbCloudS3
        elif arg == "eloqdss-eloqstore-local":
            return KVStore.EloqDssEloqStoreLocal
        elif arg == "eloqdss-eloqstore-cloud":
            return KVStore.EloqDssEloqStoreCloud
        else:
            raise ValueError(
                "Unsupported string passed by 'storage' option, please check with -h."
            )

    @classmethod
    def shared_storages(cls):
        return (
            KVStore.Cassandra,
            KVStore.Dynamo,
            KVStore.EloqDssRocksdbCloudS3,
            KVStore.EloqDssEloqStoreLocal,
            KVStore.EloqDssEloqStoreCloud,
        )

    @classmethod
    def non_shared_storages(cls):
        return (KVStore.Rocksdb,)

    def is_shared(self):
        return (self in self.shared_storages())


def is_eloqstore(store: KVStore) -> bool:
    return store in (KVStore.EloqDssEloqStoreLocal, KVStore.EloqDssEloqStoreCloud)


def is_eloqstore_cloud(store: KVStore) -> bool:
    return store == KVStore.EloqDssEloqStoreCloud



class EloqkvConfig:
    def __init__(self) -> None:
        self.checkpointer_interval = 10
        self.enable_data_store = "true"
        self.enable_wal = "true"
        self.enable_cache_replacement = "true"

        # cluster
        self.max_standby_lag = 10000
        self.ip_port_list = "127.0.0.1:6379"
        self.standby_ip_port_list = ""
        self.voter_ip_port_list = ""
        self.txlog_service_list = ""
        self.txlog_group_replica_num = ""

        # nodes ip-port to start
        self.nodes_to_start = [("127.0.0.1", 6379)]
        self.cmd_read_catalog:bool = True
        
        # branch/snapshot support
        self.eloq_dss_branch_name = None


def get_config_name(num_nodes, dbtype: DBType, store: KVStore):
    config0_name = ""

    if num_nodes == 1:
        if dbtype == DBType.Mariadb:
            if store == KVStore.Cassandra:
                config0_name = mariadb_single_cass_config_name
            elif store == KVStore.Dynamo:
                config0_name = mariadb_single_dynamo_config_name
            elif store == KVStore.EloqDssRocksdbCloudS3:
                config0_name = mariadb_single_eloqdss_rocksdb_cloud_s3_config_name
            elif store == KVStore.EloqDssEloqStoreLocal:
                config0_name = mariadb_single_eloqdss_eloqstore_local_config_name
            elif store == KVStore.EloqDssEloqStoreCloud:
                config0_name = mariadb_single_eloqdss_eloqstore_cloud_config_name
            else:
                assert False
        else:
            assert (dbtype == DBType.Redis)
            if store == KVStore.Cassandra:
                config0_name = redis_single_cass_config_name
            elif store == KVStore.Dynamo:
                config0_name = redis_single_dynamo_config_name
            elif store == KVStore.Rocksdb:
                config0_name = redis_single_rocksdb_config_name
            elif store == KVStore.EloqDssRocksdbCloudS3:
                config0_name = redis_single_eloqdss_rocksdb_cloud_s3_config_name
            elif store == KVStore.EloqDssEloqStoreLocal:
                config0_name = redis_single_eloqdss_eloqstore_local_config_name
            elif store == KVStore.EloqDssEloqStoreCloud:
                config0_name = redis_single_eloqdss_eloqstore_cloud_config_name
            else:
                assert False

    else:
        assert (num_nodes > 1)

        if dbtype == DBType.Mariadb:
            if store == KVStore.Cassandra:
                config0_name = mariadb_multi_cass_config_name
            elif store == KVStore.Dynamo:
                config0_name = mariadb_multi_dynamo_config_name
            elif store == KVStore.EloqDssRocksdbCloudS3:
                config0_name = mariadb_multi_eloqdss_rocksdb_cloud_s3_config_name
            elif store == KVStore.EloqDssEloqStoreLocal:
                config0_name = mariadb_multi_eloqdss_eloqstore_local_config_name
            elif store == KVStore.EloqDssEloqStoreCloud:
                config0_name = mariadb_multi_eloqdss_eloqstore_cloud_config_name
            else:
                assert False

        else:
            assert (dbtype == DBType.Redis)
            if store == KVStore.Cassandra:
                config0_name = redis_multi_cass_config_name
            elif store == KVStore.Dynamo:
                config0_name = redis_multi_dynamo_config_name
            elif store == KVStore.Rocksdb:
                config0_name = redis_multi_rocksdb_config_name
            elif store == KVStore.EloqDssRocksdbCloudS3:
                config0_name = redis_multi_eloqdss_rocksdb_cloud_s3_config_name
            elif store == KVStore.EloqDssEloqStoreLocal:
                config0_name = redis_multi_eloqdss_eloqstore_local_config_name
            elif store == KVStore.EloqDssEloqStoreCloud:
                config0_name = redis_multi_eloqdss_eloqstore_cloud_config_name
            else:
                assert False

    return config0_name


def read_config(file_path, line_start, raise_error=True):
    target_line = None
    with open(file_path, "r") as file:
        file_contents = file.read()
        for line in file_contents.split("\n"):
            if line.startswith(line_start):
                target_line = line
    if target_line is None:
        if raise_error:
            raise RuntimeError("Cannot find target line when read_config()")
        else:
            return ""
    return target_line.split("=")[1]


def read_config_optional(file_path, line_start, default=None):
    """Like read_config, but returns default instead of raising if the key is absent."""
    try:
        return read_config(file_path, line_start)
    except RuntimeError:
        return default


class Storage(ABC):
    @abstractmethod
    def start(self):
        pass

    @abstractmethod
    def kill(self):
        pass

    @abstractmethod
    def check_running(self):
        pass

    # Check if database is empty
    @abstractmethod
    def check_clean(self):
        pass

    # Empty the database
    @abstractmethod
    def clean_up(self):
        pass

     # Empty the database of the specific data_node
    @abstractmethod
    def clean_up_node(self, node_id: int):
        pass


class DynamoStorage(Storage):
    def __init__(self, test_root_dir):
        cnf_path = f"{test_root_dir}/storage.cnf"
        self.host = None

        with open(cnf_path, "r") as file:
            lines = file.readlines()
            for line in lines:
                line = line.strip()
                if line.startswith("eloq_dynamodb_endpoint"):
                    # Extract the port number from the line
                    self.host = line.split("=")[1]
                    self.host.strip("'")
                    self.host.strip('"')
                elif line.startswith("eloq_aws_access_key_id="):
                    self.access_key_id = line.split("=")[1]
                elif line.startswith("eloq_aws_secret_key="):
                    self.secret_key = line.split("=")[1]
                elif line.startswith("eloq_dynamodb_region="):
                    self.region_name = line.split("=")[1]
                elif line.startswith("eloq_keyspace_name="):
                    self.keyspace = line.split("=")[1]
        if self.host is None:
            return RuntimeError("Cannot find dynamo port from template config file!")

        # self.region_name = read_config(
        #     cnf_path, "eloq_dynamodb_region=")
        if not self.host:
            self.host = None
        if not self.access_key_id:
            self.access_key_id = None
        if not self.secret_key:
            self.secret_key = None
        assert (self.region_name)

    def start(self):
        # script = f"java -Djava.library.path=./DynamoDBLocal_lib -jar DynamoDBLocal.jar -sharedDb -port {self.port}"
        # subprocess.Popen(shlex.split(script), cwd=os.environ.get("DYNAMO_DIR")).wait()
        pass

    def kill(self):
        for proc in psutil.process_iter(["pid", "name"]):
            if proc.info["name"] == "java":
                try:
                    p = psutil.Process(proc.info["pid"])
                    if any("Dynamo" in cmd for cmd in p.cmdline()):
                        p.terminate()
                except psutil.NoSuchProcess:
                    pass

    def check_running(self):
        boto3.resource(
                        "dynamodb",
                        endpoint_url=self.host,
                        region_name=self.region_name,
                        aws_access_key_id=self.access_key_id,
                        aws_secret_access_key=self.secret_key,
                    )
        return
        # for proc in psutil.process_iter(["pid", "name"]):
        #     if proc.info["name"] == "java":
        #         p = psutil.Process(proc.info["pid"])
        #         if any("Dynamo" in cmd for cmd in p.cmdline()):
        #             logging.info("Found Dynamo process.")
        #             boto3.resource(
        #                 "dynamodb",
        #                 endpoint_url=self.host,
        #                 region_name=self.region_name,
        #                 aws_access_key_id=self.access_key_id,
        #                 aws_secret_access_key=self.secret_key,
        #             )
        #             return
        # raise RuntimeError(
        #     "Tring to start cluster while Dynamo is not running/cannot be reached."
        # )

    def check_clean(self):
        retry = 60
        dyn_resource = None
        tbl_prefix = self.keyspace+"."
        is_empty = False
        while retry > 0:
            dyn_resource = boto3.resource(
            "dynamodb",
            endpoint_url=self.host,
            region_name=self.region_name,
            aws_access_key_id=self.access_key_id,
            aws_secret_access_key=self.secret_key,
            )
            table_names = dyn_resource.meta.client.list_tables()["TableNames"]
            is_empty = True
            for table_name in table_names:
                if table_name.startswith(tbl_prefix):
                    is_empty = False
            if is_empty:
                break
            time.sleep(1)
            retry -= 1

        if not is_empty:
            raise RuntimeError("DynamoDB is not empty before bootstrap")

    def clean_up(self):
        dyn_resource = boto3.resource(
            "dynamodb",
            endpoint_url=self.host,
            region_name=self.region_name,
            aws_access_key_id=self.access_key_id,
            aws_secret_access_key=self.secret_key,
        )
        table_names = dyn_resource.meta.client.list_tables()["TableNames"]
        tbl_prefix = self.keyspace+"."
        for table_name in table_names:
            if not table_name.startswith(tbl_prefix):
                continue
            table = dyn_resource.Table(table_name)
            table.delete()

    def clean_up_node(self, node_id: int):
        assert False


class CassandraStorage(Storage):
    def __init__(self, test_root_dir):
        self.host = read_config(
            f"{test_root_dir}/storage.cnf", "eloq_cass_hosts=",)
        self.keyspace = read_config(
            f"{test_root_dir}/storage.cnf", "eloq_keyspace_name=")

        profile = ExecutionProfile(request_timeout=60)
        self.cass_instance = CassCluster(contact_points=[self.host], protocol_version=5,
                                         execution_profiles={EXEC_PROFILE_DEFAULT: profile})

    def start(self):
        # script = f"{os.environ.get('CASSANDRA_BIN_DIR ')}/cassandra -f &> ~/eloq_test/start_cass_log&"
        # subprocess.Popen(shlex.split(script)).wait()
        pass

    def kill(self):
        for proc in psutil.process_iter(["pid", "name"]):
            if proc.info["name"] == "java":
                try:
                    p = psutil.Process(proc.info["pid"])
                    if any("cassandra" in cmd for cmd in p.cmdline()):
                        p.terminate()
                except psutil.NoSuchProcess:
                    pass

    def check_running(self):
        cass_session = self.cass_instance.connect()
        cass_session.execute(f"DESC KEYSPACES;")
        if cass_session:
            cass_session.shutdown()
            return
        # for proc in psutil.process_iter(["pid", "name"]):
        #     if proc.info["name"] == "java":
        #         p = psutil.Process(proc.info["pid"])
        #         if any("cassandra" in cmd for cmd in p.cmdline()):
        #             logging.info("Found Cass process.")
        #             logging.getLogger("cassandra").setLevel(logging.ERROR)
        #             cass_instance = CassCluster(
        #                 contact_points=[self.host], protocol_version=5
        #             )
        #             cass_session = cass_instance.connect()
        #             cass_session.shutdown()
        #             return

        raise RuntimeError(
            "Tring to start cluster while Cassandra is not running/cannot be connected."
        )

    def check_clean(self):
        logging.getLogger("cassandra").setLevel(logging.ERROR)
        cass_session = self.cass_instance.connect()
        query = f"SELECT keyspace_name FROM system_schema.keyspaces WHERE keyspace_name = '{self.keyspace}'"
        result = cass_session.execute(query)
        cass_session.shutdown()
        if bool(result):
            raise RuntimeError(
                f"Keyspace '{self.keyspace}' exists before bootstrap")

    def clean_up(self):
        logging.getLogger("cassandra").setLevel(logging.ERROR)
        cass_session = self.cass_instance.connect()
        cass_session.execute(f"DROP KEYSPACE IF EXISTS {self.keyspace};")
        cass_session.shutdown()

    def clean_up_node(self, node_id: int):
        assert False


class RocksdbStorage(Storage):
    def __init__(self, test_root_dir):
        self.data_dir = f"{test_root_dir}/runtime/rocksdb_data/"

    def start(self):
        if not os.path.exists(self.data_dir):
            os.makedirs(self.data_dir)

    def kill(self):
        pass

    def check_running(self):
        pass

    def check_clean(self):
        if os.path.exists(self.data_dir) and len(os.listdir(self.data_dir)) != 0:
            raise RuntimeError(
                f"Rocksdb storage path is not empty before bootstrap")

    def clean_up(self):
        if os.path.exists(self.data_dir):
            shutil.rmtree(self.data_dir)

    def clean_up_node(self, node_id: int):
        node_data_path = os.path.join(self.data_dir, f"data_{node_id}")
        if os.path.exists(node_data_path):
            shutil.rmtree(node_data_path)

class EloqDssRocksdbCloudS3Storage(Storage):
    def __init__(self, test_root_dir):
        rocksdb_cloud_bucket_prefix = read_config(
            f"{test_root_dir}/storage.cnf", "rocksdb_cloud_bucket_prefix=",)
        rocksdb_cloud_bucket_name = read_config(
            f"{test_root_dir}/storage.cnf", "rocksdb_cloud_bucket_name=",)
        
        self.bucket_name = rocksdb_cloud_bucket_prefix+rocksdb_cloud_bucket_name
    
        
        rocksdb_cloud_s3_endpoint_url = read_config(
            f"{test_root_dir}/storage.cnf", "rocksdb_cloud_s3_endpoint_url=")
        if rocksdb_cloud_s3_endpoint_url.find("http://")==0:
            self.secure = False
            self.s3_endpoint = rocksdb_cloud_s3_endpoint_url.lstrip("http://")
        elif rocksdb_cloud_s3_endpoint_url.find("https://")==0:
            self.secure = True
            self.s3_endpoint = rocksdb_cloud_s3_endpoint_url.lstrip("https://")
        
        self.aws_access_key_id = read_config(
            f"{test_root_dir}/storage.cnf", "aws_access_key_id=")
        self.aws_secret_key = read_config(
            f"{test_root_dir}/storage.cnf", "aws_secret_key=")
        self.client = minio.Minio(self.s3_endpoint, 
                                  access_key=self.aws_access_key_id,
                                  secret_key=self.aws_secret_key, 
                                  secure=self.secure )

    def start(self):
        pass

    def kill(self):
        pass

    def check_running(self):
        pass

    def check_clean(self):
        # local cache files of rocksdb cloud are stored in workdir of eloq-dss, 
        # it will be removed by EloqDssInstance or eloqkv instance.
        
        if not self.client.bucket_exists(self.bucket_name):
            return 
        objects =[(x.object_name)
                    for x in self.client.list_objects(self.bucket_name,
                                                      prefix=".rockset/", recursive=True)]
        if len(objects) > 0:
            raise RuntimeError(f"RocksdbCloud s3 bucket storage is not empty before bootstrap")
        objects =[(x.object_name)
                    for x in self.client.list_objects(self.bucket_name,
                                                      prefix="rocksdb_cloud/", recursive=True)]
        if len(objects) > 0:
            raise RuntimeError(f"RocksdbCloud s3 bucket storage is not empty before bootstrap")
        

    def clean_up(self):
        # remove rocksdb data in s3 bucket
        if not self.client.bucket_exists(self.bucket_name):
            logging.info(f"rocksdbcloud cleanup: s3 bucket {self.bucket_name} not exists")
            return        
        objects_to_delete = self.client.list_objects(self.bucket_name, recursive=True)
        for obj in objects_to_delete:
            self.client.remove_object(self.bucket_name, obj.object_name)

        self.client.remove_bucket(self.bucket_name)
        logging.info(f"rocksdbcloud bucket#{self.bucket_name} has been cleaned up.")
        

    def clean_up_node(self, node_id: int):
        pass

class EloqDssEloqStoreLocalStorage(Storage):
    def __init__(self, test_root_dir):
        self.store_path = read_config(f"{test_root_dir}/storage.cnf", "eloqstore_data_path=")
        self.data_dir = f"{test_root_dir}/runtime/eloq_dss/{self.store_path}"

    def start(self):
        if not os.path.exists(self.data_dir):
            logging.info(f"to mkdir: {self.data_dir}")
            os.makedirs(self.data_dir)

    def kill(self):
        pass

    def check_running(self):
        pass

    def check_clean(self):
        if os.path.exists(self.data_dir) and len(os.listdir(self.data_dir)) != 0:
            raise RuntimeError(
                f"EloqStore storage path is not empty before bootstrap")

    def clean_up(self):
        if os.path.exists(self.data_dir):
            logging.info(f"clean directory: {self.data_dir}")
            shutil.rmtree(self.data_dir)

    def clean_up_node(self, node_id: int):
        node_data_path = os.path.join(self.data_dir, f"ds_{node_id}")
        if os.path.exists(node_data_path):
            logging.info(f"clean directory: {node_data_path}")
            shutil.rmtree(node_data_path)


class EloqDssEloqStoreCloudStorage(Storage):
    def __init__(self, test_root_dir):
        self.worker_num = read_config(f"{test_root_dir}/storage.cnf", "eloqstore_worker_num=")
        self.store_path = read_config(f"{test_root_dir}/storage.cnf", "eloqstore_data_path=")
        self.open_files_limit = read_config(f"{test_root_dir}/storage.cnf", "eloqstore_open_files_limit=")
        self.data_dir = f"{test_root_dir}/runtime/eloq_dss/{self.store_path}"
        
        # Read cloud storage configuration for cleanup
        self.cloud_store_path = read_config_optional(f"{test_root_dir}/storage.cnf", "eloq_store_cloud_store_path=", default=None)
        if self.cloud_store_path:
            cloud_endpoint = read_config_optional(f"{test_root_dir}/storage.cnf", "eloq_store_cloud_endpoint=", default=None)
            if cloud_endpoint:
                if cloud_endpoint.find("http://") == 0:
                    self.secure = False
                    self.s3_endpoint = cloud_endpoint.lstrip("http://")
                elif cloud_endpoint.find("https://") == 0:
                    self.secure = True
                    self.s3_endpoint = cloud_endpoint.lstrip("https://")
                else:
                    self.secure = False
                    self.s3_endpoint = cloud_endpoint
            else:
                self.secure = False
                self.s3_endpoint = None
            
            self.cloud_access_key = read_config_optional(f"{test_root_dir}/storage.cnf", "eloq_store_cloud_access_key=", default=None)
            self.cloud_secret_key = read_config_optional(f"{test_root_dir}/storage.cnf", "eloq_store_cloud_secret_key=", default=None)
            
            # Parse bucket name and prefix from cloud_store_path (format: bucket-name/path)
            path_parts = self.cloud_store_path.split('/', 1)
            self.bucket_name = path_parts[0]
            self.cloud_prefix = path_parts[1] if len(path_parts) > 1 else ""

        eloq_store_cloud_endpoint = read_config(
            f"{test_root_dir}/storage.cnf", "eloq_store_cloud_endpoint=")
        if eloq_store_cloud_endpoint.find("http://")==0:
            self.secure = False
            self.s3_endpoint = eloq_store_cloud_endpoint.lstrip("http://")
        elif eloq_store_cloud_endpoint.find("https://")==0:
            self.secure = True
            self.s3_endpoint = eloq_store_cloud_endpoint.lstrip("https://")

        eloq_store_cloud_store_path = read_config(
            f"{test_root_dir}/storage.cnf", "eloq_store_cloud_store_path=")
        self.bucket_name = eloq_store_cloud_store_path.split("/")[0]

        self.eloq_store_cloud_access_key = read_config(
            f"{test_root_dir}/storage.cnf", "eloq_store_cloud_access_key=")
        self.eloq_store_cloud_secret_key = read_config(
            f"{test_root_dir}/storage.cnf", "eloq_store_cloud_secret_key=")
        self.client = minio.Minio(self.s3_endpoint, 
                                  access_key=self.eloq_store_cloud_access_key,
                                  secret_key=self.eloq_store_cloud_secret_key, 
                                  secure=self.secure )

    def start(self):
        if not os.path.exists(self.data_dir):
            logging.info(f"to mkdir: {self.data_dir}")
            os.makedirs(self.data_dir)

    def kill(self):
        pass

    def check_running(self):
        pass

    def check_clean(self):
        if os.path.exists(self.data_dir) and len(os.listdir(self.data_dir)) != 0:
            raise RuntimeError(
                f"EloqStore storage path is not empty before bootstrap")

    def clean_up(self):
        logging.info("EloqDssEloqStoreStorage.clean_up() called")
        if self.bucket_name:
            if not self.client.bucket_exists(self.bucket_name):
                logging.info(f"rocksdbcloud cleanup: s3 bucket {self.bucket_name} not exists")
                return        
            objects_to_delete = self.client.list_objects(self.bucket_name, recursive=True)
            for obj in objects_to_delete:
                self.client.remove_object(self.bucket_name, obj.object_name)
            self.client.remove_bucket(self.bucket_name)
            logging.info(f"cloud bucket#{self.bucket_name} has been cleaned up.")

        # Clean up local directory
        logging.info(f"Checking local directory cleanup: data_dir={self.data_dir}")
        if os.path.exists(self.data_dir):
            logging.info(f"clean directory: {self.data_dir}")
            shutil.rmtree(self.data_dir)
        
        # Clean up cloud storage if configured
        logging.info(f"Checking cloud storage cleanup: cloud_store_path={getattr(self, 'cloud_store_path', None)}, s3_endpoint={getattr(self, 's3_endpoint', None)}")
        if hasattr(self, 'cloud_store_path') and self.cloud_store_path and self.s3_endpoint:
            try:
                logging.info(f"Attempting to clean up cloud storage: bucket={self.bucket_name}, prefix={self.cloud_prefix}")
                client = minio.Minio(self.s3_endpoint,
                                   access_key=self.cloud_access_key,
                                   secret_key=self.cloud_secret_key,
                                   secure=self.secure)
                if client.bucket_exists(self.bucket_name):
                    # Delete all objects under the cloud prefix
                    objects_to_delete = list(client.list_objects(self.bucket_name, 
                                                           prefix=self.cloud_prefix, 
                                                           recursive=True))
                    logging.info(f"Found {len(objects_to_delete)} objects to delete in cloud storage")
                    for obj in objects_to_delete:
                        logging.info(f"Removing cloud object: {obj.object_name}")
                        client.remove_object(self.bucket_name, obj.object_name)
                    logging.info(f"Cleaned up eloqstore cloud storage: {self.bucket_name}/{self.cloud_prefix}")
                else:
                    logging.info(f"eloqstore cloud bucket does not exist: {self.bucket_name}")
            except Exception as e:
                logging.error(f"Error cleaning up eloqstore cloud storage: {e}")
                import traceback
                logging.error(traceback.format_exc())
        else:
            logging.info("Cloud storage cleanup skipped: not configured")

    def clean_up_node(self, node_id: int):
        node_data_path = os.path.join(self.data_dir, f"ds_{node_id}")
        if os.path.exists(node_data_path):
            logging.info(f"clean directory: {node_data_path}")
            shutil.rmtree(node_data_path)

# Read config from given config file
# This function can only check if the header(line start) exists in the file
# so if the value presents but is problematic this function will still succeed.


def bootstrap(install_path, num_nodes, test_root_dir, store: KVStore, dbtype: DBType,
              external_eloqdss_ip_port: str = None, ip_port_list: str = None,
              standby_ip_port_list: str = None, voter_ip_port_list: str = None,
              use_inprocess_eloqdss: bool = False):
    runtime_dir = f"{test_root_dir}/runtime"
    # Clear logs
    data_path0 = f"{runtime_dir}/test_data/datafarm0"
    data_paths = []
    for i in range(1, num_nodes + 1):
        data_paths.append(f"{runtime_dir}/test_data/datafarm{i}")
    script = ""
    script += f"rm -rf {data_path0}/cc_ng\n"
    script += f"rm -rf {data_path0}/tx_log\n"
    for i in range(num_nodes):
        script += f"rm -rf {data_paths[i]}/cc_ng\n"
        script += f"rm -rf {data_paths[i]}/tx_log\n"
    subprocess.Popen(shlex.split(script)).wait()

    # bootstrap
    logging.info("Bootstrapping")
    logging.info(f"ip_port_list: {ip_port_list}")
    # Calculate number of nodes from ip_port_list if provided
    if ip_port_list:
        nodes_from_ip_port_list = len([x for x in ip_port_list.split(',') if x.strip()])
    else:
        nodes_from_ip_port_list = num_nodes
    logging.info(f"nodes_from_ip_port_list: {nodes_from_ip_port_list}")
    config0_name = get_config_name(nodes_from_ip_port_list, dbtype, store)
    config0_path = f"{test_root_dir}/bootstrap_cnf/{config0_name}"
    log_path = f"{runtime_dir}/install_log.log"
    script = f"export LD_LIBRARY_PATH={install_path}/lib/\n"
    # script += f"export CASSANDRA_BIN_DIR=~/apache-cassandra-4.1.0/bin/\n"

    if dbtype == DBType.Mariadb:
        # Disable ASAN memory leak check as brpc::Server might leak
        script += f"export ASAN_OPTIONS=detect_leaks=0\n"
        script += f"{install_path}/scripts/mysql_install_db --defaults-file={config0_path} --basedir={install_path} --datadir={data_path0} --plugin-dir={install_path}/lib/plugin &> {log_path}"
    elif dbtype == DBType.Redis:
        extra_cmd_config = ""
        if ip_port_list:
            extra_cmd_config += f' --ip_port_list="{ip_port_list}"'
        if standby_ip_port_list:
            extra_cmd_config += f' --standby_ip_port_list="{standby_ip_port_list}"'
        if voter_ip_port_list:
            extra_cmd_config += f' --voter_ip_port_list="{voter_ip_port_list}"'

        if store == KVStore.Rocksdb:
            rocksdb_data_dir = f"{test_root_dir}/runtime/rocksdb_data"
            if os.path.exists(rocksdb_data_dir):
                shutil.rmtree(rocksdb_data_dir)
            if not os.path.exists(rocksdb_data_dir):
                os.makedirs(rocksdb_data_dir)
            rocksdb_data0_path = f"{rocksdb_data_dir}/data-install"
            
            extra_cmd_config += f" --rocksdb_storage_path={rocksdb_data0_path}"
        elif store == KVStore.EloqDssRocksdbCloudS3 or is_eloqstore(store):
            extra_cmd_config += f" --eloq_data_path={data_path0}"
            if use_inprocess_eloqdss:
                if store == KVStore.EloqDssRocksdbCloudS3:
                    # Read S3 parameters from bootstrap config file
                    rocksdb_cloud_bucket_prefix = read_config(config0_path, "rocksdb_cloud_bucket_prefix=")
                    rocksdb_cloud_bucket_name = read_config(config0_path, "rocksdb_cloud_bucket_name=")
                    rocksdb_cloud_s3_endpoint_url = read_config(config0_path, "rocksdb_cloud_s3_endpoint_url=")
                    aws_access_key_id = read_config(config0_path, "aws_access_key_id=")
                    aws_secret_key = read_config(config0_path, "aws_secret_key=")
                    
                    extra_cmd_config += f" --rocksdb_cloud_bucket_prefix={rocksdb_cloud_bucket_prefix}"
                    extra_cmd_config += f" --rocksdb_cloud_bucket_name={rocksdb_cloud_bucket_name}"
                    extra_cmd_config += f" --rocksdb_cloud_object_path=dss"
                    extra_cmd_config += f" --rocksdb_cloud_s3_endpoint_url={rocksdb_cloud_s3_endpoint_url}"
                    extra_cmd_config += f" --txlog_rocksdb_cloud_bucket_prefix={rocksdb_cloud_bucket_prefix}"
                    extra_cmd_config += f" --txlog_rocksdb_cloud_bucket_name={rocksdb_cloud_bucket_name}"
                    extra_cmd_config += f" --txlog_rocksdb_cloud_object_path=txlog"
                    extra_cmd_config += f" --txlog_rocksdb_cloud_s3_endpoint_url={rocksdb_cloud_s3_endpoint_url}"
                    extra_cmd_config += f" --aws_access_key_id={aws_access_key_id}"
                    extra_cmd_config += f" --aws_secret_key={aws_secret_key}"
                elif is_eloqstore(store):
                    eloq_store_open_files_limit = read_config(config0_path, "eloqstore_open_files_limit=")
                    eloq_store_buffer_pool_size = read_config(config0_path, "eloqstore_buffer_pool_size=")
                    extra_cmd_config += f" --eloq_store_open_files_limit={eloq_store_open_files_limit}"
                    extra_cmd_config += f" --eloq_store_buffer_pool_size={eloq_store_buffer_pool_size}"
                    if is_eloqstore_cloud(store):
                        eloq_store_cloud_endpoint = read_config(config0_path, "eloq_store_cloud_endpoint=")
                        eloq_store_cloud_access_key = read_config(config0_path, "eloq_store_cloud_access_key=")
                        eloq_store_cloud_secret_key = read_config(config0_path, "eloq_store_cloud_secret_key=")
                        extra_cmd_config += f" --eloq_store_cloud_endpoint={eloq_store_cloud_endpoint}"
                        extra_cmd_config += f" --eloq_store_cloud_access_key={eloq_store_cloud_access_key}"
                        extra_cmd_config += f" --eloq_store_cloud_secret_key={eloq_store_cloud_secret_key}"
                    eloq_store_pages_per_file_shift = read_config_optional(config0_path, "eloqstore_pages_per_file_shift=")
                    if eloq_store_pages_per_file_shift:
                        extra_cmd_config += f" --eloq_store_pages_per_file_shift={eloq_store_pages_per_file_shift}"
            elif external_eloqdss_ip_port:
                extra_cmd_config += f" --eloq_dss_peer_node={external_eloqdss_ip_port}"

        script += f"{install_path}/bin/eloqkv --config={config0_path} {extra_cmd_config} --logtostderr=true --bootstrap=true &>> {log_path}"

    shell_path = f"{runtime_dir}/installdb.sh"
    with open(shell_path, "w") as shell_file:
        shell_file.write(script)

    result = subprocess.run(["bash", shell_path],
                            check=True, capture_output=False)

    # Clean up old data dirs
    script = ""
    for i in range(num_nodes):
        data_des = data_paths[i]
        script += f"rm -rf {data_des}\n"

    subprocess.Popen(shlex.split(script)).wait()

    if dbtype == DBType.Mariadb:
        # Copy data dirs
        data_src = data_path0
        if store == KVStore.EloqDssRocksdbCloudS3 or store == KVStore.EloqDssEloqStoreCloud:
            shutil.rmtree(f"{data_src}/eloq_dss")
        for i in range(num_nodes):
            data_des = data_paths[i]
            shutil.copytree(data_src, data_des, dirs_exist_ok=True)

    if dbtype == DBType.Redis and (store == KVStore.Rocksdb):
        assert (os.path.exists(rocksdb_data0_path))
        # copy rocksdb data to all nodes
        data_src = rocksdb_data0_path
        for i in range(1, num_nodes+1):
            data_des = f"{rocksdb_data_dir}/data_{i}"
            shutil.copytree(data_src, data_des, dirs_exist_ok=True)
    elif dbtype == DBType.Redis and (store == KVStore.EloqDssEloqStoreLocal):
        data_src = data_path0
        for i in range(num_nodes):
            data_des = data_paths[i]
            shutil.copytree(data_src, data_des, dirs_exist_ok=True)

# Ensure no mysqld is running
def check_proc_clean(dbtype: DBType):
    proc_name = ""
    if dbtype == DBType.Mariadb:
        proc_name = "mysqld"
    else:
        assert (dbtype == DBType.Redis)
        proc_name = "eloqkv"

    for proc in psutil.process_iter(["name"]):
        if proc_name in proc.info["name"] and \
                proc.status() != psutil.STATUS_ZOMBIE:
            raise RuntimeError(
                f"Tring to start cluster while there are existing {proc_name}(s) running"
            )

def is_pid_alive(pid):
    if not pid or pid <= 0:
        return False
    try:
        return psutil.pid_exists(pid) and psutil.Process(pid).status() != psutil.STATUS_ZOMBIE
    except psutil.NoSuchProcess:
        return False


def process_env(install_path):
    env = os.environ.copy()
    env["LD_LIBRARY_PATH"] = f"{install_path}/lib"
    return env


def start_managed_process(command, log_path, install_path, log_mode="ab"):
    log_file = open(log_path, log_mode)
    try:
        proc = subprocess.Popen(
            command,
            cwd="..",
            stdout=log_file,
            stderr=subprocess.STDOUT,
            env=process_env(install_path),
            start_new_session=True,
        )
    except Exception:
        log_file.close()
        raise
    return proc, log_file


def close_log_file(log_file):
    if log_file is not None and not log_file.closed:
        log_file.close()


def kill_managed_process(proc, pid):
    if proc is not None:
        if proc.poll() is None:
            try:
                os.killpg(proc.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            except OSError:
                proc.kill()
        return

    if is_pid_alive(pid):
        try:
            os.kill(pid, signal.SIGKILL)
        except ProcessLookupError:
            pass

# ds_shards: all shard members in list, eg. [[node1-1, node1-2],[node2-1, node2-2, ...] ...]
# ds_shards_status: status of shard in ds_shards, eg. ["read_write", "closed", ...]
def build_dss_config(config_save_path:str, 
                     this_node:str, 
                     ds_shards:List[List[str]], 
                     ds_shards_status:List[str]):
    # data_store_config
    ds_cfg = f"""
[version]
topology_version=1

[sharding]
algorithm=hash-key

[this_node]
node={this_node}

[shard]
shard_count={len(ds_shards)}
"""
    for i in range(len(ds_shards)):
        group_cfg=f"""
[node_list_shard{i}]
shard_status={ds_shards_status[i]}
shard_version=1
"""
        for j in range(len(ds_shards[i])):
            group_cfg += f"node{j}={ds_shards[i][j]}\n"
        
        ds_cfg += group_cfg
        
    with open(config_save_path, "w") as f:
        f.write(ds_cfg)
        

def convert_ip_port_list_to_tx_ip_port_list(ip_port_list: str) -> str:
    """Convert ip_port_list to tx_ip_port_list by adding 10000 to each port, supporting ',' or '|' delimiters."""
    if not ip_port_list:
        return ""
    # Detect delimiter
    delimiter = ','
    if '|' in ip_port_list:
        delimiter = '|'
    items = []
    for item in ip_port_list.split(delimiter):
        item = item.strip()
        if ':' in item:
            ip, port = item.rsplit(':', 1)
            if port.isdigit():
                tx_port = int(port) + 10000
                items.append(f"{ip}:{tx_port}")
            else:
                # If port is not numeric, keep original
                items.append(item)
        else:
            items.append(item)
    return delimiter.join(items)

def build_redis_config(test_root_dir, runtime_dir, store: KVStore,
                       node_id, redis_port, eloq_ip_list="", ng_replica_num=3,
                       external_eloqdss_ip_port=None, enable_wal=True, enable_kv=True,
                       archive_object_path=None, archive_move_interval_seconds=None,
                       log_retention_days=None, log_purger_schedule=None,
                       txlog_service_list="127.0.0.1:9000", txlog_group_replica_num=3,
                       logserver_snapshot_interval=10):
    store_cfg = ""
    if store == KVStore.Cassandra:
        config_path = f"{test_root_dir}/storage.cnf"
        store_cfg = f"""
[store]
cass_hosts={read_config(config_path, "eloq_cass_hosts=")}
cass_port={read_config(config_path, "eloq_cass_port=")}
cass_user=cassandra
cass_password=cassandra
cass_keyspace={read_config(config_path, "eloq_keyspace_name=")}
cass_keyspace_class=SimpleStrategy
cass_keyspace_replication=1
"""

    elif store == KVStore.Dynamo:
        config_path = f"{test_root_dir}/storage.cnf"
        store_cfg = f"""
[store]
dynamodb_endpoint={read_config(config_path, "eloq_dynamodb_endpoint=")}
dynamodb_region={read_config(config_path, "eloq_dynamodb_region=")}
aws_access_key_id={read_config(config_path, "eloq_aws_access_key_id=")}
aws_secret_key={read_config(config_path, "eloq_aws_secret_key=")}
dynamodb_keyspace={read_config(config_path, "eloq_keyspace_name=")}
"""
    elif store == KVStore.Rocksdb:
        config_path = f"{test_root_dir}/storage.cnf"
        store_cfg = f"""
[store]
rocksdb_storage_path={runtime_dir}/rocksdb_data/data_{node_id}
"""
        
    elif store == KVStore.EloqDssRocksdbCloudS3:
        config_path = f"{test_root_dir}/storage.cnf"
        store_cfg = f"""
[store]
rocksdb_cloud_bucket_prefix={read_config(config_path, "rocksdb_cloud_bucket_prefix=")}
rocksdb_cloud_bucket_name={read_config(config_path, "rocksdb_cloud_bucket_name=")}
rocksdb_cloud_object_path=dss
rocksdb_cloud_s3_endpoint_url={read_config(config_path, "rocksdb_cloud_s3_endpoint_url=")}
aws_access_key_id={read_config(config_path, "aws_access_key_id=")}
aws_secret_key={read_config(config_path, "aws_secret_key=")}
rocksdb_cloud_purger_periodicity_secs={read_config(config_path, "rocksdb_cloud_purger_periodicity_secs=")}
"""
        if not external_eloqdss_ip_port:
            if node_id == 1:
                assert (redis_port == 7479)
                ds_endpoint = "127.0.0.1:17486"
                build_dss_config(f"{runtime_dir}/data_store_config_{node_id}.ini", 
                            ds_endpoint,
                            [[ds_endpoint]], 
                            ["read_write"])
            else:
                store_cfg += "\n"
                store_cfg += "eloq_dss_peer_node=127.0.0.1:17486"
                store_cfg += "\n"
        else:
            store_cfg += "\n"
            store_cfg += f"eloq_dss_peer_node={external_eloqdss_ip_port}"
            store_cfg += "\n"

    elif is_eloqstore(store):
        config_path = f"{test_root_dir}/storage.cnf"
        store_cfg = f"""
[store]
# eloqstore
"""        
        if external_eloqdss_ip_port:
            store_cfg += f"eloq_dss_peer_node={external_eloqdss_ip_port}"
            store_cfg += "\n"
        else:
            # these are used by txlog-with-rocksdb_cloud
            store_cfg += """
aws_access_key_id={read_config(config_path, "aws_access_key_id=")}
aws_secret_key={read_config(config_path, "aws_secret_key=")}
"""
            
            eloq_store_worker_num=2
            eloq_store_open_files_limit=read_config(config_path, "eloqstore_open_files_limit=")
            eloq_store_buffer_pool_size=read_config(config_path, "eloqstore_buffer_pool_size=")
            store_cfg += f"""
eloq_store_worker_num={eloq_store_worker_num}
eloq_store_open_files_limit={eloq_store_open_files_limit}
eloq_store_buffer_pool_size={eloq_store_buffer_pool_size}
eloq_store_pages_per_file_shift=4
"""
            if is_eloqstore_cloud(store):
                eloq_store_cloud_endpoint=read_config(config_path, "eloq_store_cloud_endpoint=")
                eloq_store_cloud_access_key=read_config(config_path, "eloq_store_cloud_access_key=")
                eloq_store_cloud_secret_key=read_config(config_path, "eloq_store_cloud_secret_key=")
                eloq_store_cloud_store_path=read_config(config_path, "eloq_store_cloud_store_path=")
                store_cfg += f"""eloq_store_cloud_endpoint={eloq_store_cloud_endpoint}
eloq_store_cloud_access_key={eloq_store_cloud_access_key}
eloq_store_cloud_secret_key={eloq_store_cloud_secret_key}
eloq_store_cloud_store_path={eloq_store_cloud_store_path}
"""
            pages_per_file_shift = read_config_optional(config_path, "eloqstore_pages_per_file_shift=")
            if pages_per_file_shift:
                store_cfg += f"eloq_store_pages_per_file_shift={pages_per_file_shift}\n"
    else:
        print("Unsupport kvstore type: ", store)
        assert False

    filename = f"my_{node_id}.cnf"
    file = os.path.join(runtime_dir, filename)
    enable_wal_str = "true" if enable_wal else "false"
    enable_kv_str = "true" if enable_kv else "false"
    logging.info(f"build redis config for node {node_id}, ng_replica_num={ng_replica_num}")
    tx_port = redis_port + 10000
    tx_ip_port_list = convert_ip_port_list_to_tx_ip_port_list(eloq_ip_list)
    contents = f"""
[local]
tx_ip=127.0.0.1
eloqkv_port={redis_port}
tx_port={tx_port}
core_number=2
checkpointer_interval=10
node_memory_limit_mb=4000
enable_data_store={enable_kv_str}
enable_wal={enable_wal_str}
eloq_data_path={runtime_dir}/test_data/datafarm{node_id}
event_dispatcher_num=1
auto_redirect=true
"""
    if store == KVStore.EloqDssRocksdbCloudS3:
        config_path = f"{test_root_dir}/storage.cnf"
        contents += f"""
txlog_rocksdb_cloud_bucket_prefix={read_config(config_path, "rocksdb_cloud_bucket_prefix=")}
txlog_rocksdb_cloud_bucket_name={read_config(config_path, "rocksdb_cloud_bucket_name=")}
txlog_rocksdb_cloud_object_path=txlog
txlog_rocksdb_cloud_s3_endpoint_url={read_config(config_path, "rocksdb_cloud_s3_endpoint_url=")}
"""
        # Add archive configuration if provided
        if archive_object_path is not None:
            contents += f"txlog_rocksdb_cloud_archive_object_path={archive_object_path}\n"
        if archive_move_interval_seconds is not None:
            contents += f"txlog_rocksdb_cloud_archive_move_interval_seconds={archive_move_interval_seconds}\n"
        if log_retention_days is not None:
            contents += f"txlog_rocksdb_cloud_log_retention_days={log_retention_days}\n"
        if log_purger_schedule is not None:
            contents += f"txlog_rocksdb_cloud_log_purger_schedule={log_purger_schedule}\n"
    
    # Add logserver_snapshot_interval for all store types
    if logserver_snapshot_interval is not None:
        contents += f"logserver_snapshot_interval={logserver_snapshot_interval}\n"


    contents += f"""
[cluster]
ip_port_list={eloq_ip_list}
tx_ip_port_list={tx_ip_port_list}
tx_nodegroup_replica_num={ng_replica_num}
"""
    if txlog_service_list is not None:
        contents += f"txlog_service_list={txlog_service_list}\n"
    if txlog_group_replica_num is not None:
        contents += f"txlog_group_replica_num={txlog_group_replica_num}\n"

    contents += store_cfg
    with open(file, "w") as f:
        f.write(contents)


def build_redis_configs(test_root_dir, runtime_dir, start_nid, num_node, store: KVStore,
                            external_eloqdss_ip_port=None, enable_wal=True, enable_kv=True,
                            archive_object_path=None, archive_move_interval_seconds=None,
                            log_retention_days=None, log_purger_schedule=None,
                            txlog_service_list="127.0.0.1:9000", txlog_replica_num=3,
                            logserver_snapshot_interval=10):
    eloq_ip_list = ",".join(
        [f"127.0.0.1:{7379 + (i * 100)}" for i in range(start_nid,
                                                        start_nid + num_node)]
    )
    ng_replica_num = 3
    for i in range(start_nid, start_nid + num_node):
        redis_port = 7379 + (i * 100)
        build_redis_config(test_root_dir, runtime_dir, store,
                            i, redis_port, eloq_ip_list, ng_replica_num,
                            external_eloqdss_ip_port=external_eloqdss_ip_port,
                            enable_wal=enable_wal, enable_kv=enable_kv,
                            archive_object_path=archive_object_path,
                            archive_move_interval_seconds=archive_move_interval_seconds,
                            log_retention_days=log_retention_days,
                            log_purger_schedule=log_purger_schedule,
                            txlog_service_list=txlog_service_list,
                            txlog_group_replica_num=txlog_replica_num,
                            logserver_snapshot_interval=logserver_snapshot_interval)

def build_redis_configs2(
    test_root_dir,
    runtime_dir,
    start_nid,
    store: KVStore,
    config: EloqkvConfig,
    external_eloqdss_ip_port
):
    assert (config is not None)

    store_cfg = ""
    if store == KVStore.Cassandra:
        config_path = f"{test_root_dir}/storage.cnf"
        store_cfg = f"""
[store]
cass_hosts={read_config(config_path, "eloq_cass_hosts=")}
cass_port={read_config(config_path, "eloq_cass_port=")}
cass_user=cassandra
cass_password=cassandra
cass_keyspace={read_config(config_path, "eloq_keyspace_name=")}
cass_keyspace_class=SimpleStrategy
cass_keyspace_replication=1
"""

    elif store == KVStore.Dynamo:
        config_path = f"{test_root_dir}/storage.cnf"
        store_cfg = f"""
[store]
dynamodb_endpoint={read_config(config_path, "eloq_dynamodb_endpoint=")}
dynamodb_region={read_config(config_path, "eloq_dynamodb_region=")}
aws_access_key_id={read_config(config_path, "eloq_aws_access_key_id=")}
aws_secret_key={read_config(config_path, "eloq_aws_secret_key=")}
dynamodb_keyspace={read_config(config_path, "eloq_keyspace_name=")}
"""
    else:
        # configure store at follow based on node_id
        assert store in (
            KVStore.Rocksdb,
            KVStore.EloqDssRocksdbCloudS3,
            KVStore.EloqDssEloqStoreLocal,
            KVStore.EloqDssEloqStoreCloud,
        )

    for i in range(len(config.nodes_to_start)):
        node = config.nodes_to_start[i]
        assert len(node) == 2
        node_ip = node[0]
        node_port = node[1]
        node_id = start_nid + i
        filename = f"my_{node_id}.cnf"
        file = os.path.join(runtime_dir, filename)
        tx_port = node_port + 10000
        tx_ip_port_list = convert_ip_port_list_to_tx_ip_port_list(config.ip_port_list)
        contents = f"""
[local]
tx_ip={node_ip}
eloqkv_port={node_port}
tx_port={tx_port}
core_number=2
checkpointer_interval=10
node_memory_limit_mb=4000
enable_data_store={config.enable_data_store}
enable_wal={config.enable_wal}
enable_cache_replacement={config.enable_cache_replacement}
eloq_data_path={runtime_dir}/test_data/datafarm{node_id}
event_dispatcher_num=1
auto_redirect=true
"""
        if store in (
            KVStore.EloqDssRocksdbCloudS3,
            KVStore.EloqDssEloqStoreLocal,
            KVStore.EloqDssEloqStoreCloud,
        ):
           config_path = f"{test_root_dir}/storage.cnf"
           contents += f"""
txlog_rocksdb_cloud_bucket_prefix={read_config(config_path, "rocksdb_cloud_bucket_prefix=")}
txlog_rocksdb_cloud_bucket_name={read_config(config_path, "rocksdb_cloud_bucket_name=")}
txlog_rocksdb_cloud_object_path=txlog
txlog_rocksdb_cloud_s3_endpoint_url={read_config(config_path, "rocksdb_cloud_s3_endpoint_url=")}
"""
        contents += f"""
[cluster]
ip_port_list={config.ip_port_list}
tx_ip_port_list={tx_ip_port_list}
"""
        # Add standby_ip_port_list and tx_standby_ip_port_list only if standby_ip_port_list exists
        if config.standby_ip_port_list:
            tx_standby_ip_port_list = convert_ip_port_list_to_tx_ip_port_list(config.standby_ip_port_list)
            contents += f"standby_ip_port_list={config.standby_ip_port_list}\n"
            contents += f"tx_standby_ip_port_list={tx_standby_ip_port_list}\n"
        
        # Add voter_ip_port_list and tx_voter_ip_port_list only if voter_ip_port_list exists
        if config.voter_ip_port_list:
            tx_voter_ip_port_list = convert_ip_port_list_to_tx_ip_port_list(config.voter_ip_port_list)
            contents += f"voter_ip_port_list={config.voter_ip_port_list}\n"
            contents += f"tx_voter_ip_port_list={tx_voter_ip_port_list}\n"
        
        contents += f"""txlog_service_list={config.txlog_service_list}
txlog_group_replica_num={config.txlog_group_replica_num}
max_standby_lag={config.max_standby_lag}
"""
        
        # Add branch name if specified
        if hasattr(config, 'eloq_dss_branch_name') and config.eloq_dss_branch_name:
            contents += f"\n[eloqdss]\n"
            contents += f"eloq_dss_branch_name={config.eloq_dss_branch_name}\n"

        if store == KVStore.Rocksdb:
            store_cfg = f"""
[store]
rocksdb_storage_path={runtime_dir}/rocksdb_data/data_{node_id}
"""
        elif store == KVStore.EloqDssRocksdbCloudS3:
            config_path = f"{test_root_dir}/storage.cnf"
            store_cfg = f"""
[store]
rocksdb_cloud_bucket_prefix={read_config(config_path, "rocksdb_cloud_bucket_prefix=")}
rocksdb_cloud_bucket_name={read_config(config_path, "rocksdb_cloud_bucket_name=")}
rocksdb_cloud_object_path=dss
rocksdb_cloud_s3_endpoint_url={read_config(config_path, "rocksdb_cloud_s3_endpoint_url=")}
aws_access_key_id={read_config(config_path, "aws_access_key_id=")}
aws_secret_key={read_config(config_path, "aws_secret_key=")}
"""
            if not external_eloqdss_ip_port:
                # For standby tests with in-process data store service, don't add eloq_dss_peer_node
                # Store parameters will be added as command-line arguments when starting eloqkv
                store_cfg += "\n"
            else:
                store_cfg += "\n"
                store_cfg += f"eloq_dss_peer_node={external_eloqdss_ip_port}"
                store_cfg += "\n"

        elif is_eloqstore(store):
            config_path = f"{test_root_dir}/storage.cnf"
            store_cfg = f"""
[store]
# eloqstore
"""
            if external_eloqdss_ip_port:
                store_cfg += "\n"
                store_cfg += f"eloq_dss_peer_node={external_eloqdss_ip_port}"
                store_cfg += "\n"
            else:
                # these are used by txlog-with-rocksdb_cloud
                store_cfg += f"""
aws_access_key_id={read_config(config_path, "aws_access_key_id=")}
aws_secret_key={read_config(config_path, "aws_secret_key=")}
"""                       
                eloq_store_worker_num=2
                eloq_store_open_files_limit=read_config(config_path, "eloqstore_open_files_limit=")
                eloq_store_buffer_pool_size=read_config(config_path, "eloqstore_buffer_pool_size=")
                store_cfg += f"""
eloq_store_worker_num={eloq_store_worker_num}
eloq_store_open_files_limit={eloq_store_open_files_limit}
eloq_store_buffer_pool_size={eloq_store_buffer_pool_size}
eloq_store_pages_per_file_shift=4
"""
                if is_eloqstore_cloud(store):
                    eloq_store_cloud_endpoint=read_config(config_path, "eloq_store_cloud_endpoint=")
                    eloq_store_cloud_access_key=read_config(config_path, "eloq_store_cloud_access_key=")
                    eloq_store_cloud_secret_key=read_config(config_path, "eloq_store_cloud_secret_key=")
                    eloq_store_cloud_store_path=read_config(config_path, "eloq_store_cloud_store_path=")
                    store_cfg += f"""eloq_store_cloud_endpoint={eloq_store_cloud_endpoint}
eloq_store_cloud_access_key={eloq_store_cloud_access_key}
eloq_store_cloud_secret_key={eloq_store_cloud_secret_key}
eloq_store_cloud_store_path={eloq_store_cloud_store_path}
"""
                pages_per_file_shift = read_config_optional(config_path, "eloqstore_pages_per_file_shift=")
                if pages_per_file_shift:
                    store_cfg += f"eloq_store_pages_per_file_shift={pages_per_file_shift}\n"
        else:
            print(f"Unsupport kvstore type: ", store)
            assert False

        contents += store_cfg
        with open(file, "w") as f:
            f.write(contents)


def build_mysql_config(test_root_dir, runtime_dir, install_path, store: KVStore,
                       node_id, tx_port, mysql_port, eloq_ip_list="", ng_replica_num=3,
                       external_eloqdss_ip_port=None):
    store_cfg = ""
    if store == KVStore.Cassandra:
        config_path = f"{test_root_dir}/storage.cnf"
        store_cfg = f"""eloq_kv_storage=cass
eloq_cass_user=cassandra
eloq_cass_password=cassandra
eloq_cass_hosts={read_config(config_path, "eloq_cass_hosts=")}
eloq_keyspace_name={read_config(
    config_path, "eloq_keyspace_name=")}
"""
    elif store == KVStore.Dynamo:
        config_path = f"{test_root_dir}/storage.cnf"
        store_cfg = f"""eloq_kv_storage=dynamo
# credentials does not matter if you are not running DynamoDB on AWS
eloq_aws_access_key_id={read_config(
    config_path, "eloq_aws_access_key_id=")}
eloq_aws_secret_key={read_config(
    config_path, "eloq_aws_secret_key=")}
eloq_dynamodb_region={read_config(
    config_path, "eloq_dynamodb_region=")}
eloq_dynamodb_endpoint={read_config(
    config_path, "eloq_dynamodb_endpoint=")}
"""
    elif store == KVStore.EloqDssRocksdbCloudS3 or is_eloqstore(store):
        assert external_eloqdss_ip_port
        store_cfg = f"""eloq_kv_storage=eloqds
eloq_dss_peer_node={external_eloqdss_ip_port}
"""
    else:
        print("Unsupport kvstore type: ", store)
        assert False

    filename = f"my_{node_id}.cnf"
    logging.info(f"filename = {filename}")
    file = os.path.join(runtime_dir, filename)
    contents = f"""[mariadb]
plugin_maturity=experimental
datadir={runtime_dir}/test_data/datafarm{node_id}
lc_messages_dir={install_path}/share
plugin_dir={install_path}/lib/plugin
max_connections=500
core_file
skip-log-bin
port={mysql_port}
socket=/tmp/mysql{mysql_port}.sock
thread_handling=pool-of-threads
thread_pool_size=1
thread_pool_oversubscribe=10
thread_pool_dedicated_listener=1
table_open_cache_instances=20
plugin_load_add=ha_eloq
eloq
eloq_core_num=2
eloq_checkpointer_interval_sec=86400
eloq_local_ip=127.0.0.1:{tx_port}
eloq_ip_list={eloq_ip_list}
eloq_node_group_replica_num={ng_replica_num}
eloq_enable_mvcc=off
transaction_isolation=READ-COMMITTED
eloq_cc_protocol=OCC
eloq_node_memory_limit_mb=4000
"""
    contents += store_cfg
    with open(file, "w") as f:
        f.write(contents)


def build_mysql_configs(test_root_dir, runtime_dir, install_path, start_nid, num_node, store: KVStore,
                        external_eloqdss_ip_port=None):
    eloq_ip_list = ",".join(
        [f"127.0.0.1:{8000 + (i * 10)}" for i in range(start_nid,
                                                       start_nid + num_node)]
    )
    #ng_replica_num = 1 if num_node < 3 else 3
    ng_replica_num = 3
    for i in range(start_nid, start_nid + num_node):
        tx_port = 8000 + i*10
        mysql_port = 3300 + i
        build_mysql_config(test_root_dir, runtime_dir, install_path, store,
                           i, tx_port, mysql_port, eloq_ip_list, ng_replica_num,
                           external_eloqdss_ip_port)

def build_eloqstore_config(test_root_dir, runtime_dir, store: KVStore):
    """Generate eloqstore configuration file with additional settings.

    Args:
        test_root_dir: Root directory of the test
        runtime_dir: Runtime directory where the config file will be created

    Returns:
        Path to the generated configuration file
    """
    config_path = f"{test_root_dir}/storage.cnf"
    worker_num = read_config(config_path, "eloqstore_worker_num=")
    data_path = read_config(config_path, "eloqstore_data_path=")
    buffer_pool_size = read_config(config_path, "eloqstore_buffer_pool_size=")
    open_files_limit = read_config(config_path, "eloqstore_open_files_limit=")

    # Create the new config file
    new_config_path = f"{runtime_dir}/eloqdss_server_eloqstore.cnf"
    with open(f"{test_root_dir}/bootstrap_cnf/eloqdss_server.cnf", "r") as f:
        base_config = f.read()

    # Add the new configuration options
    additional_config = f"""
# eloqstore
eloq_store_buffer_pool_size={buffer_pool_size}
eloq_store_worker_num={worker_num}
eloq_store_data_path_list={runtime_dir}/eloq_dss/{data_path}
eloq_store_open_files_limit={open_files_limit}
eloq_store_pages_per_file_shift=4
"""
    pages_per_file_shift = read_config_optional(config_path, "eloqstore_pages_per_file_shift=")
    if pages_per_file_shift:
        additional_config += f"eloq_store_pages_per_file_shift={pages_per_file_shift}\n"

    # Append cloud EloqStore settings if present in storage.cnf
    if is_eloqstore_cloud(store):
        cloud_store_path = read_config_optional(config_path, "eloq_store_cloud_store_path=")
        additional_config += f"eloq_store_cloud_store_path={cloud_store_path}\n"
        cloud_provider = read_config_optional(config_path, "eloq_store_cloud_provider=")
        if cloud_provider:
            additional_config += f"eloq_store_cloud_provider={cloud_provider}\n"
        cloud_endpoint = read_config_optional(config_path, "eloq_store_cloud_endpoint=")
        if cloud_endpoint:
            additional_config += f"eloq_store_cloud_endpoint={cloud_endpoint}\n"
        cloud_access_key = read_config_optional(config_path, "eloq_store_cloud_access_key=")
        if cloud_access_key:
            additional_config += f"eloq_store_cloud_access_key={cloud_access_key}\n"
        cloud_secret_key = read_config_optional(config_path, "eloq_store_cloud_secret_key=")
        if cloud_secret_key:
            additional_config += f"eloq_store_cloud_secret_key={cloud_secret_key}\n"
    with open(new_config_path, "w") as f:
        f.write(base_config + additional_config)

    return new_config_path



class MonoCluster:
    def __init__(self, install_path, num_nodes, test_root_dir, store: KVStore, dbtype: DBType,
                 setup_config: EloqkvConfig = None, external_eloqdss_ip_port=None, 
                 enable_wal=True, enable_kv=True, eloq_dss_branch_name=None, archive_config=None,
                 txlog_service_list="127.0.0.1:9000", txlog_group_replica_num=3,
                 logserver_snapshot_interval=10):
        self.install_path = install_path
        self.num_nodes = num_nodes
        self.database_instances = {}
        self.redis_instances = {}
        self.cass_instance = None
        self.store = store
        self.dbtype = dbtype
        self.dyn_resource = None
        self.runtime_dir = f"{test_root_dir}/runtime"
        self.test_root_dir = test_root_dir
        self.setup_config = setup_config
        self.cmd_read_catalog = True
        self.external_eloqdss_ip_port = external_eloqdss_ip_port
        self.enable_wal = enable_wal
        self.enable_kv = enable_kv
        self.eloq_dss_branch_name = eloq_dss_branch_name
        self.txlog_service_list = txlog_service_list
        self.txlog_group_replica_num = txlog_group_replica_num
        self.logserver_snapshot_interval = logserver_snapshot_interval
        
        # Extract archive config if provided
        archive_object_path = None
        archive_move_interval_seconds = None
        log_retention_days = None
        log_purger_schedule = None
        
        if archive_config:
            archive_object_path = archive_config.get('archive_object_path')
            archive_move_interval_seconds = archive_config.get('archive_move_interval_seconds')
            log_retention_days = archive_config.get('log_retention_days')
            log_purger_schedule = archive_config.get('log_purger_schedule')

        if dbtype == DBType.Mariadb:
            build_mysql_configs(self.test_root_dir, self.runtime_dir,
                                self.install_path, 1, num_nodes, self.store,
                                self.external_eloqdss_ip_port)
        elif dbtype == DBType.Redis:
            if setup_config is not None:
                assert len(setup_config.nodes_to_start) == num_nodes
                build_redis_configs2(
                    self.test_root_dir,
                    self.runtime_dir,
                    1,
                    self.store,
                    setup_config,
                    self.external_eloqdss_ip_port
                )
                self.cmd_read_catalog = setup_config.cmd_read_catalog
            else:
                build_redis_configs(
                    self.test_root_dir, self.runtime_dir, 1, num_nodes, self.store,
                    self.external_eloqdss_ip_port, self.enable_wal, self.enable_kv,
                    archive_object_path, archive_move_interval_seconds,
                    log_retention_days, log_purger_schedule,
                    self.txlog_service_list, self.txlog_group_replica_num,
                    self.logserver_snapshot_interval
                )


    def get_next_cluster_id(self):
        cid = f"cluster_id#{uuid.uuid1()}"
        return cid

    def start_cluster(self):
        warnings.filterwarnings("ignore", category=ResourceWarning)
        if self.store == KVStore.Cassandra:
            host = read_config(
                f"{self.test_root_dir}/storage.cnf",
                "eloq_cass_hosts=",
            )
            self.cass_instance = CassCluster(
                contact_points=[host], protocol_version=5)
        elif self.store == KVStore.Dynamo:
            region_name = read_config(
                f"{self.test_root_dir}/storage.cnf", "eloq_dynamodb_region=")

            self.dyn_resource = boto3.resource(
                "dynamodb",
                endpoint_url=DynamoStorage(self.test_root_dir).host,
                region_name=region_name
            )

        num_nodes = self.num_nodes
        for i in range(1, num_nodes + 1):
            new_ins = DatabaseInstance(
                os.path.join(self.runtime_dir, f"my_{i}.cnf"),
                i,
                self.install_path,
                self.test_root_dir,
                self.dbtype,
                self.store,
                self.cmd_read_catalog,
                self.eloq_dss_branch_name,
            )
            new_ins.start()
            self.database_instances[i] = new_ins
            # wait first node init kv.
            time.sleep(2)

    def get_max_nid(self):
        max_nid = 0
        for nid in self.database_instances:
            max_nid = nid if max_nid < nid else max_nid
        return max_nid

    def get_min_nid(self):
        return min(self.database_instances.keys())

    def get_connection(self, id, timeout=0):
        try:
            conn = self.database_instances[id].get_connection(timeout)
            return conn
        except Error as e:
            logging.error("Failed to establish a connection.")
            raise RuntimeError(
                f"Failed to connect to node id: {id}"
            ) from e

    def shutdown_cluster(self):
        for id in self.database_instances:
            self.database_instances[id].stop()
        if self.store == KVStore.Cassandra and self.cass_instance is not None:
            self.cass_instance.shutdown()
            self.cass_instance = None
        elif self.store == KVStore.Dynamo:
            # No need to shutdown dynamo resource explicitly
            self.dyn_resource = None

    def add_node(self, new_nodes, custom_config={}):
        # build config file for new nodes
        if self.dbtype == DBType.Mariadb:
            logging.info(
                f"nodes = {self.num_nodes + 1}, new_nodes = {new_nodes}")
            build_mysql_configs(self.test_root_dir, self.runtime_dir,
                                self.install_path, self.num_nodes + 1, new_nodes, self.store,
                                self.external_eloqdss_ip_port)
        elif self.dbtype == DBType.Redis:
            build_redis_configs(self.test_root_dir, self.runtime_dir,
                                self.num_nodes + 1, new_nodes, self.store,
                                self.external_eloqdss_ip_port, self.enable_wal, self.enable_kv)

        # copy data dirs for new nodes

        if self.dbtype == DBType.Mariadb:
            runtime_dir = f"{self.test_root_dir}/runtime"
            data_src = f"{runtime_dir}/test_data/datafarm0"
            script = ""
            for i in range(self.num_nodes + 1, self.num_nodes + new_nodes + 1):
                data_des = f"{runtime_dir}/test_data/datafarm{i}"
                shutil.copytree(data_src, data_des, dirs_exist_ok=True)
                script += f"rm -rf {data_des}/cc_ng\n"
                script += f"rm -rf {data_des}/tx_log\n"
                script += f"rm -rf {data_des}/eloq_dss\n"

            subprocess.Popen(shlex.split(script)).wait()
        else:
            assert (self.dbtype == DBType.Redis)
            runtime_dir = f"{self.test_root_dir}/runtime"
            script = ""
            for i in range(self.num_nodes + 1, self.num_nodes + new_nodes + 1):
                data_des = f"{runtime_dir}/test_data/datafarm{i}"
                script += f"rm -rf {data_des}"

            subprocess.Popen(shlex.split(script)).wait()

        for i in range(self.num_nodes + 1, self.num_nodes + new_nodes + 1):
            new_ins = DatabaseInstance(
                os.path.join(self.runtime_dir, f"my_{i}.cnf"),
                i,
                self.install_path,
                self.test_root_dir,
                self.dbtype,
                self.store,
                self.cmd_read_catalog,
                self.eloq_dss_branch_name,
            )
            for cnf in custom_config:
                new_ins.set_config(
                    cnf, custom_config[cnf][0], custom_config[cnf][1])
            new_ins.start()
            self.database_instances[i] = new_ins
        self.num_nodes += new_nodes

    def add_single_node(self, server_port, tx_port, custom_config={}, do_start=True) -> int:
        new_nid = self.get_max_nid() + 1
        # build config file for new nodes
        if self.dbtype == DBType.Mariadb:
            logging.info(
                f"nodes = {new_nid}, new_nodes = 1, mysql_port={server_port},tx_port={tx_port}")
            eloq_ip_list = f"127.0.0.1:{tx_port}"
            build_mysql_config(self.test_root_dir, self.runtime_dir, self.install_path, self.store,
                               new_nid, tx_port, server_port, eloq_ip_list)
        elif self.dbtype == DBType.Redis:
            logging.info(
                f"nodes = {new_nid}, new_nodes = 1, redis_port={server_port},tx_port={tx_port}")
            eloq_ip_list = f"127.0.0.1:{server_port}"
            build_redis_config(self.test_root_dir, self.runtime_dir, self.store,
                               new_nid, server_port, eloq_ip_list, 
                               external_eloqdss_ip_port=self.external_eloqdss_ip_port)

        # copy data dirs for new nodes

        if self.dbtype == DBType.Mariadb:
            runtime_dir = f"{self.test_root_dir}/runtime"
            data_src = f"{runtime_dir}/test_data/datafarm0"
            script = ""
            data_des = f"{runtime_dir}/test_data/datafarm{new_nid}"
            shutil.copytree(data_src, data_des, dirs_exist_ok=True)
            script += f"rm -rf {data_des}/cc_ng\n"
            script += f"rm -rf {data_des}/tx_log\n"

            subprocess.Popen(shlex.split(script)).wait()
        else:
            assert (self.dbtype == DBType.Redis)
            runtime_dir = f"{self.test_root_dir}/runtime"
            script = ""
            data_des = f"{runtime_dir}/test_data/datafarm{new_nid}"
            script += f"rm -rf {data_des}"

            subprocess.Popen(shlex.split(script)).wait()

        new_ins = DatabaseInstance(
            os.path.join(self.runtime_dir, f"my_{new_nid}.cnf"),
            new_nid,
            self.install_path,
            self.test_root_dir,
            self.dbtype,
            self.store,
            self.cmd_read_catalog,
            self.eloq_dss_branch_name,
        )
        for cnf in custom_config:
            new_ins.set_config(
                cnf, custom_config[cnf][0], custom_config[cnf][1])
        if do_start:
            new_ins.start()
        self.database_instances[new_nid] = new_ins
        self.num_nodes += 1
        return new_nid

    # remove node from tail
    def remove_node(self, node_cnt):
        for i in range(node_cnt):
            kill_id = len(self.database_instances)
            self.database_instances[kill_id].stop()
            file = os.path.join(self.runtime_dir, f"my_{kill_id}.cnf")
            script = f"rm -rf {self.runtime_dir}/test_data/datafarm{kill_id}\n"
            script += f"rm -rf {file}"
            # for data_store_test
            ds_conf = os.path.join(self.runtime_dir, f"data_store_config_{kill_id}.ini")
            script += f"rm -rf {ds_conf}"
            subprocess.Popen(shlex.split(script)).wait()
            self.database_instances.pop(kill_id)
        self.num_nodes -= node_cnt

    def remove_node_by_id(self, node_id):
        assert (node_id in self.database_instances)
        self.database_instances[node_id].stop()
        file = os.path.join(self.runtime_dir, f"my_{node_id}.cnf")
        script = f"rm -rf {self.runtime_dir}/test_data/datafarm{node_id}\n"
        script += f"rm -rf {file}"
        subprocess.Popen(shlex.split(script)).wait()
        self.database_instances.pop(node_id)
        self.num_nodes -= 1

    def wait_all_ng_ckpt_succeed(self):
        finished_ng_cnt = 0
        for id in self.database_instances:
            finished_ng_cnt += self.database_instances[id].wait_ckpt_succeed()

        if finished_ng_cnt != self.num_nodes:
            raise RuntimeError(
                "the checkpoint of some node groups are not be triggred, Try to verify this case in log file."
            )


class DatabaseInstance:
    def __init__(self, cnf_path, node_id, install_path, test_root_dir, dbtype: DBType, store: KVStore, cmd_read_catalog=True, eloq_dss_branch_name=None):
        self.cnf_path = cnf_path
        self.node_id = node_id
        self.conns = []
        self.begin_ckpts = set()

        self.dbtype = dbtype
        if dbtype == DBType.Mariadb:
            self.port = read_config(self.cnf_path, "port=")
            local_ip = read_config(self.cnf_path, "eloq_local_ip=")
            self.mono_ip = local_ip.split(":")[0]
            self.mono_port = local_ip.split(":")[1]
        elif dbtype == DBType.Redis:
            self.port = read_config(self.cnf_path, "eloqkv_port=")
            self.mono_ip = read_config(self.cnf_path, "tx_ip=")
            self.mono_port = read_config(self.cnf_path, "tx_port=")

        self.install_path = install_path
        self.runtime_dir = f"{test_root_dir}/runtime"
        self.test_root_dir = test_root_dir
        self.test_user = "test_user"
        self.save_log_time = 0
        self.cmd_read_catalog = "true" if cmd_read_catalog else "false"
        self.eloq_dss_branch_name = eloq_dss_branch_name
        self.store = store
        self.pid = -1
        self.proc = None
        self.log_file = None

    # Warning: this function doesn't check the correctness
    # of inputs contentwise or formatwise, the user needs to make sure
    # the inputs are correct!
    def set_config(self, key, section, val):
        config_path = self.cnf_path

        with open(config_path, "r") as f:
            config_lines = f.readlines()

        key_exists = False
        for i, line in enumerate(config_lines):
            if line.strip().startswith(key + "="):
                key_exists = True
                config_lines[i] = f"{key}={val}\n"
                break

        if not key_exists:
            config_lines.append(f"[{section}]\n")
            config_lines.append(f"{key}={val}\n")

        with open(config_path, "w") as f:
            f.writelines(config_lines)

    def start(self, run_purger=True):
        self.log_path = f"{self.runtime_dir}/node{self.node_id}_log"

        if self.dbtype == DBType.Mariadb:
            command = [
                f"{self.install_path}/bin/mysqld",
                f"--defaults-file={self.cnf_path}",
            ]
            log_mode = "wb"
        elif self.dbtype == DBType.Redis:
            command = [
                f"{self.install_path}/bin/eloqkv",
                f"--config={self.cnf_path}",
                f"--cmd_read_catalog={self.cmd_read_catalog}",
                "--logtostderr=true",
            ]
            if self.store == KVStore.EloqDssRocksdbCloudS3:
                run_purger_str = "true" if run_purger else "false"
                command.extend([
                    f"--rocksdb_cloud_run_purger={run_purger_str}",
                    "--rocksdb_cloud_purger_periodicity_secs=30",
                ])
            if self.eloq_dss_branch_name:
                command.append(f"--eloq_dss_branch_name={self.eloq_dss_branch_name}")
            log_mode = "ab"
        else:
            raise RuntimeError(f"Unsupported dbtype: {self.dbtype}")

        close_log_file(self.log_file)
        self.proc, self.log_file = start_managed_process(
            command,
            self.log_path,
            self.install_path,
            log_mode,
        )
        self.pid = self.proc.pid
        time.sleep(1)
        if self.proc.poll() is not None:
            return_code = self.proc.wait()
            close_log_file(self.log_file)
            self.log_file = None
            self.proc = None
            self.pid = -1
            raise RuntimeError(
                f"Failed to start Server, id: {self.node_id}, exit code: {return_code}"
            )

        logging.info(
            (
                f"Found the process of Server id: {self.node_id}. (Note this doesn't necessarily mean "
                f"Server has been successfully started, please use the log ({self.log_path}) to determine success if you are debugging.)"
            )
        )

    # Check if mysqld process exists
    def check_started(self):
        if not self.pid or self.pid <= 0:
            return
        proc_name = ""
        if self.dbtype == DBType.Mariadb:
            proc_name = "mysqld"
        elif self.dbtype == DBType.Redis:
            proc_name = "eloqkv"

        # started_num = 0
        # for proc in psutil.process_iter(["name"]):
        #     if proc_name in proc.info["name"]:
        #         started_num += 1
        # return started_num >= self.node_id
        if self.proc is not None:
            if self.proc.poll() is not None:
                return False
        elif not is_pid_alive(self.pid):
            return False

        if is_pid_alive(self.pid):
            tmp_proc = psutil.Process(self.pid)
            assert (tmp_proc.name() == proc_name)
            return True
        else:
            return False

    # Try to connect to mysql
    def get_connection(self, timeout):
        start_time = time.time()

        if self.dbtype == DBType.Mariadb:
            while time.time() - start_time < timeout:
                try:
                    conn = mysql.connector.connect(
                        host="127.0.0.1",
                        database="test",
                        user=getpass.getuser(),
                        password="",
                        unix_socket=f"/tmp/mysql{self.port}.sock",
                    )
                    if conn.is_connected():
                        logging.info(
                            f"Connected to MySQL server id: {self.node_id} at {self.port} aftre trying for {time.time() - start_time}s"
                        )

                        self.conns.append(conn)
                        return conn
                except mysql.connector.Error as e:
                    time.sleep(0.5)
            raise RuntimeError(
                f"Failed to connect to MySQL server id: {self.node_id} after timeout of {timeout}s"
            )
        elif self.dbtype == DBType.Redis:
            while time.time() - start_time < timeout:
                try:
                    conn = redis.Redis(host=self.mono_ip, port=self.port,
                                       decode_responses=True)
                    conn.ping()
                    # conn.execute_command("ping")

                    self.conns.append(conn)
                    return conn

                except Exception as e:
                    # The ideal is we never need to maually clean up things, so
                    # this should happen very sparsely(in case like cassandra server suddenly fails)
                    logging.info(f"Ping exception in cluster: {e}")
                    time.sleep(0.5)
            raise RuntimeError(
                f"Failed to connect to Redis server id: {self.node_id} after timeout of {timeout}s"
            )

    def file_readlines(self, file_path: str):
        for encode_fmt in ["utf-8", "latin1"]:
            try:
                with open(file=file_path, mode="r", encoding=encode_fmt) as f:
                    lines = f.readlines()
                    return lines
            except UnicodeDecodeError as e:
                logging.info(f"Failed to decode file, error:{e}")

    def file_read(self, file_path: str):
        for encode_fmt in ["utf-8", "latin1"]:
            try:
                with open(file=file_path, mode="r", encoding=encode_fmt) as f:
                    content = f.read()
                    return content
            except UnicodeDecodeError as e:
                logging.info(f"Failed to decode file, error:{e}")


    # Wait until checkpoint succeeds
    # Note: This function assumes 'Begin checkpoint with timestamp...' and 'Checkpoint of node group #n succeeded with timestamp'
    # will be logged by tx_service. If this assumption is no longer true, this function will fail and break the test.

    def wait_ckpt_succeed(self):
        time.sleep(5)
        new_ckpt_timestamps = list()
        begin_lines = list()

        lines = self.file_readlines(self.log_path)
        for i in range(len(lines)):
            if "Begin checkpoint with timestamp" in lines[i]:
                match = re.search(r'timestamp: (\d+).', lines[i])
                if match:
                    ckpt_timestamp = match.group(1)
                    if ckpt_timestamp not in self.begin_ckpts:
                        new_ckpt_timestamps.append(ckpt_timestamp)
                        begin_lines.append(i)
                else:
                    raise RuntimeError(
                        "`timestamp` is not found in log file. Try to verify log format: `Begin checkpoint with timestamp: <timestamp>.`")

        assert (len(new_ckpt_timestamps) == len(begin_lines))

        if len(new_ckpt_timestamps) == 0:
            logging.info(
                f"WARNING: Cannot find checkpoint begin record after notifying checkpointer!. Node ID: {self.node_id}")
            return 0

        # store checkpoint timestamp
        for i in range(len(new_ckpt_timestamps)):
            self.begin_ckpts.add(new_ckpt_timestamps[i])

            logging.info(
                f"Begin checkpoint with timestamp: {new_ckpt_timestamps[i]}")

        timeout = 300
        remain = timeout

        while True:
            finished_ckpt_timestamps = list()

            lines = self.file_readlines(self.log_path)
            # search from `begin_line`.
            for line in lines[begin_lines[0]:]:
                if "succeeded with timestamp" in line:
                    match = re.search(r'timestamp: (\d+)', line)
                    if match:
                        ckpt_timestamp = match.group(1)
                        finished_ckpt_timestamps.append(ckpt_timestamp)
                    else:
                        raise RuntimeError(
                            "`timestamp` is not found in log file. Try to verify log format: `succeeded with timestamp: <timestamp>`")

                if len(finished_ckpt_timestamps) == len(new_ckpt_timestamps):
                    break

            if len(finished_ckpt_timestamps) == len(new_ckpt_timestamps):
                for i in range(len(finished_ckpt_timestamps)):
                    logging.info(
                            f"Succeeded with timestamp: {finished_ckpt_timestamps[i]}")
                return len(finished_ckpt_timestamps)

            remain -= 1
            if remain <= 0:
                raise RuntimeError(
                    f"Couldn't find checkpoint succeed record after around {timeout} seconds!"
                )
            time.sleep(1)

    # Note: This function assumes 'Data migration: duplicate migration tx detected'
    # will be logged by tx_service. If this assumption is no longer true, this function will fail and break the test.
    def wait_duplicate_migration_tx_rejceted(self):
        timeout = 60
        remain = timeout
        encoding_fmt = "utf-8"

        while True:
            try:
                with open(self.log_path, "r", encoding=encoding_fmt) as file:
                    lines = file.readlines()
                    for line in lines:
                        if "Data migration: duplicate migration tx detected" in line:
                            logging.info(
                                f"Used around {timeout-remain} seconds to find 'Data migration: duplicate migration tx detected'"
                            )
                            return
            except UnicodeDecodeError as e:
                logging.info(f"Failed to decode file, error:{e}")
                encoding_fmt = "latin1"
            remain -= 1
            if remain <= 0:
                raise RuntimeError(
                    f"Couldn't find duplicate migration tx after around {timeout} seconds!"
                )
            time.sleep(1)

    def stop(self):
        if self.dbtype == DBType.Mariadb:
            # Close mysql conn
            for conn in self.conns:
                if conn is not None and conn.is_connected():
                    conn.close()
                    logging.info(
                        f"Closed connection to MySQL server id: {self.node_id}")
        elif self.dbtype == DBType.Redis:
            # Close redis conn
            for conn in self.conns:
                if conn is not None:
                    conn.close()
                    logging.info(
                        f"Closed connection to Redis server id: {self.node_id}")

        # Kill server
        if self.proc is not None or is_pid_alive(self.pid):
            logging.info(
                f"Try to stop Node id {self.node_id}, its process id is {self.pid}"
            )
            kill_managed_process(self.proc, self.pid)
            self.wait_until_crash(try_kill=True)
        else:
            close_log_file(self.log_file)
            self.log_file = None
            self.pid = -1

    def restart(self, run_purger=True):
        self.stop()
        # Make sure it's killed before we restart
        retry_num = 10
        while True:
            if not is_pid_alive(self.pid):
                break
            retry_num -= 1
            if retry_num <= 0:
                raise RuntimeError(
                    f"Node id {self.node_id} is still running after trying to kill it!"
                )
            time.sleep(1)

        self.start(run_purger=run_purger)

    def wait_until_crash(self, try_kill=False):
        timeout = 300
        left = timeout
        while True:
            if self.proc is not None:
                if self.proc.poll() is not None:
                    self.proc.wait()
                    close_log_file(self.log_file)
                    self.log_file = None
                    self.proc = None
                    self.pid = -1
                    logging.info(
                        f"Used about {timeout-left}s to find Node id {self.node_id} crashes"
                    )
                    break
            elif not is_pid_alive(self.pid):
                close_log_file(self.log_file)
                self.log_file = None
                self.pid = -1
                logging.info(
                    f"Used about {timeout-left}s to find Node id {self.node_id} crashes"
                )
                break

            if try_kill:
                logging.info(
                    f"Node {self.node_id} is still running after {timeout-left}, try to kill the process {self.pid}"
                )
                try:
                    kill_managed_process(self.proc, self.pid)
                except Exception as e:
                    logging.info(f"Failed to kill process {self.node_id}, {e}")

            left -= 1
            if left <= 0:
                raise RuntimeError(
                    f"Node id {self.node_id} is still running after {timeout-left}"
                )
            time.sleep(1)

    def save_log(self):
        self.save_log_time += 1
        directory = f"{self.test_root_dir}/runtime/killed_logs"
        if not os.path.exists(directory):
            os.makedirs(directory)
        with open(
            os.path.join(
                directory, f"node{self.node_id}_killed{self.save_log_time}_log"
            ),
            "w",
        ) as dest:
            dest.write(self.file_read(self.log_path))


class LogServiceInstance:
    def __init__(self,
                 install_path: str,
                 test_root_dir: str,
                 node_ip_ports: str,
                 node_id: int,
                 start_log_group_id: int,
                 replica_num: int):
        self.install_path = install_path
        self.test_root_dir = test_root_dir
        self.runtime_dir = f"{test_root_dir}/runtime/log_service"
        if not os.path.exists(self.runtime_dir):
            os.makedirs(self.runtime_dir)
        self.node_ip_ports = node_ip_ports
        self.node_id = node_id
        self.start_log_group_id = start_log_group_id
        self.log_group_replica_num = replica_num
        self.pid = -1
        self.proc = None
        self.log_file = None

    def start(self):
        self.log_path = f"{self.runtime_dir}/node{self.node_id}_log"
        self.storage_path = f"{self.runtime_dir}/data_{self.node_id}"
        command = [
            f"{self.install_path}/bin/launch_sv",
            f"--conf={self.node_ip_ports}",
            f"--node_id={self.node_id}",
            f"--storage_path={self.storage_path}",
            f"--start_log_group_id={self.start_log_group_id}",
            f"--log_group_replica_num={self.log_group_replica_num}",
            "--logtostderr=true",
        ]

        close_log_file(self.log_file)
        self.proc, self.log_file = start_managed_process(
            command,
            self.log_path,
            self.install_path,
        )
        self.pid = self.proc.pid
        time.sleep(1)
        if self.proc.poll() is not None:
            return_code = self.proc.wait()
            close_log_file(self.log_file)
            self.log_file = None
            self.proc = None
            self.pid = -1
            raise RuntimeError(
                f"Failed to start LogServer, id: {self.node_id}, exit code: {return_code}"
            )

        logging.info(
            (
                f"Found the process of LogServer id: {self.node_id}. (Note this doesn't necessarily mean "
                f"Server has been successfully started, please use the log ({self.log_path}) to determine success if you are debugging.)"
            )
        )

    # Check if logserver process exists
    def check_started(self):
        proc_name = "launch_sv"
        if self.proc is not None:
            if self.proc.poll() is not None:
                return False
        elif not is_pid_alive(self.pid):
            return False

        if is_pid_alive(self.pid):
            tmp_proc = psutil.Process(self.pid)
            assert (tmp_proc.name() == proc_name)
            return True
        else:
            return False

    def stop(self):
        # Kill server
        if self.proc is not None or is_pid_alive(self.pid):
            kill_managed_process(self.proc, self.pid)
            self.wait_until_crash(try_kill=True)
        else:
            close_log_file(self.log_file)
            self.log_file = None
            self.pid = -1

    def restart(self):
        self.stop()
        # Make sure it's killed before we restart
        retry_num = 10
        while True:
            if not is_pid_alive(self.pid):
                break
            retry_num -= 1
            if retry_num <= 0:
                raise RuntimeError(
                    f"LogService Node id {self.node_id} is still running after trying to kill it!"
                )
            time.sleep(1)

        self.start()

    def wait_until_crash(self, try_kill=False):
        timeout = 300
        left = timeout
        while True:
            if self.proc is not None:
                if self.proc.poll() is not None:
                    self.proc.wait()
                    close_log_file(self.log_file)
                    self.log_file = None
                    self.proc = None
                    self.pid = -1
                    logging.info(
                        f"Used about {timeout-left}s to find LogService Node id {self.node_id} crashes"
                    )
                    break
            elif not is_pid_alive(self.pid):
                close_log_file(self.log_file)
                self.log_file = None
                self.pid = -1
                logging.info(
                    f"Used about {timeout-left}s to find LogService Node id {self.node_id} crashes"
                )
                break

            if try_kill:
                try:
                    kill_managed_process(self.proc, self.pid)
                except Exception as e:
                    logging.info(
                        f"Failed to kill LogService process {self.node_id}, {e}")

            left -= 1
            if left <= 0:
                raise RuntimeError(
                    f"LogService Node id {self.node_id} is still running after {timeout-left} after fault injected"
                )
            time.sleep(1)

    def clean_up(self):
        if os.path.exists(self.storage_path):
            shutil.rmtree(self.storage_path)

    def check_clean(self):
        if os.path.exists(self.storage_path) and len(os.listdir(self.storage_path)) != 0:
            raise RuntimeError(
                f"Rocksdb storage path is not empty before bootstrap")

    # def save_log(self):
    #     self.save_log_time += 1
    #     directory = f"{self.test_root_dir}/runtime/killed_logs"
    #     if not os.path.exists(directory):
    #         os.makedirs(directory)
    #     with open(
    #         os.path.join(
    #             directory, f"node{self.node_id}_killed{self.save_log_time}_log"
    #         ),
    #         "w",
    #     ) as dest:
    #         with open(self.log_path, "r") as source:
    #             dest.write(source.read())



class EloqDssInstance:
    def __init__(self,
                 install_path: str,
                 test_root_dir: str,
                 store: KVStore = None):
        self.install_path = install_path
        self.test_root_dir = test_root_dir
        self.runtime_dir = f"{test_root_dir}/runtime/eloq_dss"
        if not os.path.exists(self.runtime_dir):
            os.makedirs(self.runtime_dir)

        self.pid = -1
        self.proc = None
        self.log_file = None

        if is_eloqstore(store):
            self.config_file_path = build_eloqstore_config(test_root_dir, f"{test_root_dir}/runtime", store)
        else:
            self.config_file_path = f"{test_root_dir}/bootstrap_cnf/eloqdss_server.cnf"

    def start(self):
        self.log_path = f"{self.runtime_dir}/eloqdss_server.log"
        self.storage_path = f"{self.runtime_dir}/data"
        command = [
            f"{self.install_path}/bin/dss_server",
            f"--config={self.config_file_path}",
            f"--data_path={self.storage_path}",
            "--logtostderr=true",
        ]

        close_log_file(self.log_file)
        self.proc, self.log_file = start_managed_process(
            command,
            self.log_path,
            self.install_path,
        )
        self.pid = self.proc.pid
        time.sleep(1)
        if self.proc.poll() is not None:
            return_code = self.proc.wait()
            close_log_file(self.log_file)
            self.log_file = None
            self.proc = None
            self.pid = -1
            raise RuntimeError(
                f"Failed to start EloqDssServer, exit code: {return_code}"
            )

        logging.info(
            (
                f"Found the process of EloqDssServer(PID: {self.pid}). (Note this doesn't necessarily mean "
                f"Server has been successfully started, please use the log ({self.log_path}) to determine success if you are debugging.)"
            )
        )

    # Check if EloqDssServer process exists
    def check_started(self, wait_connect=True):
        proc_name = "dss_server"
        if self.proc is not None:
            if self.proc.poll() is not None:
                return False
        elif not is_pid_alive(self.pid):
            return False

        if is_pid_alive(self.pid):
            tmp_proc = psutil.Process(self.pid)
            assert (tmp_proc.name() == proc_name)
        else:
            return False

        if wait_connect:
            self.wait_connected()
        return True
    
    def wait_connected(self):
        while True:
            options=[("grpc.client_idle_timeout_ms",1),]
            with grpc.insecure_channel("127.0.0.1:9100", options) as ds_channel:
                try:
                    ds_stub = ds_request_pb2_grpc.DataStoreRpcServiceStub(ds_channel)
                    # with grpc.insecure_channel("127.0.0.1:9100") as ds_channel:
                    # ds_stub = ds_request_pb2_grpc.DataStoreRpcServiceStub(ds_channel)
                    req = google.protobuf.empty_pb2.Empty()
                    resp= ds_stub.FetchDSSClusterConfig(req)
                    logging.info("EloqDssServer connected")
                    break
                except grpc._channel._InactiveRpcError as e:
                    logging.info(f"EloqDssServer not start, waitting")
                    time.sleep(1)
                except grpc.RpcError as e:
                    logging.info(f"EloqDssServer not connected, RpcError: {e}")
                    time.sleep(1)
                except Exception as e:
                    logging.info(f"EloqDssServer not connected, Error: {e}")
                    break

    def stop(self):
        # Kill server
        if self.proc is not None or is_pid_alive(self.pid):
            kill_managed_process(self.proc, self.pid)
            self.wait_until_crash(try_kill=True)
        else:
            close_log_file(self.log_file)
            self.log_file = None
            self.pid = -1

    def restart(self):
        self.stop()
        # Make sure it's killed before we restart
        retry_num = 10
        while True:
            if not is_pid_alive(self.pid):
                break
            retry_num -= 1
            if retry_num <= 0:
                raise RuntimeError(
                    f"EloqDssServer is still running after trying to kill it!"
                )
            time.sleep(1)

        self.start()

    def wait_until_crash(self, try_kill=False):
        timeout = 300
        left = timeout
        while True:
            if self.proc is not None:
                if self.proc.poll() is not None:
                    self.proc.wait()
                    close_log_file(self.log_file)
                    self.log_file = None
                    self.proc = None
                    self.pid = -1
                    logging.info(
                        f"Used about {timeout-left}s to find EloqDssServer crashes"
                    )
                    break
            elif not is_pid_alive(self.pid):
                close_log_file(self.log_file)
                self.log_file = None
                self.pid = -1
                logging.info(
                    f"Used about {timeout-left}s to find EloqDssServer crashes"
                )
                break

            if try_kill:
                try:
                    kill_managed_process(self.proc, self.pid)
                except Exception as e:
                    logging.info(f"Failed to kill EloqDssServer, {e}")

            left -= 1
            if left <= 0:
                raise RuntimeError(
                    f"EloqDssServer is still running after {timeout-left} after fault injected"
                )
            time.sleep(1)

    # Remove data files on local, not remove files on s3
    def clean_up(self):
        if os.path.exists(self.storage_path):
            shutil.rmtree(self.storage_path)

    def check_clean(self):
        if os.path.exists(self.storage_path) and len(os.listdir(self.storage_path)) != 0:
            raise RuntimeError(
                f"EloqDssServer storage path is not empty before bootstrap")
