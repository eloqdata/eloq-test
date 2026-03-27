import logging
import shlex
from test_lib import *
import time
import os
import subprocess
import signal
import yaml
import traceback
import shutil

# parsed_args that we should not pass to single tests
IGNORE_ARGS = ["-h", "--bootstrap", "--method"]

parsed_args = None


def append_args(command, local_parser, bootstrap=False):
    local_dests = []
    for local_action in local_parser._actions:
        local_dests.append(local_action.dest)
    for action in local_parser._actions:
        arg_name = action.option_strings[0]
        if action.dest not in local_dests or arg_name in IGNORE_ARGS:
            continue
        arg_value = getattr(parsed_args, action.dest)

        if arg_value is not None:
            command += f"{arg_name} {arg_value} "
    command += f"--bootstrap {'true' if bootstrap else 'false'} "
    return command


def run_by_dir(directory):
    test_list = None
    with open(os.path.join(directory, "enabled_tests.yaml"), "r") as file:
        config = yaml.safe_load(file)
        if "tests" in config and isinstance(config["tests"], list):
            test_list = []
            for entry in config["tests"]:
                if isinstance(entry, str):
                    if entry.strip().startswith("#"):
                        continue
                    test_list.append((entry, False))
                elif isinstance(entry, dict):
                    name = entry.get("name")
                    if not name:
                        raise RuntimeError(
                            "Invalid entry in enabled_tests.yaml: dict entry missing 'name' key."
                        )
                    bootstrap = entry.get("bootstrap", False)
                    test_list.append((name, bootstrap))
                else:
                    raise RuntimeError(
                        f"Invalid entry in enabled_tests.yaml: expected string or dict, got {type(entry).__name__}."
                    )
        else:
            raise RuntimeError(
                "Invalid enabled_tests.yaml. 'tests' key is missing or not a list."
            )

    for filename, bootstrap in test_list:
        file_path = os.path.join(directory, filename)

        if os.path.isdir(file_path):
            continue

        command = f"python3 {os.path.dirname(os.path.abspath(__file__))}/{directory}/{filename} "

        command = append_args(command, BaseParser().parser, bootstrap)
        print(f"Running: {command}")  # To be informative
        subprocess.run(shlex.split(command),
                       check=parsed_args.force == "false")
        time.sleep(1)


if __name__ == "__main__":
    suit_parser = SuiteParser().parser
    parsed_args = suit_parser.parse_args()

    logging.basicConfig(level=logging.ERROR)
    test_root_dir = os.path.dirname(os.path.abspath(__file__))
    storage_engine = None
    if parsed_args.storage == "cassandra":
        storage_engine = CassandraStorage(test_root_dir)
    elif parsed_args.storage == "dynamo":
        storage_engine = DynamoStorage(test_root_dir)
    elif parsed_args.storage == "rocksdb":
        storage_engine = RocksdbStorage(test_root_dir)
    elif parsed_args.storage == "eloqdss-rocksdb-cloud-s3":
        storage_engine = EloqDssRocksdbCloudS3Storage(test_root_dir)
    elif parsed_args.storage == "eloqdss-eloqstore-local":
        storage_engine = EloqDssEloqStoreLocalStorage(test_root_dir)
    elif parsed_args.storage == "eloqdss-eloqstore-cloud":
        storage_engine = EloqDssEloqStoreCloudStorage(test_root_dir)
    storage_enum = KVStore.from_arg(parsed_args.storage)
    dbtype_enum = DBType.from_arg(parsed_args.dbtype)

    handler = SignalHandler(test_root_dir, parsed_args.storage, dbtype_enum)
    signal.signal(signal.SIGINT, handler.sigint_handler)

    runtime_dir = f"{test_root_dir}/runtime"
    if os.path.exists(runtime_dir):
        shutil.rmtree(runtime_dir)
    os.makedirs(runtime_dir)

    single_test_dir = ""
    multi_test_dir = ""
    standby_test_dir = ""
    if dbtype_enum == DBType.Mariadb:
        single_test_dir = "mysql_test/single_test"
        multi_test_dir = "mysql_test/multi_test"
    else:
        assert (dbtype_enum == DBType.Redis)
        single_test_dir = "redis_test/single_test"
        multi_test_dir = "redis_test/multi_test"
        standby_test_dir = "redis_test/standby_test"

    try:
        eloqdss_instance=None
        external_eloqdss_ip_port=None
        if parsed_args.group is None:
            if storage_enum in (
                KVStore.EloqDssRocksdbCloudS3,
                KVStore.EloqDssEloqStoreLocal,
                KVStore.EloqDssEloqStoreCloud,
            ):
                # before bootstrap, must start eloqdss-server
                eloqdss_instance = EloqDssInstance(parsed_args.install_path, test_root_dir, storage_enum)
                external_eloqdss_ip_port = "127.0.0.1:9100"
                eloqdss_instance.start()
                eloqdss_instance.wait_connected()

            bootstrap(
                parsed_args.install_path,
                1,
                test_root_dir,
                storage_enum,
                dbtype_enum,
                external_eloqdss_ip_port,
                use_inprocess_eloqdss=False
            )
            
            # stop after bootstrap
            if eloqdss_instance:
                eloqdss_instance.stop()
                eloqdss_instance.wait_until_crash()

            run_by_dir(single_test_dir)

            # clean storage
            if eloqdss_instance:
                eloqdss_instance.wait_until_crash()
                eloqdss_instance.clean_up()
            storage_engine.clean_up()
            storage_engine.check_clean()

            if eloqdss_instance:
                eloqdss_instance.start()
                eloqdss_instance.wait_connected()

            bootstrap(
                parsed_args.install_path,
                3,
                test_root_dir,
                storage_enum,
                dbtype_enum,
                external_eloqdss_ip_port,
                use_inprocess_eloqdss=False
            )

            # stop after bootstrap
            if eloqdss_instance:
                eloqdss_instance.stop()
                eloqdss_instance.wait_until_crash()

            run_by_dir(multi_test_dir)

            # clean storage
            if eloqdss_instance:
                eloqdss_instance.wait_until_crash()
                eloqdss_instance.clean_up()
            storage_engine.clean_up()

        elif parsed_args.group == "single":
            if storage_enum in (
                KVStore.EloqDssRocksdbCloudS3,
                KVStore.EloqDssEloqStoreLocal,
                KVStore.EloqDssEloqStoreCloud,
            ):
                # before bootstrap, must start eloqdss-server
                eloqdss_instance = EloqDssInstance(parsed_args.install_path, test_root_dir, storage_enum)
                external_eloqdss_ip_port = "127.0.0.1:9100"
                eloqdss_instance.start()
                eloqdss_instance.wait_connected()
            
            bootstrap(
                parsed_args.install_path,
                1,
                test_root_dir,
                storage_enum,
                dbtype_enum,
                external_eloqdss_ip_port,
                use_inprocess_eloqdss=False
            )

            # stop after bootstrap
            if eloqdss_instance:
                eloqdss_instance.stop()
                eloqdss_instance.wait_until_crash()


            run_by_dir(single_test_dir)

            # clean storage
            if eloqdss_instance:
                eloqdss_instance.wait_until_crash()
                eloqdss_instance.clean_up()
            storage_engine.clean_up()

        elif parsed_args.group == "multiple":
            if storage_enum in (
                KVStore.EloqDssRocksdbCloudS3,
                KVStore.EloqDssEloqStoreLocal,
                KVStore.EloqDssEloqStoreCloud,
            ):
                # before bootstrap, must start eloqdss-server
                eloqdss_instance = EloqDssInstance(parsed_args.install_path, test_root_dir, storage_enum)
                external_eloqdss_ip_port = "127.0.0.1:9100"
                eloqdss_instance.start()
                eloqdss_instance.wait_connected()

            bootstrap(
                parsed_args.install_path,
                3,
                test_root_dir,
                storage_enum,
                dbtype_enum,
                external_eloqdss_ip_port,
                use_inprocess_eloqdss=False
            )

            # stop after bootstrap
            if eloqdss_instance:
                eloqdss_instance.stop()
                eloqdss_instance.wait_until_crash()

            run_by_dir(multi_test_dir)

            # clean storage
            if eloqdss_instance:
                eloqdss_instance.wait_until_crash()
                eloqdss_instance.clean_up()
            storage_engine.clean_up()

        elif parsed_args.group == "standby":
            if dbtype_enum != DBType.Redis:
                raise RuntimeError("Standby tests are only supported for Redis")
                   
            use_inprocess_eloqdss = True
            external_eloqdss_ip_port = None

            bootstrap(
                parsed_args.install_path,
                3,
                test_root_dir,
                storage_enum,
                dbtype_enum,
                external_eloqdss_ip_port,
                ip_port_list="127.0.0.1:7479",
                use_inprocess_eloqdss=use_inprocess_eloqdss
            )

            # stop after bootstrap
            if eloqdss_instance:
                eloqdss_instance.stop()
                eloqdss_instance.wait_until_crash()

            run_by_dir(standby_test_dir)

            # clean storage
            if eloqdss_instance:
                eloqdss_instance.wait_until_crash()
                eloqdss_instance.clean_up()
            storage_engine.clean_up()

        storage_engine.clean_up()
    except Exception as e:
        logging.error(f"One or more tests failed, cleaning up. {e}")
        logging.error(traceback.format_exc())
        storage_engine.clean_up()
        kill_server(dbtype_enum)
        exit(1)
