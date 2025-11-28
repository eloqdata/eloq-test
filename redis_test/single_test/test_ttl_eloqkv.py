from typing import Optional
from unittest.result import failfast
import redis
import subprocess
import os
import signal
import time
import shutil
import unittest
import functools
import argparse

from redis import client
from datetime import datetime

import builtins

original_print = builtins.print

def print(*args, **kwargs):
    # Get the current timestamp
    timestamp = datetime.now().strftime("[%Y-%m-%d %H:%M:%S.%f]")
    # Call the original print function with the timestamp and original arguments
    original_print(timestamp, *args, **kwargs)

def log_test_case(func):
    @functools.wraps(func)
    def wrapper(*args, **kwargs):
        print(f"***Run test: {func.__name__}***")
        return func(*args, **kwargs)

    return wrapper


def time_sleep(secs):
    print(f"Sleep {secs} seconds")
    time.sleep(secs)


class RedisManager:
    def __init__(
        self,
        exe_path,
        enable_wal="true",
        enable_data_store="true",
        kv_type="rocksdb",
        cass_hosts="127.0.0.1",
        cass_port=9042,
        cass_user="cassandra",
        cass_password="cassandra",
        cass_keyspace="mono_redis",
        cass_bin="/home/mono/workspace/apache-cassandra-4.0.6/bin/",
    ):
        self.exe_path = exe_path
        self.client = redis.StrictRedis(
            host="127.0.0.1", port=6379, decode_responses=True
        )
        self.process = None
        self.enable_wal = enable_wal
        self.enable_data_store = enable_data_store
        self.kv_type = kv_type
        self.cass_hosts = cass_hosts
        self.cass_port = cass_port
        self.cass_user = cass_user
        self.cass_password = cass_password
        self.cass_keyspace = cass_keyspace
        self.cass_bin = cass_bin
        if kv_type == "cassandra":
            self.cass_setup()
        elif kv_type == "rocksdb":
            self.rocksdb_setup()
        else:
            print("Invalid kv store: {self.kv_type}")
            sys.exit(1)
        self.bootstrap_command = self.start_command + ["--bootstrap"]

    def cass_setup(self):
        self.start_command = [
            self.exe_path,
            "--port=6379",
            "--enable_wal=" + self.enable_wal,
            "--enable_data_store=" + self.enable_data_store,
            "--maxclients=8000",
            "--core_number=4",
            "--event_dispatcher_num=1",
            "--checkpointer_interval=10",
            "--cass_hosts=" + self.cass_hosts,
            "--cass_port=" + str(self.cass_port),
            "--cass_user=" + self.cass_user,
            "--cass_password=" + self.cass_password,
            "--cass_keyspace=" + self.cass_keyspace,
        ]

    def rocksdb_setup(self):
        self.start_command = [
            self.exe_path,
            "--port=6379",
            "--enable_wal=" + self.enable_wal,
            "--enable_data_store=" + self.enable_data_store,
            "--maxclients=8000",
            "--core_number=4",
            "--event_dispatcher_num=1",
            "--checkpointer_interval=10",
        ]

    def __del__(self):
        self.client.close()

    def bootstrap_redis(self):
        """Bootstrap redis server"""
        result = subprocess.run(self.bootstrap_command, stdout=subprocess.PIPE)
        if result.returncode == 0:
            print("Redis bootstrap succeed!")
        else:
            print("Redis bootstrap failed!!!")
            print("Error: ", result.stdout.decode("utf-8"))

    def start_redis(self):
        result = self.try_start_redis()
        """Try start redis again"""
        if result == False:
            print("Fail to start redis server, try again!")
            self.kill_redis()
            result = self.try_start_redis()
        return result

    def try_start_redis(self):
        """Start the Redis server."""
        with open("redis_ttl_test_output.log", "w") as f:
            self.process = subprocess.Popen(self.start_command, stdout=f, stderr=f)

        print(f"Redis starting with PID {self.process.pid}")

        # Wait for Redis to be ready
        for _ in range(10):  # Try 30 times
            time.sleep(1)  # Wait a bit before checking
            try:
                if self.client.ping():
                    print("Redis is ready.")
                    time.sleep(5)
                    # Sleep 5 seconds after restart
                    return True
            except redis.ConnectionError:
                print("Waiting for Redis to be ready...")
        return False

    def stop_redis(self):
        """Stop the Redis server."""
        if self.process:
            self.process.terminate()
            try:
                self.process.wait(timeout=20)
                print(
                    f"Redis server with PID {self.process.pid} has been properly terminated"
                )
            except subprocess.TimeoutExpired:
                print(f"Failed to terminate Redis server with PID {self.process.pid}")
                sys.exit(1)
            finally:
                self.process = None

    def kill_redis(self):
        """Kill the Redis server."""
        if self.process:
            self.process.send_signal(signal.SIGKILL)
            # self.process.kill()
            try:
                self.process.wait(timeout=20)
                print(
                    f"Redis server with PID {self.process.pid} has been properly killed"
                )

                host_manager_killed = False
                for _ in range(5):
                    time.sleep(1)
                    result = subprocess.run(
                        ["pgrep", "host_manager"], capture_output=True, text=True
                    )
                    if result.returncode == 0:
                        print("wait for host_manage been killed", result.stdout)
                    else:
                        host_manager_killed = True
                if host_manager_killed == False:
                    print("Failed to kill host manager")
                    sys.exit(1)
            except subprocess.TimeoutExpired:
                print(f"Failed to kill Redis server with PID {self.process.pid}")
                sys.exit(1)
            finally:
                self.process = None

    def clean_redis(self):
        """Clean Redis data directories."""
        self.clean_redis_kv()
        directories = ["./eloq_data"]
        for directory in directories:
            if os.path.exists(directory):
                shutil.rmtree(directory)
                print(f"Removed directory: {directory}")
            else:
                print(f"Directory not found: {directory}")

    def clean_redis_kv(self):
        """Clean Redis data directories."""
        if self.kv_type == "rocksdb":
            directories = ["./eloq_data/rocksdb_data"]
            for directory in directories:
                if os.path.exists(directory):
                    shutil.rmtree(directory)
                    print(f"Removed directory: {directory}")
                else:
                    print(f"Directory not found: {directory}")
        elif self.kv_type == "cassandra":
            result = subprocess.run(
                [
                    self.cass_bin + "/cqlsh",
                    self.cass_hosts,
                    "-p",
                    str(self.cass_port),
                    "-e",
                    "drop keyspace " + self.cass_keyspace,
                ],
                stdout=subprocess.PIPE,
            )
            if result.returncode == 0:
                print("Clean cassandra succeed!")
            else:
                print("Clean cassandra failed!!!")
                print("Error: ", result.stdout.decode("utf-8"))


class RedisClientWrapper:
    def __init__(self):
        self.client = redis.StrictRedis(
            host="127.0.0.1", port=6379, decode_responses=True
        )

    def __del__(self):
        self.client.close()

    def fault_inject(self, fault_name, param):
        self.client.execute_command("fault_inject", fault_name, param)

    """Help functions for expire/ttl/persist"""

    def expire_key(self, key, expiry, nx=False, xx=False, gt=False, lt=False):
        """Set an expiration time on a key."""
        exp = self.client.expire(key, expiry, nx=nx, xx=xx, gt=gt, lt=lt)
        print(
            f"(expire) Set expiration of {expiry} seconds on key {key} nx={nx} xx={xx} gt={gt} lt={lt} result {exp}"
        )
        return exp

    def pexpire_key(self, key, expiry, nx=False, xx=False, gt=False, lt=False):
        """Set an expiration time on a key."""
        exp = self.client.pexpire(key, expiry, nx=nx, xx=xx, gt=gt, lt=lt)
        print(
            f"(pexpire) Set expiration of {expiry} millseconds on key {key} nx={nx} xx={xx} gt={gt} lt={lt} result {exp}"
        )
        return exp

    def ttl_key(self, key):
        """Get the time-to-live of a key."""
        print(f"Get TTL of key {key}")
        ttl = self.client.ttl(key)
        print(f"TTL of key {key} is {ttl}")
        return ttl

    def pttl_key(self, key):
        """Get the time-to-live of a key."""
        print(f"Get PTTL of key {key}")
        ttl = self.client.pttl(key)
        print(f"PTTL of key {key} is {ttl}")
        return ttl

    def persist_key(self, key):
        """Remove the expiration from a key."""
        print(f"Removed expiration from key {key}")
        persist = self.client.persist(key)
        return persist

    """Help functions for string"""

    def set_key_with_expiry(self, key, value, expiry):
        """Set a key with a value and expiration time."""
        print(f"Set key {key} with value {value} for {expiry} seconds(ex)")
        self.client.set(key, value, ex=expiry)

    def set_key_with_pexpiry(self, key, value, expiry):
        """Set a key with a value and expiration time."""
        print(f"Set key {key} with value {value} for {expiry} millseconds(px)")
        self.client.set(key, value, px=expiry)

    def set_key(self, key, value):
        """Set a key with a value."""
        print(f"Set key {key} with value {value}")
        self.client.set(key, value)

    def del_key(self, key):
        print(f"Del key: {key}")
        self.client.delete(key)

    def get_and_check_value(self, key, expected_value):
        """Get a key and check if its value matches the expected value."""
        print(f"Get key: {key}")
        value = self.client.get(key)

        # Handle None explicitly
        if value is None and expected_value is None:
            print(f"Value for key {key} is as expected: {value}")
            return True

        if value == str(expected_value):
            print(f"Value for key {key} is as expected: {value}")
        else:
            print(f"Expected value for key {key}: {expected_value}, but got: {value}")
            return False
        return True

    def check_keys_match(self, expected_keys):
        """Check if the keys in Redis match the expected keys list."""
        print("Scan all keys")
        actual_keys = sorted(self.client.keys("*"))

        expected_keys = sorted(expected_keys)

        if actual_keys == expected_keys:
            print("Keys match exactly.")
            return True
        else:
            print(
                f"Keys do not match. Expected: {expected_keys}, but got: {actual_keys}"
            )
            return False

    def check_set_members(self, set_name, expected_members):
        """Check if the members of a set match the expected members."""
        print(f"Check set members of {set_name}")
        members = self.client.smembers(set_name)

        expected_set = set(expected_members)

        if not members and not expected_set:
            print(f"Members of set {set_name} are as expected: empty set")
            return True

        if members == expected_set:
            print(f"Members of set {set_name} are as expected: {members}")
            return True

        else:
            print(
                f"Expected members of set {set_name}: {expected_set}, but got: {members}"
            )
            return False

    """Help functions for set"""

    def sadd_to_set(self, set_name, *values):
        """Add one or more members to a Redis set."""
        print(f"Added {values} to set {set_name}")
        self.client.sadd(set_name, *values)

    def srem_from_set(self, set_name, *values):
        """Remove one or more members to a Redis set."""
        print(f"Remove {values} from set {set_name}")
        self.client.srem(set_name, *values)

    def smembers_of_set(self, set_name):
        """Get all the members of a Redis set."""
        print(f"Get memebers of set {set_name}")
        members = self.client.smembers(set_name)
        print(f"Members of set {set_name}: {members}")
        return members

    """Help functions for hset"""

    def hset_key(self, hash_name, key, value):
        """Add key/value to hset"""
        print(f"Add key/value {key}: {value} to hash {hash_name}")
        self.client.hset(hash_name, key, value)

    def hset_del(self, hash_name, key):
        """Remove key/value from hset"""
        print(f"Remove key {key} to hash {hash_name}")
        self.client.hdel(hash_name, key)

    def hgetall_key(self, hash_name):
        """Get all key/value from hset"""
        print(f"Get all keys from hash {hash_name}")
        items = self.client.hgetall(hash_name)
        print(f"Get items {items} from hset {hash_name}")
        return items

    def check_hset_members(self, hash_name, expected_items):
        """Verify if a hash contains the given key/value pairs."""
        print(f"Check hset members of {hash_name}")
        actual_items = self.client.hgetall(hash_name)

        if actual_items == expected_items:
            print(f"Hash {hash_name} contains the expected items.")
            return True

        else:
            print(
                f"Hash {hash_name} does not contain the expected items. Expected: {expected_items}, but got: {actual_items}"
            )
            return False

    """Help functions for list"""

    def lpush_list(self, list_name, *values):
        """Push values to the list."""
        print(f"Pushed {values} to list {list_name}")
        self.client.lpush(list_name, *values)

    def lrange_list(self, list_name, start, end):
        """Get range of elements from the list."""
        print(f"Get range of elements from the list {list_name} from {start} to {end}")
        return self.client.lrange(list_name, start, end)

    def lrem_list(self, list_name, count, value):
        """Remove elements from the list."""
        print(f"Removed {value} from list {list_name}")
        self.client.lrem(list_name, count, value)

    def check_list_members(self, list_name, expected_list):
        """Verify if a list contains the given elements."""
        print(f"Verify if the list {list_name} contains the given elements.")
        actual_list = self.client.lrange(list_name, 0, -1)

        if actual_list == expected_list:
            print(f"List {list_name} contains the expected elements.")
            return True
        else:
            print(
                f"List {list_name} does not contain the expected elements. Expected: {expected_list}, but got: {actual_list}"
            )
            return False

    """Help functions for zset"""

    def zadd_zset(self, zset_name, *args):
        """Add members to a sorted set."""
        print(f"Added {args} to zset {zset_name}")
        self.client.zadd(zset_name, *args)

    def zrem_zset(self, zset_name, *members):
        """Remove members from a sorted set."""
        print(f"Removed {members} from zset {zset_name}")
        self.client.zrem(zset_name, *members)

    def zrange_zset(self, zset_name, start, end):
        """Get a range of elements from the sorted set."""
        print(
            f"Get a range of elements from the sorted set {zset_name} from {start} to {end}"
        )
        return self.client.zrange(zset_name, start, end)

    def check_zset_members(self, zset_name, expected_set):
        """Verify if a sorted set contains the given elements."""
        print(f"Verify if sorted set {zset_name} contains the given elements.")
        actual_set = self.client.zrange(zset_name, 0, -1)

        if set(actual_set) == set(expected_set):
            print(f"ZSet {zset_name} contains the expected elements.")
            return True
        else:
            print(
                f"ZSet {zset_name} does not contain the expected elements. Expected: {set(expected_set)}, but got: {actual_set}"
            )
            return False


class BaseTestCase(unittest.TestCase):
    def __init__(
        self,
        methodName: str = "test_setex",
        manager: Optional[RedisManager] = None,
        client: Optional[RedisClientWrapper] = None,
    ):
        super().__init__(methodName)
        if manager == None:
            self.manager = RedisManager(exe_path)
        else:
            self.manager = manager

        if client == None:
            self.c = RedisClientWrapper()
        else:
            self.c = client

    def setUp(self):
        self.manager.bootstrap_redis()
        time.sleep(3)
        result = manager.start_redis()
        if result == False:
            self.manager.kill_redis()
            self.manager.clean_redis()
            result = self.manager.start_redis()
        if result == False:
            print("Fail to start redis server!!!")
            sys.exit(1)

    def tearDown(self):
        self.manager.stop_redis()
        self.manager.clean_redis()


class TestsWithMem(BaseTestCase):
    @log_test_case
    def test_setex(self):
        self.c.set_key_with_expiry("k1", 10, 10)
        self.assertTrue(self.c.get_and_check_value("k1", 10))
        print("Wait for k1 expire")
        time_sleep(11)
        self.assertTrue(self.c.get_and_check_value("k1", None))

    @log_test_case
    def test_add_ex(self):
        self.c.set_key("k3", 13)
        self.assertTrue(self.c.get_and_check_value("k3", 13))
        self.c.set_key_with_expiry("k3", "13", 10)
        self.assertTrue(self.c.get_and_check_value("k3", 13))
        time_sleep(11)
        self.assertTrue(self.c.get_and_check_value("k3", None))

    @log_test_case
    def test_reset_ex(self):
        self.c.set_key_with_expiry("k4", 14, 10)
        self.assertTrue(self.c.get_and_check_value("k4", 14))
        time_sleep(5)
        print("Reset expiry before expire")
        self.c.set_key("k4", 114)
        self.assertTrue(self.c.get_and_check_value("k4", 114))
        time_sleep(6)
        self.assertTrue(self.c.get_and_check_value("k4", 114))

    @log_test_case
    def test_keys_in_mem(self):
        self.c.set_key("k0", 0)
        self.c.set_key_with_expiry("k1", 1, 10)
        self.c.set_key_with_expiry("k2", 2, 10)
        self.c.set_key_with_expiry("k3", 3, 20)
        self.assertTrue(self.c.check_keys_match(["k0", "k1", "k2", "k3"]))
        print("Wait for k1, k2 expire")
        time_sleep(11)
        self.assertTrue(self.c.check_keys_match(["k0", "k3"]))
        print("Wait for k3 expire")
        time_sleep(11)
        self.assertTrue(self.c.check_keys_match(["k0"]))

    @log_test_case
    def test_expire_flag(self):
        self.c.set_key("k0", 0)
        exp = self.c.expire_key("k0", 11, xx=True)
        self.assertTrue(exp == 0)
        exp = self.c.expire_key("k0", 10, nx=True)
        self.assertTrue(exp == 1)
        self.c.set_key_with_expiry("k1", 1, 12)
        exp = self.c.expire_key("k1", 13, nx=True)
        self.assertTrue(exp == 0)
        exp = self.c.expire_key("k1", 14, xx=True)
        self.assertTrue(exp == 1)
        exp = self.c.expire_key("k1", 15, gt=True)
        self.assertTrue(exp == 1)
        exp = self.c.expire_key("k1", 16, lt=True)
        self.assertTrue(exp == 0)

    @log_test_case
    def test_expire_result(self):
        exp = self.c.expire_key("k11", 10)
        self.assertTrue(exp == 0)
        self.c.set_key("k0", 0)
        exp = self.c.expire_key("k0", 10)
        self.assertTrue(exp == 1)
        time_sleep(11)
        exp = self.c.expire_key("k0", 5)
        self.assertTrue(exp == 0)

    @log_test_case
    def test_ttl_result(self):
        self.c.set_key("k0", 0)
        ttl = self.c.ttl_key("k0")
        self.assertTrue(ttl == -1)
        ttl = self.c.ttl_key("k1")
        self.assertTrue(ttl == -2)
        self.c.set_key_with_expiry("k2", 2, 10)
        ttl = self.c.ttl_key("k2")
        self.assertTrue(ttl == 10)

    @log_test_case
    def test_persist_result(self):
        self.c.set_key("k0", 0)
        res = self.c.persist_key("k0")
        self.assertTrue(res == 0)
        self.c.set_key_with_expiry("k1", 1, 10)
        res = self.c.persist_key("k1")
        self.assertTrue(res == 1)

    @log_test_case
    def test_ttl(self):
        self.c.set_key_with_expiry("k0", 0, 10)
        ttl = self.c.ttl_key("k0")
        self.assertTrue(ttl == 10)
        time_sleep(1)
        ttl = self.c.ttl_key("k0")
        self.assertTrue(ttl == 9)
        time_sleep(1)
        ttl = self.c.ttl_key("k0")
        self.assertTrue(ttl == 8)
        time_sleep(1)
        ttl = self.c.ttl_key("k0")
        self.assertTrue(ttl == 7)
        time_sleep(1)
        ttl = self.c.ttl_key("k0")
        self.assertTrue(ttl == 6)
        time_sleep(1)
        ttl = self.c.ttl_key("k0")
        self.assertTrue(ttl == 5)

    @log_test_case
    def test_string_expire(self):
        self.c.set_key("k3", 13)
        self.assertTrue(self.c.get_and_check_value("k3", 13))
        self.c.expire_key("k3", 10),
        time_sleep(5)
        print("Check ttl == 5")
        ttl = self.c.ttl_key("k3")
        self.assertTrue(ttl == 4 or ttl == 5 or ttl == 6)
        time_sleep(6)
        print("Check ttl == -2")
        ttl = self.c.ttl_key("k3")
        self.assertTrue(ttl == -2)
        self.assertTrue(self.c.get_and_check_value("k3", None))
        self.c.set_key("k5", 15)
        self.assertTrue(self.c.get_and_check_value("k5", 15))
        self.c.expire_key("k5", 10)
        time_sleep(5)
        print("Check ttl == 5")
        ttl = self.c.ttl_key("k5")
        self.assertTrue(ttl == 4 or ttl == 5 or ttl == 6)
        self.c.persist_key("k5")
        print("Check ttl == -1")
        ttl = self.c.ttl_key("k5")
        self.assertTrue(ttl == -1)
        time_sleep(6)
        self.assertTrue(self.c.get_and_check_value("k5", 15))

    @log_test_case
    def test_set_expire(self):
        self.c.sadd_to_set("s1", "1", "2", "3", "4", "5")
        self.assertTrue(self.c.check_set_members("s1", ["1", "2", "3", "4", "5"]))
        self.c.expire_key("s1", 10)
        time_sleep(5)
        print("Check ttl == 5")
        ttl = self.c.ttl_key("s1")
        self.assertTrue(ttl == 4 or ttl == 5 or ttl == 6)
        print("Add/remove set member")
        self.c.sadd_to_set("s1", "6")
        self.assertTrue(self.c.check_set_members("s1", ["1", "2", "3", "4", "5", "6"]))
        self.c.srem_from_set("s1", "6")
        print("Check set members before expire")
        self.assertTrue(self.c.check_set_members("s1", ["1", "2", "3", "4", "5"]))
        time_sleep(6)
        print("Check ttl == -2")
        ttl = self.c.ttl_key("s1")
        self.assertTrue(ttl == -2)
        print("Check set members after expire")
        self.assertTrue(self.c.check_set_members("s1", []))
        self.c.sadd_to_set("s1", "0")
        self.assertTrue(self.c.check_set_members("s1", ["0"]))
        print("Try persist without ttl")
        self.c.persist_key("s1")
        ttl = self.c.ttl_key("s1")
        self.assertTrue(ttl == -1)
        self.assertTrue(self.c.check_set_members("s1", ["0"]))
        self.c.expire_key("s1", 10)
        time_sleep(5)
        print("Check set members before expire")
        self.assertTrue(self.c.check_set_members("s1", ["0"]))
        print("Persist s1")
        self.c.persist_key("s1")
        time_sleep(6)
        print("Check set members after expire")
        self.assertTrue(self.c.check_set_members("s1", ["0"]))

    @log_test_case
    def test_hset_expire(self):
        self.c.hset_key("h1", "k1", "v1")
        self.c.hset_key("h1", "k2", "v2")
        self.c.hset_key("h1", "k3", "v3")
        self.assertTrue(
            self.c.check_hset_members("h1", {"k1": "v1", "k2": "v2", "k3": "v3"})
        )
        self.c.expire_key("h1", 10)
        time_sleep(5)
        print("Check ttl == 5")
        ttl = self.c.ttl_key("h1")
        self.assertTrue(ttl == 4 or ttl == 5 or ttl == 6)
        print("Add/remove key/value from hset")
        self.c.hset_key("h1", "k4", "v4")
        self.assertTrue(
            self.c.check_hset_members(
                "h1", {"k1": "v1", "k2": "v2", "k3": "v3", "k4": "v4"}
            )
        )
        self.c.hset_del("h1", "k4")
        print("Check hset members before expire")
        self.assertTrue(
            self.c.check_hset_members("h1", {"k1": "v1", "k2": "v2", "k3": "v3"})
        )
        time_sleep(6)
        print("Check ttl == -2")
        ttl = self.c.ttl_key("s1")
        self.assertTrue(ttl == -2)
        print("Check hset members after expire")
        self.assertTrue(self.c.check_hset_members("h1", {}))
        self.c.hset_key("h1", "k0", "v0")
        self.assertTrue(self.c.check_hset_members("h1", {"k0": "v0"}))
        print("Try persist without ttl")
        self.c.persist_key("h1")
        ttl = self.c.ttl_key("h1")
        self.assertTrue(ttl == -1)
        self.assertTrue(self.c.check_hset_members("h1", {"k0": "v0"}))
        self.c.expire_key("h1", 10)
        time_sleep(5)
        print("Check hset members before expire")
        self.assertTrue(self.c.check_hset_members("h1", {"k0": "v0"}))
        print("Persist h1")
        self.c.persist_key("h1")
        time_sleep(6)
        print("Check hset members after expire")
        self.assertTrue(self.c.check_hset_members("h1", {"k0": "v0"}))
        self.c.del_key("h1")

    @log_test_case
    def test_list_expire(self):
        self.c.lpush_list("l1", "1", "2", "3")
        self.assertTrue(self.c.check_list_members("l1", ["3", "2", "1"]))
        self.c.expire_key("l1", 10)
        time_sleep(5)
        print("Check ttl == 5")
        ttl = self.c.ttl_key("l1")
        self.assertTrue(ttl == 4 or ttl == 5 or ttl == 6)
        print("Add/remove members to list")
        self.c.lpush_list("l1", "4")
        self.assertTrue(self.c.check_list_members("l1", ["4", "3", "2", "1"]))
        self.c.lrem_list("l1", 0, "4")
        print("Check list members before expire")
        self.assertTrue(self.c.check_list_members("l1", ["3", "2", "1"]))
        time_sleep(6)
        print("Check ttl == -2")
        ttl = self.c.ttl_key("l1")
        self.assertTrue(ttl == -2)
        print("Check list members after expire")
        self.assertTrue(self.c.check_list_members("l1", []))
        self.c.lpush_list("l1", "0")
        self.assertTrue(self.c.check_list_members("l1", ["0"]))
        print("Try persist without ttl")
        self.c.persist_key("l1")
        ttl = self.c.ttl_key("l1")
        self.assertTrue(ttl == -1)
        self.assertTrue(self.c.check_list_members("l1", ["0"]))
        self.c.expire_key("l1", 10)
        time_sleep(5)
        print("Check list members before expire")
        self.assertTrue(self.c.check_list_members("l1", ["0"]))
        print("Persist l1")
        self.c.persist_key("l1")
        time_sleep(6)
        print("Check list members after expire")
        self.assertTrue(self.c.check_list_members("l1", ["0"]))

    @log_test_case
    def test_zset_expire(self):
        self.c.zadd_zset("z1", {"a": 1, "b": 2, "c": 3})
        self.assertTrue(self.c.check_zset_members("z1", ["a", "b", "c"]))
        self.c.expire_key("z1", 10)
        time_sleep(5)
        print("Check ttl == 5")
        ttl = self.c.ttl_key("z1")
        self.assertTrue(ttl == 4 or ttl == 5 or ttl == 6)
        print("Add/remove members to zset")
        self.c.zadd_zset("z1", {"d": 4})
        self.assertTrue(self.c.check_zset_members("z1", ["a", "b", "c", "d"]))
        self.c.zrem_zset("z1", "b")
        print("Check zset members before expire")
        self.assertTrue(self.c.check_zset_members("z1", ["a", "c", "d"]))
        time_sleep(6)
        print("Check ttl == -2")
        ttl = self.c.ttl_key("z1")
        self.assertTrue(ttl == -2)
        print("Check zset members after expire")
        self.assertTrue(self.c.check_zset_members("z1", []))
        self.c.zadd_zset("z1", {"e": 5})
        self.assertTrue(self.c.check_zset_members("z1", ["e"]))
        print("Try persist without ttl")
        self.c.persist_key("z1")
        ttl = self.c.ttl_key("z1")
        self.assertTrue(ttl == -1)
        self.assertTrue(self.c.check_zset_members("z1", ["e"]))
        self.c.expire_key("z1", 10)
        time_sleep(5)
        print("Check zset members before expire")
        self.assertTrue(self.c.check_zset_members("z1", ["e"]))
        print("Persist z1")
        self.c.persist_key("z1")
        time_sleep(6)
        print("Check zset members after expire")
        self.assertTrue(self.c.check_zset_members("z1", ["e"]))

    @log_test_case
    def test_pexpire_pttl(self):
        print(
            "PEXPIRE and PTTL tests are severely affected by the execution time of the time.sleep() API, we have to relax the criteria of data validation"
        )
        print("PTTL on non-exist key")
        pttl = self.c.pttl_key("k0")
        self.assertTrue(pttl == -2)
        print("PEXPIRE on exist key")
        self.c.set_key("k1", 1)
        self.assertTrue(self.c.get_and_check_value("k1", 1))
        pttl = self.c.pttl_key("k1")
        self.assertTrue(pttl == -1)
        self.c.pexpire_key("k1", 5100)
        time_sleep(1)
        pttl = self.c.pttl_key("k1")
        self.assertTrue(3900 < pttl <= 4200)
        ttl = self.c.ttl_key("k1")
        self.assertTrue(ttl == 4)
        time_sleep(5)
        pttl = self.c.pttl_key("k1")
        self.assertTrue(pttl == -2)
        self.assertTrue(self.c.get_and_check_value("k1", None))
        print("EXPIRE on exist key")
        self.c.set_key("k2", 2)
        self.c.expire_key("k2", 5)
        pttl = self.c.pttl_key("k2")
        self.assertTrue(4800 < pttl <= 5000)
        ttl = self.c.ttl_key("k2")
        self.assertTrue(ttl == 5)
        time_sleep(2)
        pttl = self.c.pttl_key("k2")
        self.assertTrue(2800 < pttl <= 3300)
        ttl = self.c.ttl_key("k2")
        self.assertTrue(ttl == 3 or ttl == 2)
        time_sleep(4)
        pttl = self.c.pttl_key("k2")
        self.assertTrue(pttl == -2)
        self.assertTrue(self.c.get_and_check_value("k2", None))
        print("SET key with PX")
        self.c.set_key_with_pexpiry("k3", 3, 5100)
        self.assertTrue(self.c.get_and_check_value("k3", 3))
        pttl = self.c.pttl_key("k3")
        time_sleep(1)
        pttl = self.c.pttl_key("k3")
        self.assertTrue(3800 < pttl <= 4300)
        ttl = self.c.ttl_key("k3")
        self.assertTrue(ttl == 4)
        time_sleep(5)
        pttl = self.c.pttl_key("k3")
        self.assertTrue(pttl == -2)
        self.assertTrue(self.c.get_and_check_value("k3", None))


class TestsWithLog(BaseTestCase):
    @log_test_case
    def test_setex_restart(self):
        self.c.set_key_with_expiry("k2", "12", 25)
        self.assertTrue(self.c.get_and_check_value("k2", 12))
        print("Restart redis")
        self.manager.stop_redis()
        self.manager.start_redis()
        print("Check kv/log before expire")
        self.assertTrue(self.c.get_and_check_value("k2", 12))
        print("Restart redis again")
        self.manager.stop_redis()
        self.manager.start_redis()
        print("Check kv/log after expire")
        time_sleep(25)
        self.assertTrue(self.c.get_and_check_value("k2", None))

    @log_test_case
    def test_log_replay_for_set_key_ttl(self):
        print("Stop ckpt")
        self.c.fault_inject("checkpointer_skip_ckpt", "-1")
        self.c.set_key_with_expiry("k1", 1, 30)
        self.assertTrue(self.c.get_and_check_value("k1", 1))
        print("Restart redis")
        self.manager.kill_redis()
        self.manager.start_redis()
        print("Check k1 recover from log before expire")
        self.assertTrue(self.c.get_and_check_value("k1", 1))
        time_sleep(30)
        print("Check k1 recover from log after expire")
        self.assertTrue(self.c.get_and_check_value("k1", None))

    @log_test_case
    def test_log_replay_for_set_expire(self):
        self.c.sadd_to_set("s1", "1", "2", "3", "4", "5")
        self.assertTrue(self.c.check_set_members("s1", ["1", "2", "3", "4", "5"]))
        print("Wait for ckpt")
        time_sleep(15)
        print("Stop ckpt")
        self.c.fault_inject("checkpointer_skip_ckpt", "-1")
        self.c.expire_key("s1", 30)
        ttl = self.c.ttl_key("s1")
        self.assertTrue(ttl == 30 or ttl == 29)
        print("Restart redis")
        self.manager.kill_redis()
        self.manager.start_redis()
        ttl = self.c.ttl_key("s1")
        print("Check ttl before expire")
        self.assertTrue(ttl > 0)
        self.assertTrue(self.c.check_set_members("s1", ["1", "2", "3", "4", "5"]))
        time_sleep(30)
        print("Check value after expire")
        self.assertTrue(self.c.check_set_members("s1", []))

    @log_test_case
    def test_log_replay_for_hset_expire(self):
        self.c.hset_key("h1", "k1", "v1")
        self.c.hset_key("h1", "k2", "v2")
        self.c.hset_key("h1", "k3", "v3")
        self.assertTrue(
            self.c.check_hset_members("h1", {"k1": "v1", "k2": "v2", "k3": "v3"})
        )
        print("Wait for ckpt")
        time_sleep(15)
        print("Stop ckpt")
        self.c.fault_inject("checkpointer_skip_ckpt", "-1")
        self.c.expire_key("h1", 30)
        ttl = self.c.ttl_key("h1")
        self.assertTrue(ttl == 30 or ttl == 29)
        print("Restart redis")
        self.manager.kill_redis()
        self.manager.start_redis()
        ttl = self.c.ttl_key("h1")
        print("Check ttl before expire")
        self.assertTrue(ttl > 0)
        self.assertTrue(
            self.c.check_hset_members("h1", {"k1": "v1", "k2": "v2", "k3": "v3"})
        )
        time_sleep(30)
        print("Check value after expire")
        self.assertTrue(self.c.check_hset_members("h1", {}))

    @log_test_case
    def test_log_replay_for_list_expire(self):
        self.c.lpush_list("l1", "1", "2", "3")
        self.assertTrue(self.c.check_list_members("l1", ["3", "2", "1"]))
        print("Wait for ckpt")
        time_sleep(15)
        print("Stop ckpt")
        self.c.fault_inject("checkpointer_skip_ckpt", "-1")
        self.c.expire_key("l1", 30)
        ttl = self.c.ttl_key("l1")
        self.assertTrue(ttl == 30 or ttl == 29)
        print("Restart redis")
        self.manager.kill_redis()
        self.manager.start_redis()
        print("Check ttl before expire")
        ttl = self.c.ttl_key("l1")
        self.assertTrue(ttl > 0)
        self.assertTrue(self.c.check_list_members("l1", ["3", "2", "1"]))
        time_sleep(30)
        print("Check value after expire")
        self.assertTrue(self.c.check_list_members("l1", []))

    @log_test_case
    def test_log_replay_for_zset_expire(self):
        self.c.zadd_zset("z1", {"a": 1, "b": 2, "c": 3})
        self.assertTrue(self.c.check_zset_members("z1", ["a", "b", "c"]))
        print("Wait for ckpt")
        time_sleep(15)
        print("Stop ckpt")
        self.c.fault_inject("checkpointer_skip_ckpt", "-1")
        self.c.expire_key("z1", 30)
        ttl = self.c.ttl_key("z1")
        self.assertTrue(ttl == 30 or ttl == 29)
        print("Restart redis")
        self.manager.kill_redis()
        self.manager.start_redis()
        print("Check ttl before expire")
        ttl = self.c.ttl_key("z1")
        self.assertTrue(ttl > 0)
        self.assertTrue(self.c.check_zset_members("z1", ["a", "b", "c"]))
        time_sleep(30)
        print("Check value after expire")
        self.assertTrue(self.c.check_zset_members("z1", []))

    @log_test_case
    def test_reset_string_ttl_by_persist(self):
        """Test set_key then expire and persist"""
        self.c.set_key("k1", 1)
        self.assertTrue(self.c.get_and_check_value("k1", 1))
        print("Expire k1 30")
        self.c.expire_key("k1", 30)
        ttl = self.c.ttl_key("k1")
        self.assertTrue(ttl == 30 or ttl == 29)
        print("Wait for ckpt")
        time_sleep(15)
        ttl = self.c.ttl_key("k1")
        self.assertTrue(ttl == 15 or ttl == 14)
        print("Stop ckpt")
        self.c.fault_inject("checkpointer_skip_ckpt", "-1")
        print("Persist k1")
        self.c.persist_key("k1")
        ttl = self.c.ttl_key("k1")
        self.assertTrue(ttl == -1)
        self.assertTrue(self.c.get_and_check_value("k1", 1))
        print("Restart redis and clear kv")
        self.manager.kill_redis()
        self.manager.clean_redis_kv()
        self.manager.bootstrap_redis()
        self.manager.start_redis()
        print("Check ttl")
        ttl = self.c.ttl_key("k1")
        self.assertTrue(ttl == -1)
        self.assertTrue(self.c.get_and_check_value("k1", 1))
        self.manager.stop_redis()
        self.manager.clean_redis()
        self.manager.bootstrap_redis()
        self.manager.start_redis()

        """Test set_key_with_expire then persist"""
        print("set k2 2 with expiry of 30")
        self.c.set_key_with_expiry("k2", 2, 30)
        ttl = self.c.ttl_key("k2")
        self.assertTrue(ttl == 30 or ttl == 29)
        time_sleep(15)
        ttl = self.c.ttl_key("k2")
        self.assertTrue(ttl == 15 or ttl == 14)
        print("Stop ckpt")
        self.c.fault_inject("checkpointer_skip_ckpt", "-1")
        print("Reset k2 ttl with persist")
        self.c.persist_key("k2")
        ttl = self.c.ttl_key("k2")
        self.assertTrue(ttl == -1)
        self.assertTrue(self.c.get_and_check_value("k2", 2))
        print("Restart redis and clear kv")
        self.manager.kill_redis()
        self.manager.clean_redis_kv()
        self.manager.bootstrap_redis()
        self.manager.start_redis()
        print("Check ttl")
        ttl = self.c.ttl_key("k2")
        self.assertTrue(ttl == -1)
        self.assertTrue(self.c.get_and_check_value("k2", 2))

    @log_test_case
    def test_reset_set_ttl_by_persist(self):
        """Test set"""
        self.c.sadd_to_set("s1", "1", "2", "3", "4", "5")
        self.assertTrue(self.c.check_set_members("s1", ["1", "2", "3", "4", "5"]))
        print("Expire s1 30")
        self.c.expire_key("s1", 30)
        ttl = self.c.ttl_key("s1")
        self.assertTrue(ttl == 30 or ttl == 29)
        print("Wait for ckpt")
        time_sleep(15)
        ttl = self.c.ttl_key("s1")
        self.assertTrue(ttl == 15 or ttl == 14)
        print("Stop ckpt")
        self.c.fault_inject("checkpointer_skip_ckpt", "-1")
        print("Persist s1")
        self.c.persist_key("s1")
        ttl = self.c.ttl_key("s1")
        self.assertTrue(ttl == -1)
        self.assertTrue(self.c.check_set_members("s1", ["1", "2", "3", "4", "5"]))
        print("Restart redis and clear kv")
        self.manager.kill_redis()
        self.manager.clean_redis_kv()
        self.manager.bootstrap_redis()
        self.manager.start_redis()
        print("Check ttl")
        ttl = self.c.ttl_key("s1")
        self.assertTrue(ttl == -1)
        self.assertTrue(self.c.check_set_members("s1", ["1", "2", "3", "4", "5"]))

    @log_test_case
    def test_reset_hset_ttl_by_persist(self):
        """Test hset"""
        self.c.hset_key("h1", "k1", "v1")
        self.c.hset_key("h1", "k2", "v2")
        self.c.hset_key("h1", "k3", "v3")
        self.assertTrue(
            self.c.check_hset_members("h1", {"k1": "v1", "k2": "v2", "k3": "v3"})
        )
        print("Expire h1 30")
        self.c.expire_key("h1", 30)
        ttl = self.c.ttl_key("h1")
        self.assertTrue(ttl == 30 or ttl == 29)
        print("Wait for ckpt")
        time_sleep(15)
        ttl = self.c.ttl_key("h1")
        self.assertTrue(ttl == 15 or ttl == 14)
        print("Stop ckpt")
        self.c.fault_inject("checkpointer_skip_ckpt", "-1")
        print("Persist h1")
        self.c.persist_key("h1")
        ttl = self.c.ttl_key("h1")
        self.assertTrue(ttl == -1)
        self.assertTrue(
            self.c.check_hset_members("h1", {"k1": "v1", "k2": "v2", "k3": "v3"})
        )
        print("Restart redis and clear kv")
        self.manager.kill_redis()
        self.manager.clean_redis_kv()
        self.manager.bootstrap_redis()
        self.manager.start_redis()
        print("Check ttl")
        ttl = self.c.ttl_key("h1")
        self.assertTrue(ttl == -1)
        self.assertTrue(
            self.c.check_hset_members("h1", {"k1": "v1", "k2": "v2", "k3": "v3"})
        )

    @log_test_case
    def test_reset_list_ttl_by_persist(self):
        """Test list"""
        self.c.lpush_list("l1", "1", "2", "3")
        self.assertTrue(self.c.check_list_members("l1", ["3", "2", "1"]))
        print("Expire l1 30")
        self.c.expire_key("l1", 30)
        ttl = self.c.ttl_key("l1")
        self.assertTrue(ttl == 30 or ttl == 29)
        print("Wait for ckpt")
        time_sleep(15)
        ttl = self.c.ttl_key("l1")
        self.assertTrue(ttl == 15 or ttl == 14)
        print("Stop ckpt")
        self.c.fault_inject("checkpointer_skip_ckpt", "-1")
        print("Persist l1")
        self.c.persist_key("l1")
        ttl = self.c.ttl_key("l1")
        self.assertTrue(ttl == -1)
        self.assertTrue(self.c.check_list_members("l1", ["3", "2", "1"]))
        print("Restart redis and clear kv")
        self.manager.kill_redis()
        self.manager.clean_redis_kv()
        self.manager.bootstrap_redis()
        self.manager.start_redis()
        print("Check ttl")
        ttl = self.c.ttl_key("l1")
        self.assertTrue(ttl == -1)
        self.assertTrue(self.c.check_list_members("l1", ["3", "2", "1"]))

    @log_test_case
    def test_reset_zset_ttl_by_persist(self):
        """Test zset"""
        self.c.zadd_zset("z1", {"a": 1, "b": 2, "c": 3})
        self.assertTrue(self.c.check_zset_members("z1", ["a", "b", "c"]))
        print("Expire z1 30")
        self.c.expire_key("z1", 30)
        ttl = self.c.ttl_key("z1")
        self.assertTrue(ttl == 30 or ttl == 29)
        print("Wait for ckpt")
        time_sleep(15)
        ttl = self.c.ttl_key("z1")
        self.assertTrue(ttl == 15 or ttl == 14)
        print("Stop ckpt")
        self.c.fault_inject("checkpointer_skip_ckpt", "-1")
        print("Persist z1")
        self.c.persist_key("z1")
        ttl = self.c.ttl_key("z1")
        self.assertTrue(ttl == -1)
        self.assertTrue(self.c.check_zset_members("z1", ["a", "b", "c"]))
        print("Restart redis and clear kv")
        self.manager.kill_redis()
        self.manager.clean_redis_kv()
        self.manager.bootstrap_redis()
        self.manager.start_redis()
        print("Check ttl")
        ttl = self.c.ttl_key("z1")
        self.assertTrue(ttl == -1)
        self.assertTrue(self.c.check_zset_members("z1", ["a", "b", "c"]))

    @log_test_case
    def test_reset_set_ttl_by_expire(self):
        self.c.sadd_to_set("s1", "1", "2", "3", "4", "5")
        self.assertTrue(self.c.check_set_members("s1", ["1", "2", "3", "4", "5"]))
        print("Expire s1 30")
        self.c.expire_key("s1", 30)
        ttl = self.c.ttl_key("s1")
        self.assertTrue(ttl == 30 or ttl == 29)
        print("Wait for ckpt")
        time_sleep(15)
        ttl = self.c.ttl_key("s1")
        self.assertTrue(ttl == 15 or ttl == 14)
        print("Stop ckpt")
        self.c.fault_inject("checkpointer_skip_ckpt", "-1")
        print("Reset s1 ttl by expire")
        self.c.expire_key("s1", 30)
        ttl = self.c.ttl_key("s1")
        self.assertTrue(ttl == 30 or ttl == 29)
        self.assertTrue(self.c.check_set_members("s1", ["1", "2", "3", "4", "5"]))
        print("Restart redis and clear kv")
        self.manager.kill_redis()
        self.manager.clean_redis_kv()
        self.manager.bootstrap_redis()
        self.manager.start_redis()
        print("Check s1 ttl before expire")
        ttl = self.c.ttl_key("s1")
        self.assertTrue(ttl > 0)
        self.assertTrue(self.c.check_set_members("s1", ["1", "2", "3", "4", "5"]))
        time_sleep(30)
        print("Check s1 ttl after expire")
        ttl = self.c.ttl_key("s1")
        self.assertTrue(ttl == -2)
        self.assertTrue(self.c.check_set_members("s1", []))

    @log_test_case
    def test_reset_hset_ttl_by_expire(self):
        self.c.hset_key("h1", "k1", "v1")
        self.c.hset_key("h1", "k2", "v2")
        self.c.hset_key("h1", "k3", "v3")
        self.assertTrue(
            self.c.check_hset_members("h1", {"k1": "v1", "k2": "v2", "k3": "v3"})
        )
        print("Expire h1 30")
        self.c.expire_key("h1", 30)
        ttl = self.c.ttl_key("h1")
        self.assertTrue(ttl == 30 or ttl == 29)
        print("Wait for ckpt")
        time_sleep(15)
        ttl = self.c.ttl_key("h1")
        self.assertTrue(ttl == 15 or ttl == 14)
        print("Stop ckpt")
        self.c.fault_inject("checkpointer_skip_ckpt", "-1")
        print("Reset h1 ttl by expire")
        self.c.expire_key("h1", 30)
        ttl = self.c.ttl_key("h1")
        self.assertTrue(ttl == 30 or ttl == 29)
        self.assertTrue(
            self.c.check_hset_members("h1", {"k1": "v1", "k2": "v2", "k3": "v3"})
        )
        print("Restart redis and clear kv")
        self.manager.kill_redis()
        self.manager.clean_redis_kv()
        self.manager.bootstrap_redis()
        self.manager.start_redis()
        print("Check h1 ttl before expire")
        ttl = self.c.ttl_key("h1")
        self.assertTrue(ttl > 0)
        self.assertTrue(
            self.c.check_hset_members("h1", {"k1": "v1", "k2": "v2", "k3": "v3"})
        )
        time_sleep(30)
        print("Check h1 ttl after expire")
        ttl = self.c.ttl_key("h1")
        self.assertTrue(ttl == -2)
        self.assertTrue(self.c.check_hset_members("h1", {}))

    @log_test_case
    def test_reset_list_ttl_by_expire(self):
        self.c.lpush_list("l1", "1", "2", "3")
        self.assertTrue(self.c.check_list_members("l1", ["3", "2", "1"]))
        print("Expire l1 30")
        self.c.expire_key("l1", 30)
        ttl = self.c.ttl_key("l1")
        self.assertTrue(ttl == 30 or ttl == 29)
        print("Wait for ckpt")
        time_sleep(15)
        ttl = self.c.ttl_key("l1")
        self.assertTrue(ttl == 15 or ttl == 14)
        print("Stop ckpt")
        self.c.fault_inject("checkpointer_skip_ckpt", "-1")
        print("Reset l1 ttl by expire")
        self.c.expire_key("l1", 30)
        ttl = self.c.ttl_key("l1")
        self.assertTrue(ttl == 30 or ttl == 29)
        self.assertTrue(self.c.check_list_members("l1", ["3", "2", "1"]))
        print("Restart redis and clear kv")
        self.manager.kill_redis()
        self.manager.clean_redis_kv()
        self.manager.bootstrap_redis()
        self.manager.start_redis()
        print("Check l1 ttl before expire")
        ttl = self.c.ttl_key("l1")
        self.assertTrue(ttl > 0)
        self.assertTrue(self.c.check_list_members("l1", ["3", "2", "1"]))
        time_sleep(30)
        print("Check l1 ttl after expire")
        ttl = self.c.ttl_key("l1")
        self.assertTrue(ttl == -2)
        self.assertTrue(self.c.check_list_members("l1", []))

    @log_test_case
    def test_reset_zset_ttl_by_expire(self):
        self.c.zadd_zset("z1", {"a": 1, "b": 2, "c": 3})
        self.assertTrue(self.c.check_zset_members("z1", ["a", "b", "c"]))
        print("Expire z1 30")
        self.c.expire_key("z1", 30)
        ttl = self.c.ttl_key("z1")
        self.assertTrue(ttl == 30 or ttl == 29)
        print("Wait for ckpt")
        time_sleep(15)
        ttl = self.c.ttl_key("z1")
        self.assertTrue(ttl == 15 or ttl == 14)
        print("Stop ckpt")
        self.c.fault_inject("checkpointer_skip_ckpt", "-1")
        print("Reset z1 ttl by expire")
        self.c.expire_key("z1", 30)
        ttl = self.c.ttl_key("z1")
        self.assertTrue(ttl == 30 or ttl == 29)
        self.assertTrue(self.c.check_zset_members("z1", ["a", "b", "c"]))
        print("Restart redis and clear kv")
        self.manager.kill_redis()
        self.manager.clean_redis_kv()
        self.manager.bootstrap_redis()
        self.manager.start_redis()
        print("Check z1 ttl before expire")
        ttl = self.c.ttl_key("z1")
        self.assertTrue(ttl > 0)
        self.assertTrue(self.c.check_zset_members("z1", ["a", "b", "c"]))
        time_sleep(30)
        print("Check z1 ttl after expire")
        ttl = self.c.ttl_key("z1")
        self.assertTrue(ttl == -2)
        self.assertTrue(self.c.check_zset_members("z1", []))

    @log_test_case
    def test_reset_string_ttl_by_expire(self):
        """Test set_key then expire and expire again"""
        self.c.set_key("k1", 1)
        self.assertTrue(self.c.get_and_check_value("k1", 1))
        print("Expire k1 30")
        self.c.expire_key("k1", 30)
        ttl = self.c.ttl_key("k1")
        self.assertTrue(ttl == 30 or ttl == 29)
        print("Wait for ckpt")
        time_sleep(15)
        ttl = self.c.ttl_key("k1")
        self.assertTrue(ttl == 15 or ttl == 14)
        print("Stop ckpt")
        self.c.fault_inject("checkpointer_skip_ckpt", "-1")
        print("Expire k1")
        self.c.expire_key("k1", 30)
        ttl = self.c.ttl_key("k1")
        self.assertTrue(ttl == 30 or ttl == 29)
        self.assertTrue(self.c.get_and_check_value("k1", 1))
        print("Restart redis and clear kv")
        self.manager.kill_redis()
        self.manager.clean_redis_kv()
        self.manager.bootstrap_redis()
        self.manager.start_redis()
        print("Check ttl before expire")
        ttl = self.c.ttl_key("k1")
        self.assertTrue(ttl > 0)
        self.assertTrue(self.c.get_and_check_value("k1", 1))
        time_sleep(30)
        print("Check ttl after expire")
        ttl = self.c.ttl_key("k1")
        self.assertTrue(ttl == -2)
        self.assertTrue(self.c.get_and_check_value("k1", None))
        self.manager.stop_redis()
        self.manager.clean_redis()
        self.manager.bootstrap_redis()
        self.manager.start_redis()

        """Test set_key_with_expire then expire"""
        print("set k2 2 with expiry of 30")
        self.c.set_key_with_expiry("k2", 2, 30)
        ttl = self.c.ttl_key("k2")
        self.assertTrue(ttl == 30 or ttl == 29)
        time_sleep(15)
        ttl = self.c.ttl_key("k2")
        self.assertTrue(ttl == 15 or ttl == 14)
        print("Stop ckpt")
        self.c.fault_inject("checkpointer_skip_ckpt", "-1")
        print("Reset k2 ttl with expire")
        self.c.expire_key("k2", 30)
        ttl = self.c.ttl_key("k2")
        self.assertTrue(ttl == 30 or ttl == 29)
        self.assertTrue(self.c.get_and_check_value("k2", 2))
        print("Restart redis and clear kv")
        self.manager.kill_redis()
        self.manager.clean_redis_kv()
        self.manager.bootstrap_redis()
        self.manager.start_redis()
        print("Check ttl before expire")
        ttl = self.c.ttl_key("k2")
        self.assertTrue(ttl > 0)
        self.assertTrue(self.c.get_and_check_value("k2", 2))
        time_sleep(30)
        print("Check ttl after expire")
        ttl = self.c.ttl_key("k2")
        self.assertTrue(ttl == -2)
        self.assertTrue(self.c.get_and_check_value("k2", None))
        self.manager.stop_redis()
        self.manager.clean_redis()
        self.manager.bootstrap_redis()
        self.manager.start_redis()

        """Test expire then set_key_with_expire"""
        self.c.set_key("k3", 3)
        self.assertTrue(self.c.get_and_check_value("k3", 3))
        print("Expire k3 30")
        self.c.expire_key("k3", 30)
        ttl = self.c.ttl_key("k3")
        self.assertTrue(ttl == 30 or ttl == 29)
        print("Wait for ckpt")
        time_sleep(15)
        ttl = self.c.ttl_key("k3")
        self.assertTrue(ttl == 15 or ttl == 14)
        self.c.fault_inject("checkpointer_skip_ckpt", "-1")
        print("Reset k3 ttl with expire")
        self.c.set_key_with_expiry("k3", 6, 30)
        ttl = self.c.ttl_key("k3")
        self.assertTrue(ttl == 30 or ttl == 29)
        self.assertTrue(self.c.get_and_check_value("k3", 6))
        print("Restart redis and clear kv")
        self.manager.kill_redis()
        self.manager.clean_redis_kv()
        self.manager.bootstrap_redis()
        self.manager.start_redis()
        print("Check ttl before expire")
        ttl = self.c.ttl_key("k3")
        self.assertTrue(ttl > 0)
        self.assertTrue(self.c.get_and_check_value("k3", 6))
        time_sleep(30)
        print("Check ttl after expire")
        ttl = self.c.ttl_key("k3")
        self.assertTrue(ttl == -2)
        self.assertTrue(self.c.get_and_check_value("k3", None))


class TestsWithKV(BaseTestCase):
    @log_test_case
    def test_set_in_kv(self):
        """Test set TTL recovery and expiration in KV storage"""
        # Create a set with TTL
        self.c.sadd_to_set("s1", "1", "2", "3", "4", "5")
        self.c.expire_key("s1", 39)
        now = datetime.now()
        print("Wait for ckpt")
        time_sleep(15)
        print("Restart redis")
        self.manager.stop_redis()
        self.manager.start_redis()
        # stop ckpt to prevent key/value changed in KV for testing expire in KV
        self.c.fault_inject("checkpointer_skip_ckpt", "-1")
        print("Check set recovered from KV before expire")
        self.assertTrue(self.c.check_set_members("s1", ["1", "2", "3", "4", "5"]))
        ttl = self.c.ttl_key("s1")
        self.assertTrue(ttl > 0, f"TTL should be greater than 0, got {ttl}")
        # Wait for expiration
        then = datetime.now()
        diff = (then - now).total_seconds()
        if diff < 39:
            time_sleep(39 - diff + 1)
        print("Check set after expire")
        self.assertTrue(self.c.check_set_members("s1", []))
        ttl = self.c.ttl_key("s1")
        self.assertTrue(ttl == -2, f"TTL should be -2 for expired key, got {ttl}")
        # Verify the expired key is not persisted in KV
        print("Restart redis to verify expired key is not in KV")
        self.manager.stop_redis()
        self.manager.start_redis()
        self.assertTrue(self.c.check_set_members("s1", []))
        ttl = self.c.ttl_key("s1")
        self.assertTrue(ttl == -2, f"TTL should be -2 for expired key, got {ttl}")

    @log_test_case
    def test_hset_in_kv(self):
        """Test hset TTL recovery and expiration in KV storage"""
        # Create a hash with TTL
        self.c.hset_key("h1", "k1", "v1")
        self.c.hset_key("h1", "k2", "v2")
        self.c.hset_key("h1", "k3", "v3")
        self.c.expire_key("h1", 39)
        now = datetime.now()
        print("Wait for ckpt")
        time_sleep(15)
        print("Restart redis")
        self.manager.stop_redis()
        self.manager.start_redis()
        # stop ckpt to prevent key/value changed in KV for testing expire in KV
        self.c.fault_inject("checkpointer_skip_ckpt", "-1")
        print("Check hash recovered from KV before expire")
        self.assertTrue(self.c.check_hset_members("h1", {"k1": "v1", "k2": "v2", "k3": "v3"}))
        ttl = self.c.ttl_key("h1")
        self.assertTrue(ttl > 0, f"TTL should be greater than 0, got {ttl}")
        # Wait for expiration
        then = datetime.now()
        diff = (then - now).total_seconds()
        if diff < 39:
            time_sleep(39 - diff + 1)
        print("Check hash after expire")
        self.assertTrue(self.c.check_hset_members("h1", {}))
        ttl = self.c.ttl_key("h1")
        self.assertTrue(ttl == -2, f"TTL should be -2 for expired key, got {ttl}")
        # Verify the expired key is not persisted in KV
        print("Restart redis to verify expired key is not in KV")
        self.manager.stop_redis()
        self.manager.start_redis()
        self.assertTrue(self.c.check_hset_members("h1", {}))
        ttl = self.c.ttl_key("h1")
        self.assertTrue(ttl == -2, f"TTL should be -2 for expired key, got {ttl}")

    @log_test_case
    def test_list_in_kv(self):
        """Test list TTL recovery and expiration in KV storage"""
        # Create a list with TTL
        self.c.lpush_list("l1", "1", "2", "3")
        self.c.expire_key("l1", 39)
        now = datetime.now()
        print("Wait for ckpt")
        time_sleep(15)
        print("Restart redis")
        self.manager.stop_redis()
        self.manager.start_redis()
        # stop ckpt to prevent key/value changed in KV for testing expire in KV
        self.c.fault_inject("checkpointer_skip_ckpt", "-1")
        print("Check list recovered from KV before expire")
        self.assertTrue(self.c.check_list_members("l1", ["3", "2", "1"]))
        ttl = self.c.ttl_key("l1")
        self.assertTrue(ttl > 0, f"TTL should be greater than 0, got {ttl}")
        # Wait for expiration
        then = datetime.now()
        diff = (then - now).total_seconds()
        if diff < 39:
            time_sleep(39 - diff + 1)
        print("Check list after expire")
        self.assertTrue(self.c.check_list_members("l1", []))
        ttl = self.c.ttl_key("l1")
        self.assertTrue(ttl == -2, f"TTL should be -2 for expired key, got {ttl}")
        # Verify the expired key is not persisted in KV
        print("Restart redis to verify expired key is not in KV")
        self.manager.stop_redis()
        self.manager.start_redis()
        self.assertTrue(self.c.check_list_members("l1", []))
        ttl = self.c.ttl_key("l1")
        self.assertTrue(ttl == -2, f"TTL should be -2 for expired key, got {ttl}")

    @log_test_case
    def test_zset_in_kv(self):
        """Test zset TTL recovery and expiration in KV storage"""
        # Create a sorted set with TTL
        self.c.zadd_zset("z1", {"a": 1, "b": 2, "c": 3})
        self.c.expire_key("z1", 39)
        now = datetime.now()
        print("Wait for ckpt")
        time_sleep(15)
        print("Restart redis")
        self.manager.stop_redis()
        self.manager.start_redis()
        # stop ckpt to prevent key/value changed in KV for testing expire in KV
        self.c.fault_inject("checkpointer_skip_ckpt", "-1")
        print("Check zset recovered from KV before expire")
        self.assertTrue(self.c.check_zset_members("z1", ["a", "b", "c"]))
        ttl = self.c.ttl_key("z1")
        self.assertTrue(ttl > 0, f"TTL should be greater than 0, got {ttl}")
        # Wait for expiration
        then = datetime.now()
        diff = (then - now).total_seconds()
        if diff < 39:
            time_sleep(39 - diff + 1)
        print("Check zset after expire")
        self.assertTrue(self.c.check_zset_members("z1", []))
        ttl = self.c.ttl_key("z1")
        self.assertTrue(ttl == -2, f"TTL should be -2 for expired key, got {ttl}")
        # Verify the expired key is not persisted in KV
        print("Restart redis to verify expired key is not in KV")
        self.manager.stop_redis()
        self.manager.start_redis()
        self.assertTrue(self.c.check_zset_members("z1", []))
        ttl = self.c.ttl_key("z1")
        self.assertTrue(ttl == -2, f"TTL should be -2 for expired key, got {ttl}")

    @log_test_case
    def test_keys_in_kv(self):
        self.c.set_key("k0", 0)
        self.c.set_key_with_expiry("k1", 1, 39)
        self.c.set_key_with_expiry("k2", 2, 39)
        self.c.set_key_with_expiry("k3", 3, 59)
        now = datetime.now()
        print("Wait for ckpt")
        time_sleep(15)
        print("Check keys before expire")
        self.assertTrue(self.c.check_keys_match(["k0", "k1", "k2", "k3"]))
        print("Restart redis")
        self.manager.stop_redis()
        self.manager.start_redis()
        print("Check keys before expire from kv")
        self.assertTrue(self.c.check_keys_match(["k0", "k1", "k2", "k3"]))
        # start_redis takes 5+ seconds
        print("Wait for k1, k2 expire")
        then = datetime.now()
        diff = (then - now).total_seconds()
        if diff < 39:
            time_sleep(39 - diff + 1)
        then = datetime.now()
        diff = (then - now).total_seconds()
        if 39 < diff < 59:
            self.assertTrue(self.c.check_keys_match(["k0", "k3"]))
        then = datetime.now()
        diff = (then - now).total_seconds()
        if diff < 60:
            print("Wait for k3 expire")
            time_sleep(60 - diff + 1)
        self.assertTrue(self.c.check_keys_match(["k0"]))


def TestsWithMemSuite(manager, client):
    suite = unittest.TestSuite()
    loader = unittest.TestLoader()
    tests_with_mem = loader.getTestCaseNames(TestsWithMem)
    for test_name in tests_with_mem:
        test = TestsWithMem(methodName=test_name, manager=manager, client=client)
        suite.addTest(test)
    return suite


def TestsWithKVSuite(manager, client):
    suite = unittest.TestSuite()
    loader = unittest.TestLoader()
    tests_with_kv = loader.getTestCaseNames(TestsWithKV)
    for test_name in tests_with_kv:
        test = TestsWithKV(methodName=test_name, manager=manager, client=client)
        suite.addTest(test)
    return suite


def TestsWithLogSuite(manager, client):
    suite = unittest.TestSuite()
    loader = unittest.TestLoader()
    tests_with_log = loader.getTestCaseNames(TestsWithLog)
    for test_name in tests_with_log:
        test = TestsWithLog(methodName=test_name, manager=manager, client=client)
        suite.addTest(test)
    return suite


def str_to_bool(value):
    """Helper function to convert string to boolean."""
    if isinstance(value, bool):
        return value
    if value.lower() in ("true", "yes", "1"):
        return True
    elif value.lower() in ("false", "no", "0"):
        return False
    else:
        raise argparse.ArgumentTypeError(f'Boolean value expected. Got "{value}".')


if __name__ == "__main__":
    import sys

    parser = argparse.ArgumentParser(
        description="Run TTL tests.",
        usage="python test_ttl_eloqkv.py <path_to_eloqkv> <test_case_name> [--enable_wal=true|false] [--enable_data_store=true|false] [--kv_type=rocksdb|cassandra] [--cass_hosts='127.0.01'] [--cass_port=9042] [--cass_user='cassandra'] [--cass_password='cassandra'] [--cass_keyspace='mono_redis'] [--cass_bin='/home/mono/workspace/apache-cassandra-4.0.6/bin/']",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )

    # Required positional argument
    parser.add_argument("path_to_eloqkv", help="Path to the Redis executable.")

    # Optional arguments with default values
    parser.add_argument(
        "--enable_wal",
        type=str_to_bool,
        nargs="?",
        const=True,
        default=True,
        help="Enable WAL (Write-Ahead Logging).",
        choices=[True, False],
    )

    parser.add_argument(
        "--enable_data_store",
        type=str_to_bool,
        nargs="?",
        const=True,
        default=True,
        help="Enable data store.",
        choices=[True, False],
    )

    parser.add_argument(
        "--kv_type",
        type=str,
        nargs="?",
        const="rocksdb",
        default="rocksdb",
        help="The KV store type.",
        choices=["rocksdb", "cassandra"],
    )

    parser.add_argument(
        "--cass_hosts",
        type=str,
        nargs="?",
        const="127.0.0.1",
        default="127.0.0.1",
        help="The Cassandra host IP address.",
    )

    parser.add_argument(
        "--cass_port",
        type=int,
        nargs="?",
        const=9042,
        default=9042,
        help="The Cassandra port.",
    )

    parser.add_argument(
        "--cass_user",
        type=str,
        nargs="?",
        const="cassandra",
        default="cassandra",
        help="The Cassandra username.",
    )

    parser.add_argument(
        "--cass_password",
        type=str,
        nargs="?",
        const="cassandra",
        default="cassandra",
        help="The Cassandra password.",
    )

    parser.add_argument(
        "--cass_keyspace",
        type=str,
        nargs="?",
        const="mono_redis",
        default="mono_redis",
        help="The Cassandra keyspace.",
    )

    parser.add_argument(
        "--cass_bin",
        type=str,
        nargs="?",
        const="",
        default="/home/mono/workspace/apache-cassandra-4.0.6/bin/",
        help="The path of cassandra bin",
    )

    # Optional positional argument
    parser.add_argument("test_case_name", help="Name of the test case to run.")

    args = parser.parse_args()

    # Enforce the constraint: enable_wal cannot be true when enable_data_store is false
    if args.enable_wal and not args.enable_data_store:
        parser.error(
            "Invalid configuration: enable_wal cannot be true when enable_data_store is false."
        )

    # Extract arguments
    global exe_path
    exe_path = args.path_to_eloqkv
    enable_wal = args.enable_wal
    enable_data_store = args.enable_data_store
    test_case_name = args.test_case_name
    kv_type = args.kv_type
    cass_hosts = args.cass_hosts
    cass_port = args.cass_port
    cass_user = args.cass_user
    cass_password = args.cass_password
    cass_keyspace = args.cass_keyspace
    cass_bin = args.cass_bin

    print(
        f"Run tests with exe_path: {exe_path}, enable_wal: {enable_wal}, enable_data_store: {enable_data_store}, test_case_name: {test_case_name}"
    )

    manager = RedisManager(
        exe_path,
        enable_wal=("true" if enable_wal else "false"),
        enable_data_store=("true" if enable_data_store else "false"),
        kv_type=kv_type,
        cass_hosts=cass_hosts,
        cass_port=cass_port,
        cass_user=cass_user,
        cass_password=cass_password,
        cass_keyspace=cass_keyspace,
        cass_bin=cass_bin,
    )

    """Cleanup before run tests"""
    manager.kill_redis()
    manager.clean_redis()

    client = RedisClientWrapper()

    # Load the test from the current module using the test_case_name
    suite: unittest.TestSuite
    runner = unittest.TextTestRunner(failfast=True)
    class_name = method_name = ""
    try:
        test_name_parts = test_case_name.split(".")
        if len(test_name_parts) == 1:
            class_name = test_name_parts[0]
        if len(test_name_parts) == 2:
            class_name, method_name = test_name_parts

        if enable_data_store == False and class_name == "TestsWithKV":
            print(
                f"Invalid test_case_name: {test_case_name} when enable_data_store is false"
            )
            sys.exit(1)
        if enable_wal == False and class_name == "TestsWithLog":
            print(f"Invalid test_case_name: {test_case_name} when enable_wal is false")
            sys.exit(1)

        if not method_name == "":
            suite = unittest.TestSuite()
            test_class = globals()[class_name]
            suite.addTest(
                test_class(methodName=method_name, manager=manager, client=client)
            )
        else:
            if class_name == "TestsWithMem":
                suite = TestsWithMemSuite(manager, client)
            elif class_name == "TestsWithKV":
                suite = TestsWithKVSuite(manager, client)
            elif class_name == "TestsWithLog":
                suite = TestsWithLogSuite(manager, client)
            else:
                raise KeyError(
                    "avaliable tese class are TestsWithMem, TestsWithKV, TestsWithLog"
                )
    except KeyError as e:
        print(f"Test class '{class_name}' not found: {e}")
        manager.stop_redis()
        sys.exit(1)
    except AttributeError as e:
        print(f"Test method '{method_name}' not found in '{class_name}': {e}")
        manager.stop_redis()
        sys.exit(1)
    successful = runner.run(suite).wasSuccessful()
    if not successful:
        sys.exit(1)
