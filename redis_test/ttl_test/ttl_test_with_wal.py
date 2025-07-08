from typing import Optional
from unittest.result import failfast
import redis
import os
import signal
import time
import shutil
import unittest
import functools
import timeout_decorator


from test_lib import *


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


class RedisClientWrapper:
    def __init__(self):
        self.client = redis.StrictRedis(
            host="127.0.0.1", port=7479, decode_responses=True
        )

    def __del__(self):
        self.client.close()

    def fault_inject(self, fault_name, param):
        self.client.execute_command("fault_inject", fault_name, param)
    
    def notify_ckpt_at_once(self):
        self.client.execute_command(
            "fault_inject", "at_once", -1, "action=NOTIFY_CHECKPOINTER"
        )
    
    def notify_skip_ckpt(self):
        self.client.execute_command("fault_inject", "checkpointer_skip_ckpt", "-1")
    
    def cancel_skip_ckpt(self):
        self.client.execute_command("fault_inject", "checkpointer_skip_ckpt", "-1", "remove")
        
    def flush_db(self):
        self.client.flushdb()
        time.sleep(1)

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


class TestsWithLog(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        test_root_dir = os.path.dirname(os.path.dirname(
            os.path.dirname(os.path.abspath(__file__))))
        setup_common(cls, test_root_dir,
                     txlog_service_list="127.0.0.1:9000", txlog_replica_num=1,
                     enable_kv=True, enable_wal=True)

    def __init__(self, methodName='runTest'):
        super().__init__(methodName=methodName)
        self.c = RedisClientWrapper()
    
    def clean_up(self):
        cleanup_common(self)
    
    @timeout_decorator.timeout(5 * 60)
    def setUp(self):
        self.c.flush_db()        
        self.c.cancel_skip_ckpt()
    
    def restart_redis(self):
        for instance in self.cluster.database_instances.values():
            instance.stop()
        # start database instance
        for instance in self.cluster.database_instances.values():
            if not instance.check_started():
                logging.info(f"starting nodes")
                instance.restart()
        self.wait_connections_ready()

    def restart_redis_and_clean_kv(self):
        for instance in self.cluster.database_instances.values():
            instance.stop()

        # stop external eloq-dss-server
        if self.eloqdss_instance:
            logging.info(f"stop external eloq-dss-server")
            self.eloqdss_instance.stop()
            self.eloqdss_instance.wait_until_crash()
            self.eloqdss_instance.clean_up()
        # clean storage
        self.storage_engine.check_running()
        self.storage_engine.clean_up()
        self.storage_engine.check_clean()
        # start external eloq-dss-server
        if self.eloqdss_instance:
            self.eloqdss_instance.start()
            self.eloqdss_instance.check_started()
        
        # start database instance
        for instance in self.cluster.database_instances.values():
            if not instance.check_started():
                logging.info(f"starting nodes")
                instance.restart()
        self.wait_connections_ready()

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


    @log_test_case
    def test_setex_restart(self):
        self.c.set_key_with_expiry("k2", "12", 25)
        self.assertTrue(self.c.get_and_check_value("k2", 12))
        print("Restart redis")
        self.restart_redis()
        print("Check kv/log before expire")
        self.assertTrue(self.c.get_and_check_value("k2", 12))
        print("Restart redis again")
        self.restart_redis()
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
        # self.manager.kill_redis()
        # self.manager.start_redis()
        self.restart_redis()
        print("Check k1 recover from log before expire")
        self.assertTrue(self.c.get_and_check_value("k1", 1))
        time_sleep(30)
        print("Check k1 recover from log after expire")
        self.assertTrue(self.c.get_and_check_value("k1", None))

    @log_test_case
    def test_log_replay_for_set_expire(self):
        self.c.sadd_to_set("s1", "1", "2", "3", "4", "5")
        self.assertTrue(self.c.check_set_members("s1", ["1", "2", "3", "4", "5"]))
        self.c.notify_ckpt_at_once()
        print("Wait for ckpt")
        time_sleep(15)
        print("Stop ckpt")
        self.c.fault_inject("checkpointer_skip_ckpt", "-1")
        self.c.expire_key("s1", 30)
        ttl = self.c.ttl_key("s1")
        self.assertTrue(ttl == 30 or ttl == 29)
        print("Restart redis")
        # self.manager.kill_redis()
        # self.manager.start_redis()
        self.restart_redis()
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
        self.c.notify_ckpt_at_once()
        print("Wait for ckpt")
        time_sleep(15)
        print("Stop ckpt")
        self.c.fault_inject("checkpointer_skip_ckpt", "-1")
        self.c.expire_key("h1", 30)
        ttl = self.c.ttl_key("h1")
        self.assertTrue(ttl == 30 or ttl == 29)
        print("Restart redis")
        # self.manager.kill_redis()
        # self.manager.start_redis()
        self.restart_redis()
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
        self.c.notify_ckpt_at_once()
        print("Wait for ckpt")
        time_sleep(15)
        print("Stop ckpt")
        self.c.fault_inject("checkpointer_skip_ckpt", "-1")
        self.c.expire_key("l1", 30)
        ttl = self.c.ttl_key("l1")
        self.assertTrue(ttl == 30 or ttl == 29)
        print("Restart redis")
        # self.manager.kill_redis()
        # self.manager.start_redis()
        self.restart_redis()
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
        self.c.notify_ckpt_at_once()
        print("Wait for ckpt")
        time_sleep(15)
        print("Stop ckpt")
        self.c.fault_inject("checkpointer_skip_ckpt", "-1")
        self.c.expire_key("z1", 30)
        ttl = self.c.ttl_key("z1")
        self.assertTrue(ttl == 30 or ttl == 29)
        print("Restart redis")
        # self.manager.kill_redis()
        # self.manager.start_redis()
        self.restart_redis()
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
        self.c.notify_ckpt_at_once()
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
        # self.manager.kill_redis()
        # self.manager.clean_redis_kv()
        # self.manager.bootstrap_redis()
        # self.manager.start_redis()
        self.restart_redis_and_clean_kv()
        print("Check ttl")
        ttl = self.c.ttl_key("k1")
        self.assertTrue(ttl == -1)
        self.assertTrue(self.c.get_and_check_value("k1", 1))
        # self.manager.stop_redis()
        # self.manager.clean_redis()
        # self.manager.bootstrap_redis()
        # self.manager.start_redis()
        self.restart_redis_and_clean_kv()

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
        # self.manager.kill_redis()
        # self.manager.clean_redis_kv()
        # self.manager.bootstrap_redis()
        # self.manager.start_redis()
        self.restart_redis_and_clean_kv()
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
        self.c.notify_ckpt_at_once()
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
        # self.manager.kill_redis()
        # self.manager.clean_redis_kv()
        # self.manager.bootstrap_redis()
        # self.manager.start_redis()
        self.restart_redis_and_clean_kv()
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
        self.c.notify_ckpt_at_once()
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
        # self.manager.kill_redis()
        # self.manager.clean_redis_kv()
        # self.manager.bootstrap_redis()
        # self.manager.start_redis()
        self.restart_redis_and_clean_kv()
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
        self.c.notify_ckpt_at_once()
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
        # self.manager.kill_redis()
        # self.manager.clean_redis_kv()
        # self.manager.bootstrap_redis()
        # self.manager.start_redis()
        self.restart_redis_and_clean_kv()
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
        self.c.notify_ckpt_at_once()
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
        # self.manager.kill_redis()
        # self.manager.clean_redis_kv()
        # self.manager.bootstrap_redis()
        # self.manager.start_redis()
        self.restart_redis_and_clean_kv()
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
        self.c.notify_ckpt_at_once()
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
        # self.manager.kill_redis()
        # self.manager.clean_redis_kv()
        # self.manager.bootstrap_redis()
        # self.manager.start_redis()
        self.restart_redis_and_clean_kv()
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
        self.c.notify_ckpt_at_once()
        print("Wait for ckpt")
        time_sleep(15)
        ttl = self.c.ttl_key("h1")
        # self.assertTrue(ttl == 15 or ttl == 14)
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
        # self.manager.kill_redis()
        # self.manager.clean_redis_kv()
        # self.manager.bootstrap_redis()
        # self.manager.start_redis()
        self.restart_redis_and_clean_kv()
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
        self.c.notify_ckpt_at_once()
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
        # self.manager.kill_redis()
        # self.manager.clean_redis_kv()
        # self.manager.bootstrap_redis()
        # self.manager.start_redis()
        self.restart_redis_and_clean_kv()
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
        self.c.notify_ckpt_at_once()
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
        # self.manager.kill_redis()
        # self.manager.clean_redis_kv()
        # self.manager.bootstrap_redis()
        # self.manager.start_redis()
        self.restart_redis_and_clean_kv()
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
        self.c.notify_ckpt_at_once()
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
        # self.manager.kill_redis()
        # self.manager.clean_redis_kv()
        # self.manager.bootstrap_redis()
        # self.manager.start_redis()
        self.restart_redis_and_clean_kv()
        print("Check ttl before expire")
        ttl = self.c.ttl_key("k1")
        self.assertTrue(ttl > 0)
        self.assertTrue(self.c.get_and_check_value("k1", 1))
        time_sleep(30)
        print("Check ttl after expire")
        ttl = self.c.ttl_key("k1")
        self.assertTrue(ttl == -2)
        self.assertTrue(self.c.get_and_check_value("k1", None))
        # self.manager.stop_redis()
        # self.manager.clean_redis()
        # self.manager.bootstrap_redis()
        # self.manager.start_redis()
        self.restart_redis_and_clean_kv()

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
        # self.manager.kill_redis()
        # self.manager.clean_redis_kv()
        # self.manager.bootstrap_redis()
        # self.manager.start_redis()
        self.restart_redis_and_clean_kv()
        print("Check ttl before expire")
        ttl = self.c.ttl_key("k2")
        self.assertTrue(ttl > 0)
        self.assertTrue(self.c.get_and_check_value("k2", 2))
        time_sleep(30)
        print("Check ttl after expire")
        ttl = self.c.ttl_key("k2")
        self.assertTrue(ttl == -2)
        self.assertTrue(self.c.get_and_check_value("k2", None))
        # self.manager.stop_redis()
        # self.manager.clean_redis()
        # self.manager.bootstrap_redis()
        # self.manager.start_redis()
        self.restart_redis_and_clean_kv()

        """Test expire then set_key_with_expire"""
        self.c.set_key("k3", 3)
        self.assertTrue(self.c.get_and_check_value("k3", 3))
        print("Expire k3 30")
        self.c.expire_key("k3", 30)
        ttl = self.c.ttl_key("k3")
        self.assertTrue(ttl == 30 or ttl == 29)
        self.c.notify_ckpt_at_once()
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
        # self.manager.kill_redis()
        # self.manager.clean_redis_kv()
        # self.manager.bootstrap_redis()
        # self.manager.start_redis()
        self.restart_redis_and_clean_kv()
        print("Check ttl before expire")
        ttl = self.c.ttl_key("k3")
        self.assertTrue(ttl > 0)
        self.assertTrue(self.c.get_and_check_value("k3", 6))
        time_sleep(30)
        print("Check ttl after expire")
        ttl = self.c.ttl_key("k3")
        self.assertTrue(ttl == -2)
        self.assertTrue(self.c.get_and_check_value("k3", None))

    @log_test_case
    def test_log_replay_for_expired_key_in_kv(self):
        """Test log replay when key has expired in KV before restart"""
        # 1. Use hset to add some fields into a hash set key
        print("Add fields to hash key h1")
        self.c.hset_key("h1", "k1", "v1")
        self.c.hset_key("h1", "k2", "v2")
        self.c.hset_key("h1", "k3", "v3")
        self.assertTrue(
            self.c.check_hset_members("h1", {"k1": "v1", "k2": "v2", "k3": "v3"})
        )
        
        # 2. Set an expire ttl on key with 10s
        print("Set expire ttl on h1 with 10 seconds")
        self.c.expire_key("h1", 10)
        ttl = self.c.ttl_key("h1")
        self.assertTrue(ttl == 10 or ttl == 9)
        
        # 3. Notify ckpt to flush the key into kv with expired ttl info
        print("Notify checkpoint to flush key into KV")
        self.c.notify_ckpt_at_once()
        print("Wait for checkpoint to complete")
        time_sleep(5)
        
        # 4. Keep updating the key with some hset commands
        print("Update hash key with additional fields")
        self.c.fault_inject("checkpointer_skip_ckpt", "-1")
        self.c.hset_key("h1", "k4", "v4")
        self.c.hset_key("h1", "k5", "v5")
        self.assertTrue(
            self.c.check_hset_members("h1", {"k1": "v1", "k2": "v2", "k3": "v3", "k4": "v4", "k5": "v5"})
        )
        
        # 5. Kill the server
        print("Kill the server")
        for instance in self.cluster.database_instances.values():
            instance.stop()
        
        # 6. Wait for 10s to make sure that key has expired in kv
        print("Wait for 10 seconds to ensure key expires in KV")
        time_sleep(10)
        
        # 7. Restart the server and try to read the key. Key should be nil
        print("Restart the server")
        for instance in self.cluster.database_instances.values():
            if not instance.check_started():
                logging.info(f"starting nodes")
                instance.restart()
        self.wait_connections_ready()
        
        print("Check that key h1 is nil after restart")
        self.assertTrue(self.c.check_hset_members("h1", {}))
        ttl = self.c.ttl_key("h1")
        self.assertTrue(ttl == -2)  # Key does not exist

    @log_test_case
    def test_log_replay_for_reset_ttl_after_kv_flush(self):
        """Test log replay when TTL is reset after key has been flushed to KV"""
        # 1. Use hset to add some fields into a hash set key
        print("Add fields to hash key h1")
        self.c.hset_key("h1", "k1", "v1")
        self.c.hset_key("h1", "k2", "v2")
        self.c.hset_key("h1", "k3", "v3")
        self.assertTrue(
            self.c.check_hset_members("h1", {"k1": "v1", "k2": "v2", "k3": "v3"})
        )
        
        # 2. Set an expire ttl on key with 10s
        print("Set expire ttl on h1 with 10 seconds")
        self.c.expire_key("h1", 10)
        ttl = self.c.ttl_key("h1")
        self.assertTrue(ttl == 10 or ttl == 9)
        
        # 3. Notify ckpt to flush the key into kv with expired ttl info
        print("Notify checkpoint to flush key into KV")
        self.c.notify_ckpt_at_once()
        print("Wait for checkpoint to complete")
        time_sleep(5)
        
        # 4. Keep updating the key with some hset commands
        print("Update hash key with additional fields")
        self.c.fault_inject("checkpointer_skip_ckpt", "-1")
        self.c.hset_key("h1", "k4", "v4")
        self.c.hset_key("h1", "k5", "v5")
        self.c.hset_key("h1", "k6", "v6")
        self.assertTrue(
            self.c.check_hset_members("h1", {"k1": "v1", "k2": "v2", "k3": "v3", "k4": "v4", "k5": "v5", "k6": "v6"})
        )
        
        # 5. Reset the TTL on key to 60s
        print("Reset TTL on h1 to 60 seconds")
        self.c.expire_key("h1", 60)
        ttl = self.c.ttl_key("h1")
        self.assertTrue(ttl == 60 or ttl == 59)
        
        # 6. Kill the server
        print("Kill the server")
        for instance in self.cluster.database_instances.values():
            instance.stop()
        
        # 7. Wait for 10s (key should not expire since TTL was reset to 60s)
        print("Wait for 10 seconds (key should not expire)")
        time_sleep(10)
        
        # 8. Restart the server and try to read the key. Key should be accessible
        print("Restart the server")
        for instance in self.cluster.database_instances.values():
            if not instance.check_started():
                logging.info(f"starting nodes")
                instance.restart()
        self.wait_connections_ready()
        
        print("Check that key h1 is accessible after restart")
        self.assertTrue(
            self.c.check_hset_members("h1", {"k1": "v1", "k2": "v2", "k3": "v3", "k4": "v4", "k5": "v5", "k6": "v6"})
        )
        ttl = self.c.ttl_key("h1")
        self.assertTrue(ttl > 0)  # Key exists and has remaining TTL
        print(f"TTL after restart: {ttl}")




if __name__ == "__main__":
    test_root_dir = os.path.dirname(os.path.dirname(
        os.path.dirname(os.path.abspath(__file__))))
    file_name = os.path.splitext(os.path.basename(__file__))[0]

    test_prep(TestsWithLog, test_root_dir, file_name, num_nodes=1)
    test_run(TestsWithLog, test_root_dir)
