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


class TestsWithMem(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        test_root_dir = os.path.dirname(os.path.dirname(
            os.path.dirname(os.path.abspath(__file__))))
        setup_common(cls, test_root_dir,
                     txlog_service_list="127.0.0.1:9000", txlog_replica_num=1,          
                     enable_kv=False, enable_wal=False)

    def __init__(self, methodName='runTest'):
        super().__init__(methodName=methodName)
        self.c = RedisClientWrapper()
    
    def clean_up(self):
        cleanup_common(self)
    
    @timeout_decorator.timeout(5 * 60)
    def setUp(self):
        self.c.flush_db()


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




if __name__ == "__main__":
    test_root_dir = os.path.dirname(os.path.dirname(
        os.path.dirname(os.path.abspath(__file__))))
    file_name = os.path.splitext(os.path.basename(__file__))[0]

    test_prep(TestsWithMem, test_root_dir, file_name, num_nodes=1)
    test_run(TestsWithMem, test_root_dir)
