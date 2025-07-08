import unittest
import logging
import time
from boto3.dynamodb.conditions import Key
from test_lib import *
import timeout_decorator

# Before running the tests, we need to run
# "sudo /bin/python3 ~/eloq_test/Setup.py install"


class RangeTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        test_root_dir = os.path.dirname(os.path.dirname(
            os.path.dirname(os.path.abspath(__file__))))
        setup_common(cls, test_root_dir)

    # In multiple nodes context, verify slice size sum with one checkpoint after last insertion
    @timeout_decorator.timeout(15*60)
    def test_oneflush(self):
        if self.storage == KVStore.Cassandra:
            cass_session = self.cluster.cass_instance.connect(self.keyspace)
        cursors = {}
        for i in range(1, self.num_nodes + 1):
            cursors[i] = self.connections[i].cursor()
        for record_num in self.data.NUM_ROWS_SINGLE:
            with self.subTest(num_records=record_num):
                range_info = (
                    "one range"
                    if record_num <= self.data.SINGLE_RANGE_ROW_NUM
                    else "multiple ranges"
                    if record_num >= self.data.MULTI_RANGE_ROW_NUM
                    else "one/multi range(s)"
                )
                logging.info(
                    f"-------Testing slice size with one flush and {range_info}"
                )
                cursors[1].execute(self.data.DROP_TABLE_QUERY)
                self.connections[1].commit()

                cursors[1].execute(self.data.CREATE_TABLE_QUERY)
                self.connections[1].commit()
                row_size = None
                sum_size = None
                logging.info(
                    f"Executing {record_num} insertions of same size rows")
                for i in range(record_num):
                    # SQL statement to insert a record
                    conn_id = (i % self.num_nodes) + 1
                    cursors[conn_id].execute(
                        self.data.INSERT_TABLE_QUERY, (self.data.ROW_NAME,)
                    )

                    if i == 0 or i == record_num - 1:
                        for conn in self.connections.values():
                            conn.commit()
                        time.sleep(3)

                        cursors[conn_id].execute(
                            'SET SESSION debug_dbug="+d,eloq;at_once;node_id=-1;action=NOTIFY_CHECKPOINTER";'
                        )

                        logging.info(f"Checkpoint called by id {conn_id}")
                        self.cluster.wait_all_ng_ckpt_succeed()

                        calc_size = 0
                        if self.storage == KVStore.Dynamo:
                            calc_size = get_sum_dynamo(
                                self.data.TABLE_NAME, self.cluster.dyn_resource
                            )
                        elif self.storage == KVStore.Cassandra:
                            calc_size = get_sum_cass(
                                self.data.TABLE_NAME, cass_session)

                        if i == 0:
                            if row_size is not None:
                                raise RuntimeError(
                                    "Row size is initialized before inserting fisrt row"
                                )
                            row_size = calc_size
                            logging.info(
                                f"row_size is initialized to {row_size}")
                        elif i == record_num - 1:
                            if sum_size is not None:
                                raise RuntimeError(
                                    "Sum size is initialized before inserting all rows"
                                )
                            sum_size = calc_size
                            logging.info(f"Checking sum size")
                            self.assertEqual(record_num * row_size, sum_size)
                logging.info("Dropping table")
                cursors[1].execute(self.data.DROP_TABLE_QUERY)
                self.connections[1].commit()
        for cursor in cursors.values():
            cursor.close()
        if self.storage == KVStore.Cassandra:
            cass_session.shutdown()

    # In multiple nodes context, verify slice size sum with multiple checkpoints to trigger range split while inserting new rows
    @timeout_decorator.timeout(15*60)
    def test_progressive(self):
        # TODO: This methods currently fails, replacing this method with older version can pass, so we can exclude other changes(e.g. common setup)
        # and find where in this functions goes wrong
        if self.storage == KVStore.Cassandra:
            cass_session = self.cluster.cass_instance.connect(self.keyspace)
        cursors = {}
        for i in range(1, self.num_nodes + 1):
            cursors[i] = self.connections[i].cursor()
        for record_num in self.data.NUM_ROWS_MULTI:
            with self.subTest(num_records=record_num):
                range_info = (
                    "one range"
                    if record_num <= self.data.SINGLE_RANGE_ROW_NUM
                    else "multiple ranges"
                    if record_num >= self.data.MULTI_RANGE_ROW_NUM
                    else "one/multi range(s)"
                )
                logging.info(
                    f"-------Testing slice size with multiple flushes and {range_info}"
                )
                cursors[1].execute(self.data.DROP_TABLE_QUERY)
                self.connections[1].commit()

                cursors[1].execute(self.data.CREATE_TABLE_QUERY)
                self.connections[1].commit()
                row_size = None
                sum_size = None
                ckpt_times = list(
                    range(
                        self.data.MULTI_RANGE_ROW_NUM,
                        record_num,
                        self.data.MULTI_RANGE_ROW_NUM,
                    )
                )
                logging.info(f"Checkpoint will happen at {ckpt_times}")

                logging.info(
                    f"Executing {record_num} insertions of same size rows")
                for i in range(record_num):
                    # SQL statement to insert a record
                    conn_id = (i % self.num_nodes) + 1
                    cursors[conn_id].execute(
                        self.data.INSERT_TABLE_QUERY, (self.data.ROW_NAME,)
                    )

                    if i == 0 or i in ckpt_times or i == record_num - 1:
                        for conn in self.connections.values():
                            conn.commit()

                        time.sleep(3)

                        cursors[conn_id].execute(
                            'SET SESSION debug_dbug="+d,eloq;at_once;node_id=-1;action=NOTIFY_CHECKPOINTER";'
                        )

                        logging.info(f"Checkpoint called by id {conn_id}")
                        self.cluster.wait_all_ng_ckpt_succeed()

                        if i != 0 and i != record_num - 1:
                            # i only in random_ckpt means only run checkpoint
                            continue

                        if self.storage == KVStore.Dynamo:
                            calc_size = get_sum_dynamo(
                                self.data.TABLE_NAME, self.cluster.dyn_resource
                            )
                        elif self.storage == KVStore.Cassandra:
                            calc_size = get_sum_cass(
                                self.data.TABLE_NAME, cass_session)

                        if i == 0:
                            if row_size is not None:
                                raise RuntimeError(
                                    "Row size is initialized before inserting fisrt row"
                                )
                            row_size = calc_size
                            logging.info(
                                f"row_size is initialized to {row_size}")
                        elif i == record_num - 1:
                            if sum_size is not None:
                                raise RuntimeError(
                                    "Sum size is initialized before inserting all rows"
                                )
                            sum_size = calc_size
                            logging.info(f"Checking sum size")
                            self.assertEqual(record_num * row_size, sum_size)

                cursors[1].execute(self.data.DROP_TABLE_QUERY)
                self.connections[1].commit()
        for cursor in cursors.values():
            cursor.close()
        if self.storage == KVStore.Cassandra:
            cass_session.shutdown()

    def tearDown(self):
        if self.connections[1] is not None and self.connections[1].is_connected():
            cursor = self.connections[1].cursor()
            cursor.execute(self.data.DROP_TABLE_QUERY)
            self.connections[1].commit()

    def clean_up(self):
        cleanup_common(self)


if __name__ == "__main__":
    test_root_dir = os.path.dirname(os.path.dirname(
        os.path.dirname(os.path.abspath(__file__))))
    file_name = os.path.splitext(os.path.basename(__file__))[0]

    test_prep(RangeTest, test_root_dir, file_name, num_nodes=3)
    if RangeTest.storage == KVStore.EloqDssRocksdbCloudS3:
        print("skip this test for EloqDssRocksdbCloudS3 storage not implement get_sum_xx")
        sys.exit(0)
    test_run(RangeTest, test_root_dir)
