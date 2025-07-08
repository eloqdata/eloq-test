import unittest
import logging
from test_lib import *
import time
import timeout_decorator


# Before running the tests, we need to run
# "sudo /bin/python3 ~/eloq_test/Setup.py install"


class RangeTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        test_root_dir = os.path.dirname(os.path.dirname(
            os.path.dirname(os.path.abspath(__file__))))
        setup_common(cls, test_root_dir)

    # In single node context, verify slice size sum with one checkpoint after last insertion

    @timeout_decorator.timeout(15*60)
    def test_oneflush(self):
        if self.storage == KVStore.Cassandra:
            cass_session = self.cluster.cass_instance.connect(self.keyspace)
        cursor = self.conn.cursor()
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

                cursor.execute(self.data.DROP_TABLE_QUERY)
                self.conn.commit()

                logging.info(f"--------CREATE TABLE-----------")

                cursor.execute(self.data.CREATE_TABLE_QUERY)
                self.conn.commit()

                row_size = None
                sum_size = None
                logging.info(
                    f"Executing {record_num} insertions of same size rows")
                for i in range(record_num):
                    # SQL statement to insert a record
                    cursor.execute(self.data.INSERT_TABLE_QUERY,
                                   (self.data.ROW_NAME,))

                    if i == 0 or i == record_num - 1:
                        self.conn.commit()
                        time.sleep(3)
                        cursor.execute(
                            'SET SESSION debug_dbug="+d,eloq;at_once;node_id=-1;action=NOTIFY_CHECKPOINTER";'
                        )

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
                cursor.execute(self.data.DROP_TABLE_QUERY)
                self.conn.commit()

        cursor.close()
        if self.storage == KVStore.Cassandra:
            cass_session.shutdown()

    # In single node context, verify slice size sum with multiple checkpoints to trigger range split while inserting new rows

    @timeout_decorator.timeout(15*60)
    def test_progressive(self):
        if self.storage == KVStore.Cassandra:
            cass_session = self.cluster.cass_instance.connect(self.keyspace)
        cursor = self.conn.cursor()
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

                cursor.execute(self.data.DROP_TABLE_QUERY)
                self.conn.commit()

                cursor.execute(self.data.CREATE_TABLE_QUERY)
                self.conn.commit()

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

                    cursor.execute(self.data.INSERT_TABLE_QUERY,
                                   (self.data.ROW_NAME,))

                    if i == 0 or i in ckpt_times or i == record_num - 1:
                        self.conn.commit()

                        cursor.execute(
                            'SET SESSION debug_dbug="+d,eloq;at_once;node_id=-1;action=NOTIFY_CHECKPOINTER";'
                        )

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
                        else:
                            assert False
                            
                        if i == 0:
                            if row_size is not None:
                                raise RuntimeError(
                                    "Row size is initialized before inserting fisrt row"
                                )
                            row_size = calc_size
                            logging.info(
                                f"row_size is initialized to {row_size}")
                        elif i == record_num - 1:
                            if row_size is None:
                                raise RuntimeError(
                                    "Checking sum size when row size is uninitialized"
                                )
                            sum_size = calc_size
                            logging.info(f"Checking sum size")
                            self.assertEqual(row_size * (i + 1), sum_size)
                logging.info("Dropping table")
                cursor.execute(self.data.DROP_TABLE_QUERY)
                self.conn.commit()

        cursor.close()
        if self.storage == KVStore.Cassandra:
            cass_session.shutdown()

    def tearDown(self):
        if self.conn is not None and self.conn.is_connected():
            cursor = self.conn.cursor()
            cursor.execute(self.data.DROP_TABLE_QUERY)
            self.conn.commit()

    def clean_up(self):
        cleanup_common(self)


if __name__ == "__main__":
    test_root_dir = os.path.dirname(os.path.dirname(
        os.path.dirname(os.path.abspath(__file__))))
    file_name = os.path.splitext(os.path.basename(__file__))[0]

    test_prep(RangeTest, test_root_dir, file_name, num_nodes=1)

    if RangeTest.storage == KVStore.EloqDssRocksdbCloudS3:
        print("skip this test for EloqDssRocksdbCloudS3 storage not implement get_sum_xx")
        sys.exit(0)

    test_run(RangeTest, test_root_dir)
