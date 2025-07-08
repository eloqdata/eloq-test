import unittest
import time
from test_lib import *

# This test is currently known to fail and is disabled. To enabled it, add it to enabled_test.yml


class RecoveryTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        test_root_dir = os.path.dirname(os.path.dirname(
            os.path.dirname(os.path.abspath(__file__))))
        setup_common(cls, test_root_dir)
        setup_bucket_info(cls, test_root_dir)

    # Fault injections in range split, before writing commit logs
    def test_before_commit(self):
        cursors = {}
        for i in range(1, self.num_nodes + 1):
            cursors[i] = self.connections[i].cursor()

        conn_id = 3

        cursors[conn_id].execute(self.data.CREATE_TABLE_QUERY)
        self.connections[conn_id].commit()
        time.sleep(5)

        counter = self.data.MULTI_RANGE_ROW_NUM
        while counter > 0:
            values = (self.data.ROW_NAME, counter)
            cursors[conn_id].execute(self.data.INSERT_TABLE_QUERY, values)
            counter -= 1
        self.connections[conn_id].commit()

        killed_id = get_leader(self, range_id=2254)
        inject_sql = f'SET SESSION debug_dbug="+d,eloq;range_split_commit_acquire_all;node_id={killed_id};action=panic";'
        cursors[conn_id].execute(inject_sql)
        time.sleep(5)
        ckpt_sql = 'SET SESSION debug_dbug="+d,eloq;at_once;node_id=-1;action=NOTIFY_CHECKPOINTER";'
        cursors[conn_id].execute(ckpt_sql)

        time.sleep(5)
        crash_reconnect(self, killed_id, cursors)

        # Select count
        count_sql = f"SELECT COUNT(*) FROM test.{self.data.TABLE_NAME};"
        cursors[conn_id].execute(count_sql)
        count_result = cursors[conn_id].fetchone()[0]
        self.assertEqual(count_result, self.data.MULTI_RANGE_ROW_NUM)

        conn_id = 1

        counter = self.data.MULTI_RANGE_ROW_NUM
        while counter > 0:
            values = (self.data.ROW_NAME, counter)
            cursors[conn_id].execute(self.data.INSERT_TABLE_QUERY, values)
            counter -= 1

        counter = self.data.MULTI_RANGE_ROW_NUM
        while counter > 0:
            values = (self.data.ROW_NAME, counter)
            cursors[conn_id].execute(self.data.INSERT_TABLE_QUERY, values)
            counter -= 1
        self.connections[conn_id].commit()

        killed_id = get_leader(self, range_id=2255)
        inject_sql = f'SET SESSION debug_dbug="+d,eloq;range_split_commit_acquire_all;node_id={killed_id};action=panic";'
        cursors[conn_id].execute(inject_sql)
        ckpt_sql = 'SET SESSION debug_dbug="+d,eloq;at_once;node_id=-1;action=NOTIFY_CHECKPOINTER";'
        cursors[conn_id].execute(ckpt_sql)
        crash_reconnect(self, killed_id, cursors)

        # Select count
        time.sleep(5)
        count_sql = f"SELECT COUNT(*) FROM test.{self.data.TABLE_NAME}"
        cursors[conn_id].execute(count_sql)
        count_result = cursors[conn_id].fetchone()[0]
        self.assertEqual(count_result, self.data.MULTI_RANGE_ROW_NUM * 3)

        # Cancel fault injection
        cancel_sql = 'SET SESSION debug_dbug="-d,eloq;range_split_commit_acquire_all;node_id=-1;action=panic";'
        cursors[conn_id].execute(cancel_sql)

        # Change connection
        conn_id = 3
        counter = self.data.MULTI_RANGE_ROW_NUM
        while counter > 0:
            values = (self.data.ROW_NAME, counter)
            cursors[conn_id].execute(self.data.INSERT_TABLE_QUERY, values)
            counter -= 1
        self.connections[conn_id].commit()

        killed_id = get_participant(self, range_id=2259)
        inject_sql = f'SET SESSION debug_dbug="+d,eloq;range_split_participant_prepare_post_all;node_id={killed_id};action=panic";'
        cursors[conn_id].execute(inject_sql)
        ckpt_sql = 'SET SESSION debug_dbug="+d,eloq;at_once;node_id=-1;action=NOTIFY_CHECKPOINTER";'
        cursors[conn_id].execute(ckpt_sql)
        crash_reconnect(self, killed_id, cursors)

        # Select count
        time.sleep(5)
        count_sql = f"SELECT COUNT(*) FROM test.{self.data.TABLE_NAME}"
        cursors[conn_id].execute(count_sql)
        count_result = cursors[conn_id].fetchone()[0]
        self.assertEqual(count_result, self.data.MULTI_RANGE_ROW_NUM * 4)

        # Cancel fault injection
        cancel_sql = 'SET SESSION debug_dbug="-d,eloq;range_split_participant_prepare_post_all;node_id=-1;action=panic";'
        cursors[conn_id].execute(cancel_sql)
        time.sleep(5)
        # Drop the table
        drop_table_query = f"DROP TABLE IF EXISTS {self.data.TABLE_NAME}"
        cursors[conn_id].execute(drop_table_query)
        self.connections[conn_id].commit()

        for cursor in cursors.values():
            cursor.close()

    # Fault injections in range split, after writing commit logs
    def test_after_commit(self):
        cursors = {}
        for i in range(1, self.num_nodes + 1):
            cursors[i] = self.connections[i].cursor()

        conn_id = 3

        cursors[conn_id].execute(self.data.CREATE_TABLE_QUERY)
        self.connections[conn_id].commit()
        time.sleep(5)

        counter = self.data.MULTI_RANGE_ROW_NUM
        while counter > 0:
            values = (self.data.ROW_NAME, counter)
            cursors[conn_id].execute(self.data.INSERT_TABLE_QUERY, values)
            counter -= 1
        self.connections[conn_id].commit()

        inject_sql = 'SET SESSION debug_dbug="+d,eloq;range_split_post_commit;node_id=2;action=panic";'
        cursors[conn_id].execute(inject_sql)

        # Trigger checkpoint
        ckpt_sql = 'SET SESSION debug_dbug="+d,eloq;at_once;node_id=-1;action=NOTIFY_CHECKPOINTER";'
        cursors[conn_id].execute(ckpt_sql)

        time.sleep(5)
        killed_id = 3
        self.cluster.database_instances[killed_id].wait_until_crash()
        self.cluster.database_instances[killed_id].start()
        self.connections[killed_id] = self.cluster.get_connection(
            killed_id, 30)
        cursors[killed_id] = self.connections[killed_id].cursor()

        # Select count
        time.sleep(5)
        count_sql = f"SELECT COUNT(*) FROM test.{self.data.TABLE_NAME};"
        cursors[conn_id].execute(count_sql)
        count_result = cursors[conn_id].fetchone()[0]
        self.assertEqual(count_result, self.data.MULTI_RANGE_ROW_NUM)

        counter = self.data.MULTI_RANGE_ROW_NUM
        while counter > 0:
            values = (self.data.ROW_NAME, counter)
            cursors[conn_id].execute(self.data.INSERT_TABLE_QUERY, values)
            counter -= 1

        counter = self.data.MULTI_RANGE_ROW_NUM
        while counter > 0:
            values = (self.data.ROW_NAME, counter)
            cursors[conn_id].execute(self.data.INSERT_TABLE_QUERY, values)
            counter -= 1

        inject_sql = 'SET SESSION debug_dbug="+d,eloq;range_split_post_commit_participant;node_id=0;action=panic";'
        cursors[conn_id].execute(inject_sql)

        # Trigger checkpoint
        ckpt_sql = 'SET SESSION debug_dbug="+d,eloq;at_once;node_id=-1;action=NOTIFY_CHECKPOINTER";'
        cursors[conn_id].execute(ckpt_sql)

        time.sleep(5)
        killed_id = 1
        self.cluster.database_instances[killed_id].wait_until_crash()
        self.cluster.database_instances[killed_id].start()

        self.cluster.get_connection(killed_id, 30)
        cursors[killed_id] = self.connections[killed_id].cursor()

        time.sleep(5)
        count_sql = f"SELECT COUNT(*) FROM test.{self.data.TABLE_NAME};"
        cursors[conn_id].execute(count_sql)
        count_result = cursors[conn_id].fetchone()[0]

        self.assertEqual(count_result, self.data.MULTI_RANGE_ROW_NUM * 3)

        # Cancel fault injection
        cancel_sql = 'SET SESSION debug_dbug="-d,eloq;range_split_post_commit_participant;node_id=-1;action=panic";'
        cursors[conn_id].execute(cancel_sql)

        # Drop the table
        drop_table_query = f"DROP TABLE IF EXISTS {self.data.TABLE_NAME}"
        cursors[conn_id].execute(drop_table_query)
        self.connections[conn_id].commit()

        for cursor in cursors.values():
            cursor.close()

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

    test_prep(RecoveryTest, test_root_dir, file_name, num_nodes=3)
    test_run(RecoveryTest, test_root_dir)
