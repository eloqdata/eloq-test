import unittest
import logging
import mysql.connector
from test_lib import *

# Before running the tests, we need to run
# "sudo /bin/python3 ~/eloq_test/Setup.py install"


class SmokeTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        test_root_dir = os.path.dirname(os.path.dirname(
            os.path.dirname(os.path.abspath(__file__))))
        setup_common(cls, test_root_dir)

    # In multiple nodes context, verify basic mysql query can work on all nodes
    def test_sql_select(self):
        for conn in self.connections.values():
            try:
                cursor = conn.cursor()
                query = "SELECT * FROM mysql.user"
                logging.info(f"Executing simple mysql SELECT")
                cursor.execute(query)

                rows = cursor.fetchall()

                self.assertGreater(len(rows), 0)

                cursor.close()

            except mysql.connector.Error as err:
                logging.error(f"Error executing query on connection: {err}")

    # In multiple nodes context, verify basic query on storage layer can work
    def test_query_storage(self):
        if self.storage == KVStore.Cassandra:
            cass_session = self.cluster.cass_instance.connect(self.keyspace)
            logging.info(f"Executing simple Cassandra SELECT")
            rows = cass_session.execute("SELECT * FROM table_catalogs;")
            cass_session.shutdown()
            self.assertTrue(rows.one is not None)
        elif self.storage == KVStore.Dynamo:
            tables = self.cluster.dyn_resource.meta.client.list_tables()[
                "TableNames"]
            logging.info(f"Executing list-table on dynamo")
            self.assertGreater(len(tables), 0)

    def clean_up(self):
        cleanup_common(self)


if __name__ == "__main__":
    test_root_dir = os.path.dirname(os.path.dirname(
        os.path.dirname(os.path.abspath(__file__))))
    file_name = os.path.splitext(os.path.basename(__file__))[0]

    test_prep(SmokeTest, test_root_dir, file_name, num_nodes=3)
    test_run(SmokeTest, test_root_dir)
