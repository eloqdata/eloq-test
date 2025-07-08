from cassandra.cluster import Cluster as CassCluster


cass_instance = CassCluster(protocol_version=5)
cass_session = cass_instance.connect()
cass_session.execute("DROP KEYSPACE IF EXISTS mono_test;")
cass_session.shutdown()
