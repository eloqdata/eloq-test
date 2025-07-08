import boto3

dyn_resource = boto3.resource(
    service_name="dynamodb",
    endpoint_url=f"http://localhost:9100",
    region_name="test",
)
table_names = dyn_resource.meta.client.list_tables()["TableNames"]
for table_name in table_names:
    print(f"deleting table {table_name}")
    table = dyn_resource.Table(table_name)
    table.delete()
