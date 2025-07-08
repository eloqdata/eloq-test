import os
import argparse
import subprocess

# A tool to start mysqlds.
# In case we want to manually connect to mysql,
# since the test cases will auto start and close the mysqld(s), this might be helpful...

num_nodes = 1
# default paths
# install_path = "/ubuntu/opt/mono-poc/monograph-tx-service-release/install/"
# data_path = "/ubuntu/opt/mono-poc/datafarm"

install_path = "/home/ubuntu/workspace/install/"
data_path = "/home/ubuntu/workspace/data/datafarm"

def main():
    global num_nodes
    parser = argparse.ArgumentParser(description="Setup cluster script")
    parser.add_argument("--num_nodes", type=int, help="Number of nodes")
    parser.add_argument('--install_path', default=install_path, help="Install path")
    parser.add_argument('--data_path', default=data_path, help="Data path")
    args = parser.parse_args()

    num_nodes = args.num_nodes if args.num_nodes is not None else num_nodes

    print(f"Starting mysql for {num_nodes} nodes")
    script = ""
    monograph_ip_list = ",".join([f"127.0.0.1:{8000 + (i * 10)}" for i in range(1, num_nodes + 1)])
    for i in range(1, num_nodes + 1):
        filename = f"my_{i}.cnf"
        file = os.path.join(args.install_path, filename)
        contents = f"""[mariadb]
plugin_maturity=experimental
datadir={args.data_path}{i}
lc_messages_dir={args.install_path}/share
max_connections=500
core_file
skip-log-bin
port={3300 + i}
socket=/tmp/mysql{3300 + i}.sock
plugin_load_add=ha_monograph
monograph
monograph_cass_hosts=127.0.0.1
monograph_core_num=4
monograph_kv_storage=cass
monograph_cass_user=cassandra
monograph_cass_password=cassandra
monograph_local_ip=127.0.0.1:{8000 + (i * 10)}
monograph_ip_list={monograph_ip_list}
monograph_enable_mvcc=off
transaction_isolation=READ-COMMITTED
monograph_cc_protocol=OCC
monograph_node_memory_limit_mb=4000
"""
        with open(file, "w") as f:
            f.write(contents)
        print(f"Config files created successfully at {file}.")
        script += f"export LD_LIBRARY_PATH={args.install_path}lib\n"
        script += f"{args.install_path}bin/mysqld --defaults-file={file} &> node{i}_log&\n"

    shell_path = f"{args.install_path}start_mysqld.sh"
    with open(shell_path, 'w') as shell_file:
        shell_file.write(script)

    subprocess.run(["bash", shell_path], cwd=".")

if __name__ == "__main__":
    main()
