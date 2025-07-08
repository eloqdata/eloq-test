import os
import argparse
import subprocess

# A tool to clear the logs in data directories

num_nodes = 0
data_path = ""

def read_envs():
    global CLUSTER_NAME
    try_fetch = os.environ.get('CLUSTER_NAME')
    if try_fetch is not None:
        CLUSTER_NAME = try_fetch
    else:
        CLUSTER_NAME = "mono-poc"

def main():
    global num_nodes, data_path 
    parser = argparse.ArgumentParser(description="Setup cluster script")
    parser.add_argument("--num_nodes", type=int,required=True)
    parser.add_argument("--data_path", required=True)
    args = parser.parse_args()
    
    num_nodes = args.num_nodes
    data_path = args.data_path

    print(f"Clearing log for {num_nodes} nodes")
    read_envs()

    script = ""
    script += f"rm -rf {data_path}/cc_ng\n"
    script += f"rm -rf {data_path}/tx_log\n"
    for i in range(1, num_nodes + 1):
        script += f"rm -rf {data_path}{i}/cc_ng\n"
        script += f"rm -rf {data_path}{i}/tx_log\n"
    print(script)
    subprocess.run([script],shell=True)

if __name__ == "__main__":
    main()