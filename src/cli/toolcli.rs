mod connectnode;
use std::net::SocketAddr;

use clap::{Parser, Subcommand};

#[derive(Parser, Debug)]
#[command(name = "shunyakv-cli")]
#[command(version)]
#[command(about = "ShunyaKV cluster management CLI")]
struct ToolCli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand, Debug)]
enum Commands {
    Cluster {
        #[command(subcommand)]
        command: ClusterCommand,
    },
}

#[derive(Subcommand, Debug)]
enum ClusterCommand {
    //Create a new cluster
    Create {
        #[arg(required = true)]
        nodes: Vec<String>,
    },

    // Add a new node to existing cluster
    Add {
        #[arg(long)]
        seed: String,

        #[arg(long)]
        node: String,
    },

    //Show cluster topology
    Shards {
        #[arg(long)]
        node: String,
    },

    //Rebalance
    Rebalance {
        #[arg(long)]
        seed: String,
    },
}

#[derive(Debug)]
struct PeerNode {
    addr: SocketAddr,
    max_memory: usize,
    shard_count: usize,
    key_slot: KeySlot,
}

#[derive(Default, Debug)]
struct KeySlot {
    start: usize,
    end: usize,
}

fn main() {
    let cli = ToolCli::parse();
    match cli.command {
        Commands::Cluster { command } => match command {
            ClusterCommand::Create { nodes } => {
                cluster_create(nodes);
            }

            ClusterCommand::Add { seed, node } => {
                cluster_add(seed, node);
            }

            ClusterCommand::Shards { node } => {
                cluster_shards(node);
            }

            ClusterCommand::Rebalance { seed } => {
                cluster_rebalance(seed);
            }
        },
    }
}

fn cluster_create(nodes: Vec<String>) {
    println!("Creating cluster using:");
    let addresses = nodes
        .into_iter()
        .map(|node| node.parse().expect("Failed to parse socket address"))
        .collect();
    let peers = tokio_uring::start(connectnode::verify_node(addresses))
        .expect("Failed to connect to one or more nodes");
    for peer in peers {
        println!("{:?}", peer);
    }

    // TODO:
    // 1. connect to all nodes
    // 2. verify health
    // 3. fetch node metadata
    // 4. validate compatibility
    // 5. calculate slot allocation
    // 6. create topology
    // 7. push topology to every node
}

fn cluster_add(seed: String, node: String) {
    println!("Adding node {node} using cluster seed {seed}");

    // TODO:
    // 1. connect to seed
    // 2. fetch existing topology
    // 3. connect to new node
    // 4. validate new node
    // 5. add node to topology
    // 6. later: reshard
}

fn cluster_shards(node: String) {
    println!("Fetching cluster topology from {node}");

    // TODO:
    // send CLUSTER SHARDS
}

fn cluster_rebalance(seed: String) {
    println!("Rebalancing cluster using seed {seed}");

    // TODO:
    // calculate desired slot distribution
    // migrate slots
}
