use crate::cmdline::CLUSTER_TOPOLOGY;

fn write_topology() -> Result<(), &'static str> {
    let topology = CLUSTER_TOPOLOGY
        .get()
        .ok_or("Couldn't get topology while writing")?
        .lock()
        .map_err(|_| "Couldn't lock topology while writing")?;

    let json_topology = topology.to_json();
    Ok(())
}
