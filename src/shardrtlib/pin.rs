use std::thread;
use std::time::Duration;

pub fn pin_current_to_core(primary_id: usize) {
    let core_id = core_affinity::CoreId { id: primary_id };
    let res = core_affinity::set_for_current(core_id);

    if !res {
        eprintln!("Failed to pin thread to CPU {}", primary_id);
    } else {
        println!("Pinned thread to CPU {}", primary_id);
        thread::sleep(Duration::from_secs(2));
    }
}
