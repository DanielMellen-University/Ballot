use ballot::{
    sim_network::{Message, SendOutcome, SimNetwork},
    types::NodeId,
};

fn scenario(seed: u64) -> (Vec<SendOutcome>, Vec<(u64, Message<u32>)>) {
    let (a, b, c) = (NodeId::new(1), NodeId::new(2), NodeId::new(3));
    let mut net = SimNetwork::new(seed);
    assert!(net.set_drop_per_thousand(130));
    assert!(net.set_delay_range(0, 4));
    net.set_reorder_same_tick(true);
    let mut sends = Vec::new();
    let mut deliveries = Vec::new();
    for tick in 0..40 {
        match tick {
            7 => net.set_partition(&[a, b], &[c], true),
            15 => net.set_partition(&[a, b], &[c], false),
            _ => (),
        }
        if tick < 35 {
            sends.push(net.send(a, b, tick * 2));
            sends.push(net.send(c, a, tick * 2 + 1));
        }
        while let Some(message) = net.pop_ready() {
            deliveries.push((net.now(), message));
        }
        assert!(net.advance(1));
    }
    (sends, deliveries)
}

#[test]
fn replay_matches_loss_and_delivery_order_for_the_same_seed() {
    let first = scenario(42);
    for _ in 0..4 {
        assert_eq!(scenario(42), first);
    }
    assert_ne!(scenario(43).1, first.1);
    assert!(first.0.contains(&SendOutcome::Dropped));
    assert!((1..70).contains(&first.1.len()));
    assert!(first.1.windows(2).all(|pair| pair[0].0 <= pair[1].0));
}

#[test]
fn send_time_overflow_does_not_queue_a_message() {
    let mut net = SimNetwork::new(42);
    let node = NodeId::new(1);
    assert!(net.advance(u64::MAX));
    net.set_delay(1);
    assert_eq!(net.send(node, node, 0), SendOutcome::CapacityExceeded);
    assert!(net.pop_ready().is_none());
    net.set_delay(0);
    assert_eq!(net.send(node, node, 1), SendOutcome::Queued);
    assert_eq!(net.pop_ready().unwrap().payload, 1);
}
