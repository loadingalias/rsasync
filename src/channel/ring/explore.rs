//! The named risk: a send takes the position of the next lap before the receive ended its use of the slot, and
//! then two threads use its value at the same time.

use super::Ring;
use crate::sync::Arc;

#[test]
fn a_send_waits_until_the_receive_of_the_lap_before_it_left_the_slot() {
    let mut model = loom::model::Builder::new();
    model.preemption_bound = Some(3);
    model.check(|| {
        let ring = Arc::new(Ring::new(1, 1).unwrap());
        assert_eq!(ring.send(&mut Some(1)), Ok(()));
        let other = Arc::clone(&ring);
        let receiver = loom::thread::spawn(move || other.receive());
        let sent = ring.send(&mut Some(2));
        assert_eq!(receiver.join().unwrap(), Ok(1));
        assert_eq!(ring.receive(), sent.map(|()| 2));
    });
}
