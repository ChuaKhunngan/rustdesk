use std::{
    collections::HashMap,
    time::{Duration, Instant},
};

const MAX_QUEUE_AGE: Duration = Duration::from_millis(180);
const REFRESH_INTERVAL: Duration = Duration::from_secs(1);

#[derive(Default)]
pub(super) struct VideoDeadline {
    waiting: HashMap<usize, Instant>,
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum Decision {
    Send,
    Drop,
    Refresh,
}

impl VideoDeadline {
    pub(super) fn check(
        &mut self,
        display: usize,
        keyframe: bool,
        queued_at: Instant,
        now: Instant,
    ) -> Decision {
        if now.saturating_duration_since(queued_at) < MAX_QUEUE_AGE {
            if keyframe {
                self.waiting.remove(&display);
                return Decision::Send;
            }
            if !self.waiting.contains_key(&display) {
                return Decision::Send;
            }
        }

        match self.waiting.get_mut(&display) {
            Some(last) if now.saturating_duration_since(*last) < REFRESH_INTERVAL => Decision::Drop,
            Some(last) => {
                *last = now;
                Decision::Refresh
            }
            None => {
                self.waiting.insert(display, now);
                Decision::Refresh
            }
        }
    }

    pub(super) fn clear(&mut self, display: usize) {
        self.waiting.remove(&display);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn expired_reference_drops_dependents_until_a_fresh_keyframe() {
        let mut gate = VideoDeadline::default();
        let old = Instant::now();
        let now = old + MAX_QUEUE_AGE;
        assert_eq!(gate.check(0, false, old, now), Decision::Refresh);
        assert_eq!(gate.check(0, true, old, now), Decision::Drop);
        assert_eq!(gate.check(0, false, now, now), Decision::Drop);
        assert_eq!(gate.check(1, false, now, now), Decision::Send);
        let later = now + REFRESH_INTERVAL;
        assert_eq!(gate.check(0, false, later, later), Decision::Refresh);
        assert_eq!(gate.check(0, true, later, later), Decision::Send);
        assert_eq!(gate.check(0, false, later, later), Decision::Send);
    }
}
