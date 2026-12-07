//! Pod-level tiered concurrency limiter for memory-heavy document and image work.
//!
//! Runtime worker pods share one cgroup memory ceiling across isolated document
//! parsing, PDF/Office rendering, and large image decoding. One large slot
//! serves inputs above 32 MiB (or large decode buffers) while one small slot
//! serves smaller tasks; small tasks prefer the small slot and may borrow an
//! idle large slot, whereas large tasks never occupy the small slot.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex, OnceLock};
use tokio::sync::oneshot;

/// Inputs strictly larger than 32 MiB bypass in-memory caches and must run in
/// the single large compute slot.
pub const HEAVY_COMPUTE_LARGE_INPUT_THRESHOLD_BYTES: u64 = 32 * 1024 * 1024;

#[derive(Debug, Copy, Clone, Eq, PartialEq)]
pub enum HeavyComputeClass {
    Small,
    Large,
}

impl HeavyComputeClass {
    #[must_use]
    pub const fn for_input_bytes(input_bytes: u64) -> Self {
        if input_bytes > HEAVY_COMPUTE_LARGE_INPUT_THRESHOLD_BYTES {
            Self::Large
        } else {
            Self::Small
        }
    }
}

/// Scheduling priority for heavy-compute work.
///
/// Foreground tasks always preempt background waiters, and background work is
/// capped to at most one active slot so the remaining slot stays available for
/// interactive foreground Runs.
#[derive(Debug, Copy, Clone, Eq, PartialEq, Default)]
pub enum HeavyComputePriority {
    #[default]
    Foreground,
    Background,
}

#[derive(Debug, Copy, Clone, Eq, PartialEq)]
enum Slot {
    Small,
    Large,
}

struct State {
    small_free: usize,
    large_free: usize,
    background_active: usize,
    max_background: usize,
    small_fg_waiters: VecDeque<oneshot::Sender<HeavyComputePermit>>,
    large_fg_waiters: VecDeque<oneshot::Sender<HeavyComputePermit>>,
    small_bg_waiters: VecDeque<oneshot::Sender<HeavyComputePermit>>,
    large_bg_waiters: VecDeque<oneshot::Sender<HeavyComputePermit>>,
}

impl State {
    fn pop_next_grant(
        &mut self,
    ) -> Option<(
        oneshot::Sender<HeavyComputePermit>,
        Slot,
        HeavyComputePriority,
    )> {
        if self.large_free > 0
            && let Some(waiter) = self.large_fg_waiters.pop_front()
        {
            self.large_free -= 1;
            return Some((waiter, Slot::Large, HeavyComputePriority::Foreground));
        }
        if self.small_free > 0
            && let Some(waiter) = self.small_fg_waiters.pop_front()
        {
            self.small_free -= 1;
            return Some((waiter, Slot::Small, HeavyComputePriority::Foreground));
        }
        if self.large_free > 0
            && let Some(waiter) = self.small_fg_waiters.pop_front()
        {
            self.large_free -= 1;
            return Some((waiter, Slot::Large, HeavyComputePriority::Foreground));
        }
        if self.background_active < self.max_background {
            if self.large_free > 0
                && let Some(waiter) = self.large_bg_waiters.pop_front()
            {
                self.large_free -= 1;
                self.background_active += 1;
                return Some((waiter, Slot::Large, HeavyComputePriority::Background));
            }
            if self.small_free > 0
                && let Some(waiter) = self.small_bg_waiters.pop_front()
            {
                self.small_free -= 1;
                self.background_active += 1;
                return Some((waiter, Slot::Small, HeavyComputePriority::Background));
            }
            if self.large_free > 0
                && let Some(waiter) = self.small_bg_waiters.pop_front()
            {
                self.large_free -= 1;
                self.background_active += 1;
                return Some((waiter, Slot::Large, HeavyComputePriority::Background));
            }
        }
        None
    }

    fn return_slot(&mut self, slot: Slot, priority: HeavyComputePriority) {
        match slot {
            Slot::Small => self.small_free += 1,
            Slot::Large => self.large_free += 1,
        }
        if priority == HeavyComputePriority::Background {
            self.background_active = self.background_active.saturating_sub(1);
        }
    }
}

struct Inner {
    state: Mutex<State>,
}

impl Inner {
    fn release(self: &Arc<Self>, slot: Slot, priority: HeavyComputePriority) {
        {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            state.return_slot(slot, priority);
        }
        self.drain_ready_waiters();
    }

    fn drain_ready_waiters(self: &Arc<Self>) {
        loop {
            let next = {
                let mut state = self
                    .state
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                state.pop_next_grant()
            };
            let Some((waiter, slot, priority)) = next else {
                return;
            };
            let permit = HeavyComputePermit {
                inner: Arc::clone(self),
                slot: Some(slot),
                priority,
            };
            if let Err(mut unconsumed) = waiter.send(permit) {
                // Take the slot before drop so we do not recurse back into release().
                if let Some(returned_slot) = unconsumed.slot.take() {
                    let mut state = self
                        .state
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    state.return_slot(returned_slot, unconsumed.priority);
                }
            }
        }
    }
}

/// Process-scoped two-tier semaphore: 1 small slot + 1 large slot by default.
#[derive(Clone)]
pub struct HeavyComputeLimiter {
    inner: Arc<Inner>,
}

impl std::fmt::Debug for HeavyComputeLimiter {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("HeavyComputeLimiter")
            .finish_non_exhaustive()
    }
}

impl Default for HeavyComputeLimiter {
    fn default() -> Self {
        Self::new(1, 1)
    }
}

impl HeavyComputeLimiter {
    #[must_use]
    pub(crate) fn new(small_slots: usize, large_slots: usize) -> Self {
        assert!(small_slots > 0 && large_slots > 0);
        // Reserve at least one slot for foreground work when both tiers exist.
        let max_background = (small_slots + large_slots).saturating_sub(1).max(1);
        Self {
            inner: Arc::new(Inner {
                state: Mutex::new(State {
                    small_free: small_slots,
                    large_free: large_slots,
                    background_active: 0,
                    max_background,
                    small_fg_waiters: VecDeque::new(),
                    large_fg_waiters: VecDeque::new(),
                    small_bg_waiters: VecDeque::new(),
                    large_bg_waiters: VecDeque::new(),
                }),
            }),
        }
    }

    /// Shared limiter for the current host process (Pod).
    #[must_use]
    pub fn global() -> &'static Self {
        static GLOBAL: OnceLock<HeavyComputeLimiter> = OnceLock::new();
        GLOBAL.get_or_init(Self::default)
    }

    pub async fn acquire_for_bytes(&self, input_bytes: u64) -> HeavyComputePermit {
        self.acquire_with_priority(
            HeavyComputeClass::for_input_bytes(input_bytes),
            HeavyComputePriority::Foreground,
        )
        .await
    }

    pub async fn acquire_for_bytes_with_priority(
        &self,
        input_bytes: u64,
        priority: HeavyComputePriority,
    ) -> HeavyComputePermit {
        self.acquire_with_priority(HeavyComputeClass::for_input_bytes(input_bytes), priority)
            .await
    }

    pub async fn acquire(&self, class: HeavyComputeClass) -> HeavyComputePermit {
        self.acquire_with_priority(class, HeavyComputePriority::Foreground)
            .await
    }

    pub async fn acquire_with_priority(
        &self,
        class: HeavyComputeClass,
        priority: HeavyComputePriority,
    ) -> HeavyComputePermit {
        let receiver = {
            let mut state = self
                .inner
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            match (class, priority) {
                (HeavyComputeClass::Small, HeavyComputePriority::Foreground) => {
                    if state.small_free > 0 {
                        state.small_free -= 1;
                        return HeavyComputePermit {
                            inner: Arc::clone(&self.inner),
                            slot: Some(Slot::Small),
                            priority,
                        };
                    }
                    if state.large_free > 0 {
                        state.large_free -= 1;
                        return HeavyComputePermit {
                            inner: Arc::clone(&self.inner),
                            slot: Some(Slot::Large),
                            priority,
                        };
                    }
                    state.small_fg_waiters.retain(|waiter| !waiter.is_closed());
                    let (sender, receiver) = oneshot::channel();
                    state.small_fg_waiters.push_back(sender);
                    receiver
                }
                (HeavyComputeClass::Large, HeavyComputePriority::Foreground) => {
                    if state.large_free > 0 {
                        state.large_free -= 1;
                        return HeavyComputePermit {
                            inner: Arc::clone(&self.inner),
                            slot: Some(Slot::Large),
                            priority,
                        };
                    }
                    state.large_fg_waiters.retain(|waiter| !waiter.is_closed());
                    let (sender, receiver) = oneshot::channel();
                    state.large_fg_waiters.push_back(sender);
                    receiver
                }
                (HeavyComputeClass::Small, HeavyComputePriority::Background) => {
                    if state.background_active < state.max_background
                        && state.small_fg_waiters.is_empty()
                    {
                        if state.small_free > 0 {
                            state.small_free -= 1;
                            state.background_active += 1;
                            return HeavyComputePermit {
                                inner: Arc::clone(&self.inner),
                                slot: Some(Slot::Small),
                                priority,
                            };
                        }
                        if state.large_free > 0 && state.large_fg_waiters.is_empty() {
                            state.large_free -= 1;
                            state.background_active += 1;
                            return HeavyComputePermit {
                                inner: Arc::clone(&self.inner),
                                slot: Some(Slot::Large),
                                priority,
                            };
                        }
                    }
                    state.small_bg_waiters.retain(|waiter| !waiter.is_closed());
                    let (sender, receiver) = oneshot::channel();
                    state.small_bg_waiters.push_back(sender);
                    receiver
                }
                (HeavyComputeClass::Large, HeavyComputePriority::Background) => {
                    if state.background_active < state.max_background
                        && state.large_fg_waiters.is_empty()
                        && state.large_free > 0
                    {
                        state.large_free -= 1;
                        state.background_active += 1;
                        return HeavyComputePermit {
                            inner: Arc::clone(&self.inner),
                            slot: Some(Slot::Large),
                            priority,
                        };
                    }
                    state.large_bg_waiters.retain(|waiter| !waiter.is_closed());
                    let (sender, receiver) = oneshot::channel();
                    state.large_bg_waiters.push_back(sender);
                    receiver
                }
            }
        };
        receiver
            .await
            .expect("limiter retains sender until a permit is delivered")
    }
}

#[must_use]
pub struct HeavyComputePermit {
    inner: Arc<Inner>,
    slot: Option<Slot>,
    priority: HeavyComputePriority,
}

impl std::fmt::Debug for HeavyComputePermit {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("HeavyComputePermit")
            .field("uses_large_slot", &self.uses_large_slot())
            .field("priority", &self.priority)
            .finish()
    }
}

impl HeavyComputePermit {
    #[must_use]
    pub const fn uses_large_slot(&self) -> bool {
        matches!(self.slot, Some(Slot::Large))
    }

    #[must_use]
    pub const fn priority(&self) -> HeavyComputePriority {
        self.priority
    }
}

impl Drop for HeavyComputePermit {
    fn drop(&mut self) {
        if let Some(slot) = self.slot.take() {
            self.inner.release(slot, self.priority);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[tokio::test]
    async fn small_task_prefers_small_slot_and_borrows_large_slot_only_when_needed() {
        let limiter = HeavyComputeLimiter::default();

        let first_small = limiter
            .acquire_for_bytes(HEAVY_COMPUTE_LARGE_INPUT_THRESHOLD_BYTES)
            .await;
        assert!(!first_small.uses_large_slot());

        let large = limiter
            .acquire_for_bytes(HEAVY_COMPUTE_LARGE_INPUT_THRESHOLD_BYTES + 1)
            .await;
        assert!(large.uses_large_slot());
        drop(large);

        let borrowed_small = limiter.acquire(HeavyComputeClass::Small).await;
        assert!(borrowed_small.uses_large_slot());

        let mut third = tokio::spawn({
            let limiter = limiter.clone();
            async move { limiter.acquire(HeavyComputeClass::Small).await }
        });
        assert!(
            tokio::time::timeout(Duration::from_millis(25), &mut third)
                .await
                .is_err()
        );

        drop(first_small);
        let third_permit = tokio::time::timeout(Duration::from_secs(1), third)
            .await
            .expect("released small slot wakes queued small task")
            .expect("join");
        assert!(!third_permit.uses_large_slot());
    }

    #[tokio::test]
    async fn large_task_never_takes_small_slot_and_outprioritizes_small_waiters_on_large_slot() {
        let limiter = HeavyComputeLimiter::default();
        let small_slot = limiter.acquire(HeavyComputeClass::Small).await;
        let borrowed_large = limiter.acquire(HeavyComputeClass::Small).await;
        assert!(!small_slot.uses_large_slot());
        assert!(borrowed_large.uses_large_slot());

        let (large_queued_tx, large_queued_rx) = oneshot::channel();
        let mut waiting_large = tokio::spawn({
            let limiter = limiter.clone();
            async move {
                let future = limiter.acquire(HeavyComputeClass::Large);
                tokio::pin!(future);
                tokio::select! {
                    biased;
                    permit = &mut future => return permit,
                    () = async {} => {}
                }
                let _ = large_queued_tx.send(());
                future.await
            }
        });
        large_queued_rx.await.expect("large task registered");

        drop(small_slot);
        assert!(
            tokio::time::timeout(Duration::from_millis(25), &mut waiting_large)
                .await
                .is_err()
        );

        let small_again = limiter.acquire(HeavyComputeClass::Small).await;
        assert!(!small_again.uses_large_slot());

        let (small_queued_tx, small_queued_rx) = oneshot::channel();
        let mut waiting_small = tokio::spawn({
            let limiter = limiter.clone();
            async move {
                let future = limiter.acquire(HeavyComputeClass::Small);
                tokio::pin!(future);
                tokio::select! {
                    biased;
                    permit = &mut future => return permit,
                    () = async {} => {}
                }
                let _ = small_queued_tx.send(());
                future.await
            }
        });
        small_queued_rx.await.expect("small task registered");

        drop(borrowed_large);
        let large_permit = tokio::time::timeout(Duration::from_secs(1), waiting_large)
            .await
            .expect("large task wakes on large slot release")
            .expect("join");
        assert!(large_permit.uses_large_slot());
        assert!(
            tokio::time::timeout(Duration::from_millis(25), &mut waiting_small)
                .await
                .is_err()
        );

        drop(large_permit);
        let small_borrowed = tokio::time::timeout(Duration::from_secs(1), waiting_small)
            .await
            .expect("small waiter borrows freed large slot")
            .expect("join");
        assert!(small_borrowed.uses_large_slot());
    }

    #[tokio::test]
    async fn cancelled_waiters_never_leak_slots() {
        let limiter = HeavyComputeLimiter::default();
        let first = limiter.acquire(HeavyComputeClass::Small).await;
        let second = limiter.acquire(HeavyComputeClass::Large).await;

        let cancelled_large = tokio::spawn({
            let limiter = limiter.clone();
            async move { limiter.acquire(HeavyComputeClass::Large).await }
        });
        let cancelled_small = tokio::spawn({
            let limiter = limiter.clone();
            async move { limiter.acquire(HeavyComputeClass::Small).await }
        });
        tokio::task::yield_now().await;
        cancelled_large.abort();
        cancelled_small.abort();
        let _ = cancelled_large.await;
        let _ = cancelled_small.await;

        drop(first);
        drop(second);

        let reacquired_small = tokio::time::timeout(
            Duration::from_secs(1),
            limiter.acquire(HeavyComputeClass::Small),
        )
        .await
        .expect("small slot was not leaked");
        let reacquired_large = tokio::time::timeout(
            Duration::from_secs(1),
            limiter.acquire(HeavyComputeClass::Large),
        )
        .await
        .expect("large slot was not leaked");
        assert!(!reacquired_small.uses_large_slot());
        assert!(reacquired_large.uses_large_slot());
    }

    #[tokio::test]
    async fn background_never_consumes_all_slots_and_foreground_preempts_background_waiters() {
        let limiter = HeavyComputeLimiter::default();

        // First background task takes the small slot; second background task must
        // wait so the large slot stays open for interactive foreground work.
        let bg1 = limiter
            .acquire_with_priority(HeavyComputeClass::Small, HeavyComputePriority::Background)
            .await;
        assert!(!bg1.uses_large_slot());
        assert_eq!(bg1.priority(), HeavyComputePriority::Background);

        let (bg2_queued_tx, bg2_queued_rx) = oneshot::channel();
        let mut bg2 = tokio::spawn({
            let limiter = limiter.clone();
            async move {
                let fut = limiter.acquire_with_priority(
                    HeavyComputeClass::Small,
                    HeavyComputePriority::Background,
                );
                tokio::pin!(fut);
                tokio::select! {
                    biased;
                    permit = &mut fut => return permit,
                    () = async {} => {}
                }
                let _ = bg2_queued_tx.send(());
                fut.await
            }
        });
        bg2_queued_rx.await.expect("bg2 registered");
        assert!(
            tokio::time::timeout(Duration::from_millis(25), &mut bg2)
                .await
                .is_err(),
            "second background task must not take the reserved foreground slot"
        );

        // Foreground acquires the remaining slot immediately even with bg2 queued.
        let fg1 = tokio::time::timeout(
            Duration::from_millis(100),
            limiter
                .acquire_with_priority(HeavyComputeClass::Small, HeavyComputePriority::Foreground),
        )
        .await
        .expect("foreground acquires immediately while background is active");
        assert!(fg1.uses_large_slot());

        // Queue another foreground waiter behind bg2; releasing bg1 must wake fg2 first.
        let (fg2_queued_tx, fg2_queued_rx) = oneshot::channel();
        let fg2 = tokio::spawn({
            let limiter = limiter.clone();
            async move {
                let fut = limiter.acquire_with_priority(
                    HeavyComputeClass::Small,
                    HeavyComputePriority::Foreground,
                );
                tokio::pin!(fut);
                tokio::select! {
                    biased;
                    permit = &mut fut => return permit,
                    () = async {} => {}
                }
                let _ = fg2_queued_tx.send(());
                fut.await
            }
        });
        fg2_queued_rx.await.expect("fg2 registered");

        drop(bg1);
        let fg2_permit = tokio::time::timeout(Duration::from_secs(1), fg2)
            .await
            .expect("foreground waiter preempts earlier background waiter")
            .expect("join fg2");
        assert!(!fg2_permit.uses_large_slot());
        assert!(
            tokio::time::timeout(Duration::from_millis(25), &mut bg2)
                .await
                .is_err(),
            "bg2 still waits while both slots hold foreground work"
        );

        drop(fg1);
        drop(fg2_permit);
        let bg2_permit = tokio::time::timeout(Duration::from_secs(1), bg2)
            .await
            .expect("bg2 wakes once foreground releases")
            .expect("join bg2");
        assert_eq!(bg2_permit.priority(), HeavyComputePriority::Background);
    }
}
