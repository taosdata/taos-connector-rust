// Copyright (c) 2022 TAOS Data, Inc.
//
// SPDX-License-Identifier: MIT
//
// Permission is hereby granted, free of charge, to any person obtaining a copy
// of this software and associated documentation files (the "Software"), to deal
// in the Software without restriction, including without limitation the rights
// to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
// copies of the Software, and to permit persons to whom the Software is
// furnished to do so, subject to the following conditions:
//
// The above copyright notice and this permission notice shall be included in
// all copies or substantial portions of the Software.
//
// THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
// IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
// FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
// AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
// LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
// OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
// SOFTWARE.

pub(super) use conf::Conf;
pub(super) use list::Topics;
pub(super) use tmq::RawTmq;

pub(super) mod tmq {
    use std::ffi::CStr;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::Arc;
    use std::time::Duration;

    use taos_query::tmq::{Assignment, VGroupId};
    use taos_query::RawError;
    use tracing::trace;

    use super::Topics;
    use crate::into_c_str::IntoCStr;
    use crate::raw::{ApiEntry, TmqApi};
    use crate::types::{tmq_resp_err_t, tmq_t, SafeTmqT};
    use crate::{RawRes, RawResult};

    /// Demand signal shared between the async take path and the poll thread.
    ///
    /// The thread calls into libtaos only while at least one take is waiting
    /// and the message queue has room, so a subscribed-but-idle consumer
    /// produces no RPC traffic at all.
    #[derive(Debug)]
    struct DemandShared {
        waiters: AtomicUsize,
        kick: flume::Sender<()>,
    }

    /// Keeps one waiting take registered with the poll thread.
    ///
    /// Created by the async receive path before taking from the message
    /// queue; dropping it (message taken or take timed out) lets the poll
    /// thread park again. Each transition kicks the thread so it re-evaluates
    /// whether to poll.
    pub struct DemandGuard {
        shared: Arc<DemandShared>,
    }

    impl DemandGuard {
        fn new(shared: &Arc<DemandShared>) -> Self {
            shared.waiters.fetch_add(1, Ordering::Relaxed);
            let _ = shared.kick.try_send(());
            Self {
                shared: shared.clone(),
            }
        }
    }

    impl Drop for DemandGuard {
        fn drop(&mut self) {
            self.shared.waiters.fetch_sub(1, Ordering::Relaxed);
            let _ = self.shared.kick.try_send(());
        }
    }

    #[derive(Debug)]
    pub struct RawTmq {
        api: Arc<ApiEntry>,
        tmq_api: Arc<TmqApi>,
        tmq_ptr: *mut tmq_t,
        timeout: i64,
        msg_sender: flume::Sender<RawResult<RawRes>>,
        msg_receiver: flume::Receiver<RawResult<RawRes>>,
        demand: Arc<DemandShared>,
        kick_receiver: Option<flume::Receiver<()>>,
        thread_handle: Option<std::thread::JoinHandle<()>>,
        stop_signal: Arc<AtomicBool>,
        supports_poll_null_check: bool,
    }

    unsafe impl Send for RawTmq {}
    unsafe impl Sync for RawTmq {}

    impl RawTmq {
        pub(crate) fn new(
            api: Arc<ApiEntry>,
            tmq_api: Arc<TmqApi>,
            tmq_ptr: *mut tmq_t,
            timeout: i64,
        ) -> Self {
            let (msg_sender, msg_receiver) = flume::bounded(1);
            let (kick_sender, kick_receiver) = flume::bounded(1);
            let supports_poll_null_check = api.ge_v3358();
            Self {
                api,
                tmq_api,
                tmq_ptr,
                timeout,
                msg_sender,
                msg_receiver,
                demand: Arc::new(DemandShared {
                    waiters: AtomicUsize::new(0),
                    kick: kick_sender,
                }),
                kick_receiver: Some(kick_receiver),
                thread_handle: None,
                stop_signal: Arc::new(AtomicBool::new(false)),
                supports_poll_null_check,
            }
        }

        fn as_ptr(&self) -> *mut tmq_t {
            self.tmq_ptr
        }

        pub(crate) fn subscribe(&mut self, topics: &Topics) -> RawResult<()> {
            let rsp = unsafe { (self.tmq_api.tmq_subscribe)(self.as_ptr(), topics.as_ptr()) };
            if rsp.is_err() {
                let str =
                    unsafe { CStr::from_ptr((self.tmq_api.tmq_err2str)(rsp)) }.to_string_lossy();
                return Err(taos_query::RawError::new(rsp.0, str));
            }
            Ok(())
        }

        pub fn err_as_str(&self, tmq_resp: tmq_resp_err_t) -> String {
            unsafe {
                CStr::from_ptr((self.tmq_api.tmq_err2str)(tmq_resp))
                    .to_string_lossy()
                    .to_string()
            }
        }

        pub fn subscription(&self) -> Topics {
            let tl = Topics::new(self.tmq_api.list_api);
            unsafe { (self.tmq_api.tmq_subscription)(self.as_ptr(), &mut tl.as_ptr()) }
                .ok_or("get topic list failed")
                .expect("get topic should always success");
            tl
        }

        pub fn commit_sync(&self, msg: RawRes) -> RawResult<()> {
            tracing::debug!("commit sync with {:?}", msg);
            unsafe { (self.tmq_api.tmq_commit_sync)(self.as_ptr(), msg.as_ptr() as _) }
                .ok_or("commit failed")
        }

        pub fn commit_offset_sync(
            &self,
            topic_name: &str,
            vgroup_id: VGroupId,
            offset: i64,
        ) -> RawResult<()> {
            if let Some(tmq_commit_offset_sync) = self.tmq_api.tmq_commit_offset_sync {
                unsafe {
                    tmq_commit_offset_sync(
                        self.as_ptr(),
                        topic_name.into_c_str().as_ptr(),
                        vgroup_id,
                        offset,
                    )
                    .ok_or("commit failed")
                }
            } else {
                unimplemented!("does not support tmq_commit_offset_sync");
            }
        }

        pub async fn commit(&self, msg: RawRes) -> RawResult<()> {
            use std::sync::mpsc::{channel, Sender};
            let (sender, rx) = channel::<RawResult<()>>();
            unsafe extern "C" fn tmq_commit_async_cb(
                _tmq: *mut tmq_t,
                resp: tmq_resp_err_t,
                param: *mut std::os::raw::c_void,
            ) {
                let offsets = resp.ok_or("commit failed").map(|_| ());
                let sender = param as *mut Sender<_>;
                let sender = Box::from_raw(sender);
                tracing::trace!("commit async callback");
                sender.send(offsets).unwrap();
            }

            unsafe {
                tracing::trace!("commit async with {:p}", msg.as_ptr());
                (self.tmq_api.tmq_commit_async)(
                    self.as_ptr(),
                    msg.as_ptr(),
                    tmq_commit_async_cb,
                    Box::into_raw(Box::new(sender)) as *mut _,
                );
            }
            rx.recv().unwrap()
        }

        pub async fn commit_offset_async(
            &self,
            topic_name: &str,
            vgroup_id: VGroupId,
            offset: i64,
        ) -> RawResult<()> {
            if let Some(tmq_commit_offset_async) = self.tmq_api.tmq_commit_offset_async {
                use std::sync::mpsc::{channel, Sender};
                let (sender, rx) = channel::<RawResult<()>>();
                unsafe extern "C" fn tmq_commit_offset_async_cb(
                    _tmq: *mut tmq_t,
                    resp: tmq_resp_err_t,
                    param: *mut std::os::raw::c_void,
                ) {
                    let offsets = resp.ok_or("commit offset failed").map(|_| ());
                    let sender = param as *mut Sender<_>;
                    let sender = Box::from_raw(sender);
                    tracing::trace!("commit offset async callback");
                    sender.send(offsets).unwrap();
                }

                unsafe {
                    tracing::trace!("commit offset async with {:p}", self.as_ptr());
                    (tmq_commit_offset_async)(
                        self.as_ptr(),
                        topic_name.into_c_str().as_ptr(),
                        vgroup_id,
                        offset,
                        tmq_commit_offset_async_cb,
                        Box::into_raw(Box::new(sender)) as *mut _,
                    );
                }
                rx.recv().unwrap()
            } else {
                unimplemented!("does not support tmq_commit_offset_async");
            }
        }

        pub fn poll_timeout(&self, timeout: i64) -> RawResult<Option<RawRes>> {
            tracing::trace!("poll next message with timeout {}", timeout);
            let res = unsafe { (self.tmq_api.tmq_consumer_poll)(self.as_ptr(), timeout) };
            if res.is_null() {
                if self.supports_poll_null_check {
                    self.api.check(res)?;
                }
                Ok(None)
            } else {
                Ok(Some(unsafe {
                    RawRes::from_ptr_unchecked(self.api.clone(), res)
                }))
            }
        }

        pub fn unsubscribe(&mut self) {
            unsafe {
                (self.tmq_api.tmq_unsubscribe)(self.as_ptr());
            }

            self.stop_signal.store(true, Ordering::Relaxed);
            // Wake the poll thread if it is parked waiting for demand.
            let _ = self.demand.kick.try_send(());

            if let Some(handle) = self.thread_handle.take() {
                let tmq_api = self.tmq_api.clone();
                let safe_tmq = SafeTmqT(self.as_ptr());
                // Results polled but never taken by the application are only
                // owned by the queue, and `RawRes` does not free itself on
                // drop. Keep a receiver alive until the poll thread exits so a
                // result it is still delivering lands in the queue instead of
                // being dropped with the channel, then free all of them before
                // closing the consumer.
                let msg_receiver = self.msg_receiver.clone();

                std::thread::spawn(move || {
                    tracing::trace!("Waiting for worker thread to finish");
                    while !handle.is_finished() {
                        match msg_receiver.recv_timeout(Duration::from_millis(100)) {
                            Ok(res) => free_undelivered(res),
                            Err(flume::RecvTimeoutError::Timeout) => {}
                            Err(flume::RecvTimeoutError::Disconnected) => break,
                        }
                    }
                    if let Err(err) = handle.join() {
                        tracing::error!("Failed to join worker thread: {err:?}");
                    }
                    msg_receiver.drain().for_each(free_undelivered);

                    let safe_tmq = safe_tmq;
                    unsafe {
                        (tmq_api.tmq_consumer_close)(safe_tmq.0);
                    }
                    tracing::trace!("tmq consumer closed successfully");
                });
            }
        }

        pub fn get_topic_assignment(&self, topic_name: &str) -> Vec<Assignment> {
            if let Some(tmq_get_topic_assignment) = self.tmq_api.tmq_get_topic_assignment {
                let mut num: i32 = 0;
                let mut pt: *mut Assignment = std::ptr::null_mut();

                let tmq_resp = unsafe {
                    tmq_get_topic_assignment(
                        self.as_ptr(),
                        topic_name.into_c_str().as_ptr(),
                        &mut pt,
                        &mut num,
                    )
                };

                if tmq_resp.is_err() || num == 0 || pt.is_null() {
                    return vec![];
                }

                let assignments = unsafe { std::slice::from_raw_parts(pt, num as usize).to_vec() };
                unsafe {
                    self.tmq_api
                        .tmq_free_assignment
                        .expect("tmq_free_assignment not found")(pt);
                };
                assignments
            } else {
                vec![]
            }
        }

        pub fn offset_seek(
            &mut self,
            topic_name: &str,
            vgroup_id: VGroupId,
            offset: i64,
        ) -> RawResult<()> {
            let tmq_resp;
            if let Some(tmq_offset_seek) = self.tmq_api.tmq_offset_seek {
                tmq_resp = unsafe {
                    tmq_offset_seek(
                        self.as_ptr(),
                        topic_name.into_c_str().as_ptr(),
                        vgroup_id,
                        offset,
                    )
                };
            } else {
                // unimplemented!("does not support tmq_offset_seek")
                return Ok(());
            }
            tracing::trace!(
                "offset_seek tmq_resp: {:?}, topic_name: {}, vgroup_id: {}, offset: {}",
                tmq_resp,
                topic_name,
                vgroup_id,
                offset
            );

            let err_str = self.err_as_str(tmq_resp);
            tracing::trace!("offset_seek tmq_resp as str: {}", err_str);

            tmq_resp.ok_or(format!("offset seek failed: {err_str}"))
        }

        pub fn committed(&self, topic_name: &str, vgroup_id: VGroupId) -> RawResult<i64> {
            let tmq_resp;
            if let Some(tmq_committed) = self.tmq_api.tmq_committed {
                tmq_resp = unsafe {
                    tmq_committed(self.as_ptr(), topic_name.into_c_str().as_ptr(), vgroup_id)
                };
            } else {
                unimplemented!("does not support tmq_committed");
            }
            tracing::trace!(
                "committed tmq_resp: {:?}, topic_name: {}, vgroup_id: {}",
                tmq_resp,
                topic_name,
                vgroup_id
            );

            if tmq_resp.0 > 0 {
                Ok(tmq_resp.0 as _)
            } else {
                let err_str = self.err_as_str(tmq_resp);
                tracing::trace!("committed tmq_resp err string: {}", err_str);

                Err(RawError::new(
                    tmq_resp.0,
                    format!("get committed failed: {err_str}"),
                ))
            }
        }

        pub fn position(&self, topic_name: &str, vgroup_id: VGroupId) -> RawResult<i64> {
            let tmq_resp;
            if let Some(tmq_position) = self.tmq_api.tmq_position {
                tmq_resp = unsafe {
                    tmq_position(self.as_ptr(), topic_name.into_c_str().as_ptr(), vgroup_id)
                };
            } else {
                unimplemented!("does not support tmq_position");
            }
            tracing::trace!(
                "position tmq_resp: {:?}, topic_name: {}, vgroup_id: {}",
                tmq_resp,
                topic_name,
                vgroup_id
            );

            if tmq_resp.0 > 0 {
                Ok(tmq_resp.0 as _)
            } else {
                let err_str = self.err_as_str(tmq_resp);
                tracing::trace!("position tmq_resp err string: {}", err_str);
                Err(RawError::new(
                    tmq_resp.0,
                    format!("get position failed: {err_str}"),
                ))
            }
        }

        pub(crate) fn spawn_thread(&mut self) {
            if self.thread_handle.is_some() {
                return;
            }

            let Some(kick_receiver) = self.kick_receiver.take() else {
                // Already spawned once (e.g. re-subscribe after unsubscribe).
                return;
            };

            trace!("Spawning worker thread to call C func `tmq_consumer_poll`");

            let msg_sender = self.msg_sender.clone();
            let demand = self.demand.clone();
            let safe_tmq = SafeTmqT(self.as_ptr());
            let tmq_api = self.tmq_api.clone();
            let api = self.api.clone();
            let timeout = self.timeout;
            let stop_signal = self.stop_signal.clone();
            let supports_poll_null_check = self.supports_poll_null_check;

            let handle = std::thread::spawn(move || {
                let safe_tmq = safe_tmq;

                while !stop_signal.load(Ordering::Relaxed) {
                    // On-demand polling: call into libtaos only while a take
                    // is waiting and the queue has room. Otherwise park until
                    // kicked (a take starts waiting, a queue slot frees, or
                    // `unsubscribe` sets the stop signal), so a
                    // subscribed-but-idle consumer issues no RPCs.
                    if demand.waiters.load(Ordering::Relaxed) == 0 || msg_sender.is_full() {
                        if kick_receiver.recv().is_err() {
                            trace!("Demand channel closed, exit thread.");
                            break;
                        }
                        continue;
                    }

                    // Poll in chunks of at most 2s to stay responsive to the
                    // stop signal. The raw timeout only sizes the chunk; take
                    // timeouts are handled by the async side.
                    let time = if timeout > 0 { timeout.min(2000) } else { 2000 };

                    trace!(
                        "Calling C func `tmq_consumer_poll` with ptr: {:?}, timeout: {}",
                        safe_tmq.0,
                        time
                    );
                    let now = std::time::Instant::now();
                    let res = unsafe { (tmq_api.tmq_consumer_poll)(safe_tmq.0, time) };
                    let elapsed = now.elapsed();
                    trace!(
                        tmq.poll.elapsed.ms = elapsed.as_millis(),
                        "C func `tmq_consumer_poll` returned a ptr: {res:?}"
                    );

                    if res.is_null() {
                        if supports_poll_null_check {
                            if let Err(err) = api.check(res) {
                                if msg_sender.send(Err(err)).is_err() {
                                    trace!("Receiver has been closed, exit thread.");
                                    break;
                                }
                            }
                        }
                        continue;
                    }

                    let raw = unsafe { RawRes::from_ptr_unchecked(api.clone(), res) };
                    // Bounded queue: block under backpressure instead of ever
                    // dropping a polled message. `send` only fails when the
                    // consumer is gone; free the result it hands back.
                    if let Err(err) = msg_sender.send(Ok(raw)) {
                        trace!("Receiver has been closed, exit thread.");
                        free_undelivered(err.into_inner());
                        break;
                    }
                }

                trace!("Worker thread stopped.");
            });

            self.thread_handle = Some(handle);
        }

        pub(crate) fn tmq(&self) -> Arc<TmqApi> {
            self.tmq_api.clone()
        }

        pub(crate) fn msg_receiver(&self) -> &flume::Receiver<RawResult<RawRes>> {
            &self.msg_receiver
        }

        /// Register a waiting take: the poll thread calls into libtaos only
        /// while at least one guard is alive. See `DemandGuard`.
        pub(crate) fn demand_guard(&self) -> DemandGuard {
            DemandGuard::new(&self.demand)
        }
    }

    impl Drop for RawTmq {
        fn drop(&mut self) {
            self.unsubscribe();
        }
    }

    /// Frees a poll result that never reached the application.
    fn free_undelivered(res: RawResult<RawRes>) {
        if let Ok(mut raw) = res {
            raw.free_result();
        }
    }

    #[cfg(test)]
    mod tests {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::Arc;
        use std::time::Duration;

        use super::{DemandGuard, DemandShared};

        fn demand_pair() -> (Arc<DemandShared>, flume::Receiver<()>) {
            let (kick, kick_rx) = flume::bounded(1);
            (
                Arc::new(DemandShared {
                    waiters: AtomicUsize::new(0),
                    kick,
                }),
                kick_rx,
            )
        }

        #[test]
        fn test_demand_guard_accounting() {
            let (shared, kick_rx) = demand_pair();
            assert_eq!(shared.waiters.load(Ordering::Relaxed), 0);
            {
                let _g1 = DemandGuard::new(&shared);
                let _g2 = DemandGuard::new(&shared);
                assert_eq!(shared.waiters.load(Ordering::Relaxed), 2);
                assert!(
                    kick_rx.try_recv().is_ok(),
                    "guard creation must kick the poll thread"
                );
            }
            assert_eq!(shared.waiters.load(Ordering::Relaxed), 0);
        }

        /// Mechanism guard for the poll thread's backpressure assumption: a
        /// bounded(1) queue blocks the producer while it is full, which is
        /// what stops the thread from fetching (and dropping) further
        /// messages.
        #[test]
        fn test_bounded_queue_backpressure() {
            let (tx, rx) = flume::bounded(1);
            tx.send(1u32).unwrap();
            let (done_tx, done_rx) = std::sync::mpsc::channel();
            let handle = std::thread::spawn(move || {
                tx.send(2u32).expect("receiver alive");
                done_tx.send(()).unwrap();
            });
            assert!(
                done_rx.recv_timeout(Duration::from_millis(200)).is_err(),
                "producer must block while the queue is full"
            );
            assert_eq!(rx.recv().unwrap(), 1);
            done_rx
                .recv_timeout(Duration::from_secs(2))
                .expect("send completes once a slot frees");
            handle.join().unwrap();
            assert_eq!(rx.recv().unwrap(), 2);
        }

        /// Mechanism guard for the poll thread's exit path: a producer
        /// blocked on a full queue is released with an error when the
        /// receiver is dropped — how the thread notices the consumer is gone.
        #[test]
        fn test_blocked_sender_fails_when_receiver_dropped() {
            let (tx, rx) = flume::bounded(1);
            tx.send(1u32).unwrap();
            let handle = std::thread::spawn(move || tx.send(2u32));
            std::thread::sleep(Duration::from_millis(100));
            drop(rx);
            assert!(handle.join().expect("producer thread panicked").is_err());
        }

        /// Results polled but never handed to the application must be freed
        /// when the consumer is dropped, otherwise every consumer dropped
        /// after a timed-out take leaks a whole poll response.
        mod lifecycle {
            use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
            use std::sync::{Arc, Mutex, MutexGuard};
            use std::time::{Duration, Instant};

            use super::super::RawTmq;
            use crate::raw::ApiEntry;
            use crate::types::{tmq_resp_err_t, tmq_t, TAOS_RES};

            static SERIAL: Mutex<()> = Mutex::new(());
            static HOLD_POLL: AtomicBool = AtomicBool::new(false);
            static RELEASE_POLL: AtomicBool = AtomicBool::new(false);
            static POLL_TIMED_OUT: AtomicBool = AtomicBool::new(false);
            static POLL_ENTERED: AtomicUsize = AtomicUsize::new(0);
            static POLLED: AtomicUsize = AtomicUsize::new(0);
            static FREED: AtomicUsize = AtomicUsize::new(0);
            static FREED_AT_CLOSE: AtomicUsize = AtomicUsize::new(0);
            static CLOSED: AtomicUsize = AtomicUsize::new(0);

            /// Mock poll. With `HOLD_POLL` set it signals `POLL_ENTERED` and
            /// blocks until the test sets `RELEASE_POLL` or the wait times out.
            unsafe extern "C" fn poll(_: *mut tmq_t, _: i64) -> *mut TAOS_RES {
                POLL_ENTERED.fetch_add(1, Ordering::SeqCst);
                if HOLD_POLL.load(Ordering::SeqCst)
                    && !wait_for(|| RELEASE_POLL.load(Ordering::SeqCst))
                {
                    POLL_TIMED_OUT.store(true, Ordering::SeqCst);
                    return std::ptr::null_mut();
                }
                POLLED.fetch_add(1, Ordering::SeqCst);
                Box::into_raw(Box::new(0u64)).cast()
            }

            unsafe extern "C" fn free_result(res: *mut TAOS_RES) {
                drop(Box::from_raw(res.cast::<u64>()));
                FREED.fetch_add(1, Ordering::SeqCst);
            }

            unsafe extern "C" fn unsubscribe(_: *mut tmq_t) -> tmq_resp_err_t {
                tmq_resp_err_t(0)
            }

            unsafe extern "C" fn close(_: *mut tmq_t) -> tmq_resp_err_t {
                FREED_AT_CLOSE.store(FREED.load(Ordering::SeqCst), Ordering::SeqCst);
                CLOSED.fetch_add(1, Ordering::SeqCst);
                tmq_resp_err_t(0)
            }

            fn fixture(hold_poll: bool) -> (MutexGuard<'static, ()>, RawTmq) {
                let serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
                HOLD_POLL.store(hold_poll, Ordering::SeqCst);
                RELEASE_POLL.store(false, Ordering::SeqCst);
                POLL_TIMED_OUT.store(false, Ordering::SeqCst);
                for counter in [&POLL_ENTERED, &POLLED, &FREED, &FREED_AT_CLOSE, &CLOSED] {
                    counter.store(0, Ordering::SeqCst);
                }

                let mut api =
                    ApiEntry::open_default().expect("libtaos is required by native driver tests");
                api.taos_free_result = free_result;
                let mut tmq_api = api.tmq.expect("libtaos without tmq support");
                tmq_api.tmq_consumer_poll = poll;
                tmq_api.tmq_unsubscribe = unsubscribe;
                tmq_api.tmq_consumer_close = close;

                let mut tmq = RawTmq::new(
                    Arc::new(api),
                    Arc::new(tmq_api),
                    std::ptr::NonNull::<tmq_t>::dangling().as_ptr(),
                    500,
                );
                tmq.spawn_thread();
                (serial, tmq)
            }

            fn wait_for(cond: impl Fn() -> bool) -> bool {
                let deadline = Instant::now() + Duration::from_secs(10);
                while !cond() {
                    if Instant::now() >= deadline {
                        return false;
                    }
                    std::thread::sleep(Duration::from_millis(10));
                }
                true
            }

            fn wait_until(what: &str, cond: impl Fn() -> bool) {
                assert!(wait_for(cond), "timed out waiting for {what}");
            }

            /// Waits for the consumer to be closed and returns how many polled
            /// results were still unfreed at that moment.
            fn unfreed_at_close() -> usize {
                wait_until("consumer close", || CLOSED.load(Ordering::SeqCst) == 1);
                let polled = POLLED.load(Ordering::SeqCst);
                assert!(polled > 0, "nothing was polled");
                polled - FREED_AT_CLOSE.load(Ordering::SeqCst)
            }

            #[test]
            fn queued_result_is_freed_on_drop() {
                let (_serial, tmq) = fixture(false);
                {
                    // A take that times out leaves the fetched result queued.
                    let _demand = tmq.demand_guard();
                    wait_until("a queued result", || tmq.msg_receiver().is_full());
                }
                drop(tmq);
                assert_eq!(unfreed_at_close(), 0);
            }

            #[test]
            fn in_flight_result_is_freed_on_drop() {
                let (_serial, tmq) = fixture(true);
                let demand = tmq.demand_guard();
                let poll_entered = wait_for(|| POLL_ENTERED.load(Ordering::SeqCst) == 1);
                // Drop the consumer while `tmq_consumer_poll` is still blocked.
                drop(tmq);
                let polled_before_release = POLLED.load(Ordering::SeqCst);
                let closed_before_release = CLOSED.load(Ordering::SeqCst);
                RELEASE_POLL.store(true, Ordering::SeqCst);
                drop(demand);

                wait_until("consumer close", || CLOSED.load(Ordering::SeqCst) == 1);
                assert!(
                    !POLL_TIMED_OUT.load(Ordering::SeqCst),
                    "timed out waiting for poll release"
                );
                assert!(poll_entered, "timed out waiting for poll entry");
                assert_eq!(polled_before_release, 0, "poll returned before release");
                assert_eq!(closed_before_release, 0, "closed while poll in flight");
                assert_eq!(POLL_ENTERED.load(Ordering::SeqCst), 1);
                assert_eq!(POLLED.load(Ordering::SeqCst), 1);
                assert_eq!(FREED_AT_CLOSE.load(Ordering::SeqCst), 1);
                assert_eq!(FREED.load(Ordering::SeqCst), 1, "freed exactly once");
            }

            #[test]
            fn delivered_result_stays_with_the_caller() {
                let (_serial, tmq) = fixture(false);
                let mut raw = {
                    let _demand = tmq.demand_guard();
                    tmq.msg_receiver()
                        .recv_timeout(Duration::from_secs(5))
                        .expect("a delivered result")
                        .expect("poll succeeded")
                };
                drop(tmq);
                assert_eq!(unfreed_at_close(), 1, "only the delivered result is live");
                raw.free_result();
                assert_eq!(FREED.load(Ordering::SeqCst), POLLED.load(Ordering::SeqCst));
            }
        }
    }
}

pub(super) mod conf {
    use std::ffi::c_void;

    use taos_query::{value_is_true, Dsn};
    use types::tmq_resp_err_t;

    use crate::raw::TmqConfApi;
    use crate::types::{tmq_conf_t, tmq_t};
    use crate::*;

    #[derive(Debug)]
    struct Settings {
        experimental_snapshot_enable: bool,
        msg_enable_batchmeta: bool,
        with_table_name: bool,
        enable_auto_commit: bool,
        auto_commit_interval_ms: Option<i32>,
    }

    impl Default for Settings {
        fn default() -> Self {
            Self {
                experimental_snapshot_enable: false,
                msg_enable_batchmeta: true,
                with_table_name: true,
                enable_auto_commit: false,
                auto_commit_interval_ms: None,
            }
        }
    }

    const TMQ_CONF_AUTO_COMMIT_INTERVAL_MS: &str = "auto.commit.interval.ms";
    const TMQ_CONF_ENABLE_AUTO_COMMIT: &str = "enable.auto.commit";
    const TMQ_CONF_EXPERIMENTAL_SNAPSHOT_ENABLE: &str = "experimental.snapshot.enable";
    const TMQ_CONF_MSG_ENABLE_BATCHMETA: &str = "msg.enable.batchmeta";
    const TMQ_CONF_WITH_TABLE_NAME: &str = "msg.with.table.name";

    const TMQ_CONF_VALUE_TRUE: &str = "true";
    const TMQ_CONF_VALUE_FALSE: &str = "false";
    const TMQ_CONF_VALUE_ONE: &str = "1";
    const TMQ_CONF_VALUE_ZERO: &str = "0";
    const TMQ_CONF_MAX_AUTO_COMMIT_INTERVAL_MS: &str = "2147483647";
    const TMQ_CONF_DEFAULT_AUTO_COMMIT_INTERVAL_MS: &str = "5000";

    /* tmq conf */
    #[derive(Debug)]
    pub struct Conf {
        api: TmqConfApi,
        ptr: *mut tmq_conf_t,
        settings: Settings,
    }

    impl Conf {
        pub(crate) fn as_ptr(&self) -> *mut tmq_conf_t {
            self.ptr
        }

        pub(crate) fn new(api: TmqConfApi) -> Self {
            Self {
                api,
                ptr: unsafe { api.new_conf() },
                settings: Settings::default(),
            }
        }

        pub(crate) fn from_dsn(dsn: &Dsn, api: TmqConfApi) -> RawResult<Self> {
            let conf = Self::new(api);
            macro_rules! _set_opt {
                ($f:ident, $c:literal) => {
                    if let Some($f) = &dsn.$f {
                        conf.set(format!("td.connect.{}", $c), format!("{}", $f))?;
                    }
                };
                ($f:ident) => {
                    if let Some($f) = &dsn.$f {
                        conf.set(format!("td.connect.{}", stringify!($c)), format!("{}", $f))?;
                    }
                };
            }

            _set_opt!(username, "user");
            _set_opt!(password, "pass");
            _set_opt!(subject, "db");

            if let Some(addr) = dsn.addresses.first() {
                if let Some(host) = addr.host.as_ref() {
                    conf.set("td.connect.ip", host)?;
                }
                if let Some(port) = addr.port.as_ref() {
                    conf.set("td.connect.port", format!("{port}"))?;
                }
            }

            // todo: do explicitly param name filter.
            conf.with(dsn.params.iter().filter(|(k, _)| k.contains('.')))
        }

        pub(crate) fn with<K: AsRef<str>, V: AsRef<str>>(
            mut self,
            iter: impl Iterator<Item = (K, V)>,
        ) -> RawResult<Self> {
            for (k, v) in iter {
                match k.as_ref() {
                    "auto.commit.interval.ms" => {
                        self.settings.auto_commit_interval_ms =
                            v.as_ref().parse().ok().filter(|&x| x > 0);
                    }
                    "msg.enable.batchmeta" => {
                        self.settings.msg_enable_batchmeta = value_is_true(v.as_ref());
                    }
                    "enable.auto.commit" => {
                        self.settings.enable_auto_commit = value_is_true(v.as_ref());
                    }
                    "experimental.snapshot.enable" => {
                        self.settings.experimental_snapshot_enable = value_is_true(v.as_ref());
                    }
                    "msg.with.table.name" => {
                        self.settings.with_table_name = value_is_true(v.as_ref());
                    }
                    _ => {
                        self.set(k, v)?;
                    }
                };
            }
            Ok(self)
        }

        fn set<K: AsRef<str>, V: AsRef<str>>(&self, key: K, value: V) -> RawResult<&Self> {
            tracing::info!(
                "set {}={}",
                key.as_ref(),
                match key.as_ref() {
                    "td.connect.pass" | "td.connect.token" => "[REDACTED]",
                    _ => value.as_ref(),
                }
            );
            unsafe {
                self.api
                    .set_conf(self.as_ptr(), key.as_ref(), value.as_ref())
            }
            .map(|_| self)
        }

        pub(crate) fn build(&self) -> RawResult<*mut tmq_t> {
            if self.settings.enable_auto_commit {
                self.set(TMQ_CONF_ENABLE_AUTO_COMMIT, TMQ_CONF_VALUE_TRUE)?;
                if let Some(ms) = self.settings.auto_commit_interval_ms {
                    self.set(TMQ_CONF_AUTO_COMMIT_INTERVAL_MS, ms.to_string())?;
                } else {
                    self.set(
                        TMQ_CONF_AUTO_COMMIT_INTERVAL_MS,
                        TMQ_CONF_DEFAULT_AUTO_COMMIT_INTERVAL_MS,
                    )?;
                }
                // Safety: auto commit callback is called by C function.
                #[no_mangle]
                unsafe extern "C" fn auto_commit_callback_by_rust(
                    _tmq: *mut tmq_t,
                    resp: tmq_resp_err_t,
                    _param: *mut c_void,
                ) {
                    tracing::trace!(ok = resp.is_ok(), "auto commit callback is called");
                }
                unsafe {
                    self.api.auto_commit_cb(
                        self.as_ptr(),
                        auto_commit_callback_by_rust,
                        std::ptr::null_mut(),
                    );
                }
            } else {
                self.set(TMQ_CONF_ENABLE_AUTO_COMMIT, TMQ_CONF_VALUE_FALSE)?;
                self.set(
                    TMQ_CONF_AUTO_COMMIT_INTERVAL_MS,
                    TMQ_CONF_MAX_AUTO_COMMIT_INTERVAL_MS,
                )?;
            }
            if self.settings.experimental_snapshot_enable {
                self.set(TMQ_CONF_EXPERIMENTAL_SNAPSHOT_ENABLE, TMQ_CONF_VALUE_TRUE)?;
            } else {
                self.set(TMQ_CONF_EXPERIMENTAL_SNAPSHOT_ENABLE, TMQ_CONF_VALUE_FALSE)?;
            }
            if self.settings.msg_enable_batchmeta {
                self.set(TMQ_CONF_MSG_ENABLE_BATCHMETA, TMQ_CONF_VALUE_ONE)?;
            } else {
                self.set(TMQ_CONF_MSG_ENABLE_BATCHMETA, TMQ_CONF_VALUE_ZERO)?;
            }
            if self.settings.with_table_name {
                self.set(TMQ_CONF_WITH_TABLE_NAME, TMQ_CONF_VALUE_TRUE)?;
            } else {
                self.set(TMQ_CONF_WITH_TABLE_NAME, TMQ_CONF_VALUE_FALSE)?;
            }

            unsafe { self.api.new_consumer(self.as_ptr()) }
        }
    }

    impl Drop for Conf {
        fn drop(&mut self) {
            unsafe { self.api.destroy_conf(self.as_ptr()) };
        }
    }
}

pub(super) mod list {
    use std::ffi::CStr;
    use std::os::raw::c_char;

    use taos_query::prelude::RawResult;

    use crate::into_c_str::IntoCStr;
    use crate::raw::TmqListApi;
    use crate::types::tmq_list_t;

    #[derive(Debug)]
    pub struct Topics {
        api: TmqListApi,
        ptr: *mut tmq_list_t,
    }

    impl Topics {
        pub(super) fn as_ptr(&self) -> *mut tmq_list_t {
            self.ptr
        }

        pub(crate) fn new(api: TmqListApi) -> Self {
            Self {
                api,
                ptr: unsafe { api.new_list() },
            }
        }

        pub(crate) fn from_topics<'a, T: IntoCStr<'a>>(
            api: TmqListApi,
            topics: impl IntoIterator<Item = T>,
        ) -> RawResult<Self> {
            let ptr = unsafe { api.new_list_from_cstr(topics)? };
            Ok(Self { api, ptr })
        }

        pub fn iter(&self) -> Iter<'_> {
            let inner = self.api.as_c_str_slice(self.as_ptr());
            let len = inner.len();
            Iter {
                len,
                inner,
                index: 0,
            }
        }

        pub fn to_strings(&self) -> Vec<String> {
            self.iter().map(|s| s.to_string()).collect()
        }
    }

    impl<'a> IntoIterator for &'a Topics {
        type Item = &'a str;

        type IntoIter = Iter<'a>;

        fn into_iter(self) -> Self::IntoIter {
            self.iter()
        }
    }

    pub struct Iter<'a> {
        inner: &'a [*mut c_char],
        len: usize,
        index: usize,
    }

    impl<'a> Iterator for Iter<'a> {
        type Item = &'a str;

        fn next(&mut self) -> Option<Self::Item> {
            self.inner
                .get(self.index)
                .map(|ptr| {
                    unsafe { CStr::from_ptr(*ptr) }
                        .to_str()
                        .expect("topic name must be valid utf8 str")
                })
                .inspect(|_| {
                    self.index += 1;
                })
        }
    }

    impl ExactSizeIterator for Iter<'_> {
        fn len(&self) -> usize {
            self.len.saturating_sub(self.index)
        }
    }

    // todo: tmq_list_destroy cause double free error.
    impl Drop for Topics {
        fn drop(&mut self) {
            unsafe {
                self.api.destroy_list(self.as_ptr());
            }
        }
    }
}
