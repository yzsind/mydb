//! Scheduling hints for query workers and background maintenance.

#[cfg(target_os = "macos")]
fn macos_query_qos(
    priority: crate::util::workload::Priority,
    competing: bool,
) -> (libc::qos_class_t, i32) {
    use crate::util::workload::Priority;
    // BACKGROUND also throttles disk I/O and favors efficiency cores. A
    // transient admission competitor must not impose that policy for an
    // entire foreground scan or on helpers inheriting the parent's QoS.
    // Preserve CPU ordering within DEFAULT without changing the I/O class.
    match priority {
        Priority::High => (libc::qos_class_t::QOS_CLASS_USER_INITIATED, 0),
        Priority::Normal => (libc::qos_class_t::QOS_CLASS_DEFAULT, 0),
        Priority::Low => (
            libc::qos_class_t::QOS_CLASS_DEFAULT,
            if competing { -5 } else { 0 },
        ),
    }
}

/// Apply a cost class only to a newly created query helper. Reused blocking
/// workers and connection reactors must never use this API: Linux cannot
/// reliably raise an unprivileged thread's niceness back after a LOW task.
pub(crate) fn set_native_query_priority(priority: crate::util::workload::Priority) {
    #[cfg(not(target_os = "macos"))]
    use crate::util::workload::Priority;
    let competing = crate::util::workload::higher_priority_demand(priority);
    #[cfg(not(target_os = "macos"))]
    if priority != Priority::High && !competing {
        return;
    }
    #[cfg(target_os = "macos")]
    unsafe {
        // A fresh helper can inherit a background parent even after the
        // competing request has finished. Always establish its query class.
        let (qos, relative) = macos_query_qos(priority, competing);
        libc::pthread_set_qos_class_self_np(qos, relative);
    }
    #[cfg(target_os = "linux")]
    unsafe {
        let nice = match priority {
            Priority::High => 0,
            Priority::Normal => 5,
            Priority::Low => 10,
        };
        let tid = libc::syscall(libc::SYS_gettid) as libc::id_t;
        libc::setpriority(libc::PRIO_PROCESS, tid, nice);
    }
    #[cfg(windows)]
    unsafe {
        use windows_sys::Win32::System::Threading::{
            GetCurrentThread, SetThreadPriority, THREAD_PRIORITY_BELOW_NORMAL,
            THREAD_PRIORITY_LOWEST, THREAD_PRIORITY_NORMAL,
        };
        let value = match priority {
            Priority::High => THREAD_PRIORITY_NORMAL,
            Priority::Normal => THREAD_PRIORITY_BELOW_NORMAL,
            Priority::Low => THREAD_PRIORITY_LOWEST,
        };
        SetThreadPriority(GetCurrentThread(), value);
    }
}

#[cfg(all(test, target_os = "macos"))]
mod query_qos_tests {
    use crate::util::workload::{Priority, Ticket};

    fn qos() -> (u32, i32) {
        let mut class = libc::qos_class_t::QOS_CLASS_UNSPECIFIED;
        let mut relative = 0;
        assert_eq!(
            unsafe {
                libc::pthread_get_qos_class_np(libc::pthread_self(), &mut class, &mut relative)
            },
            0
        );
        (class as u32, relative)
    }

    #[test]
    fn native_query_helpers_do_not_inherit_background_io_throttling() {
        crate::util::thread_spawn::spawn(|| {
            assert!(!crate::util::workload::higher_priority_demand(
                Priority::Low
            ));
            assert_eq!(
                unsafe {
                    libc::pthread_set_qos_class_self_np(libc::qos_class_t::QOS_CLASS_BACKGROUND, 0)
                },
                0
            );
            super::set_native_query_priority(Priority::Low);
            assert_eq!(
                qos().0 as u32,
                libc::qos_class_t::QOS_CLASS_DEFAULT as u32,
                "a foreground query must clear inherited background disk throttling"
            );
        })
        .join()
        .unwrap();
    }

    #[test]
    fn query_cost_priority_preserves_default_io_class_and_restores_pool_worker() {
        let high = Ticket::new(Priority::High, false);
        let _high = high.acquire_sync(|| Ok(())).unwrap();
        crate::util::thread_spawn::spawn(|| {
            super::initialize_query_worker_priority();
            let original = qos();
            {
                let _scope = super::query_priority_scope(Priority::Low);
                let low = qos();
                assert_eq!(low.0 as u32, libc::qos_class_t::QOS_CLASS_DEFAULT as u32);
                assert!(
                    low.1 < original.1,
                    "LOW retains a lower CPU scheduling offset"
                );
            }
            assert_eq!(qos(), original);
            let native = crate::util::thread_spawn::spawn(|| {
                super::set_native_query_priority(Priority::Low);
                qos()
            })
            .join()
            .unwrap();
            assert_eq!(native.0 as u32, libc::qos_class_t::QOS_CLASS_DEFAULT as u32);
            assert!(native.1 < original.1);
            assert_eq!(qos(), original, "a fresh helper must not demote its caller");
        })
        .join()
        .unwrap();
    }
}

/// Lower the calling thread's scheduling priority. This is a best-effort
/// hint; admission and correctness never depend on the operating system
/// accepting a scheduling preference.
pub(crate) fn lower_current_thread_priority() {
    #[cfg(target_os = "macos")]
    unsafe {
        libc::pthread_set_qos_class_self_np(libc::qos_class_t::QOS_CLASS_UTILITY, 0);
    }
    #[cfg(target_os = "linux")]
    unsafe {
        // Linux niceness is per thread. Use the explicit TID so this cannot
        // lower the priority of the server's foreground request threads.
        let tid = libc::syscall(libc::SYS_gettid) as libc::id_t;
        libc::setpriority(libc::PRIO_PROCESS, tid, 10);
    }
    #[cfg(windows)]
    unsafe {
        use windows_sys::Win32::System::Threading::{
            GetCurrentThread, SetThreadPriority, THREAD_PRIORITY_BELOW_NORMAL,
        };
        SetThreadPriority(GetCurrentThread(), THREAD_PRIORITY_BELOW_NORMAL);
    }
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    #[test]
    fn cost_classes_only_change_fresh_helpers() {
        use crate::util::workload::Priority;
        let parent_tid = unsafe { libc::syscall(libc::SYS_gettid) } as libc::id_t;
        let before = unsafe { libc::getpriority(libc::PRIO_PROCESS, parent_tid) };
        let high = crate::util::workload::Ticket::new(Priority::High, false);
        let _high = high.acquire_sync(|| Ok(())).unwrap();
        for (priority, minimum) in [(Priority::Normal, 5), (Priority::Low, 10)] {
            let actual = crate::util::thread_spawn::spawn(move || {
                super::set_native_query_priority(priority);
                let tid = unsafe { libc::syscall(libc::SYS_gettid) } as libc::id_t;
                unsafe { libc::getpriority(libc::PRIO_PROCESS, tid) }
            })
            .join()
            .unwrap();
            assert!(actual >= minimum);
        }
        assert_eq!(
            unsafe { libc::getpriority(libc::PRIO_PROCESS, parent_tid) },
            before
        );
    }

    #[test]
    fn lowers_only_the_calling_thread() {
        let main_tid = unsafe { libc::syscall(libc::SYS_gettid) } as libc::id_t;
        let before = unsafe { libc::getpriority(libc::PRIO_PROCESS, main_tid) };
        let lowered = crate::util::thread_spawn::spawn(|| {
            super::lower_current_thread_priority();
            let tid = unsafe { libc::syscall(libc::SYS_gettid) } as libc::id_t;
            unsafe { libc::getpriority(libc::PRIO_PROCESS, tid) }
        })
        .join()
        .unwrap();
        assert!(lowered >= 10);
        assert_eq!(
            unsafe { libc::getpriority(libc::PRIO_PROCESS, main_tid) },
            before
        );
    }
}

/// Reversible task hints. Linux pool workers retain their original nice value.
/// Only non-real-time OTHER/BATCH policies may be changed, then restored.
pub(crate) struct QueryPriorityScope {
    #[cfg(target_os = "macos")]
    old: Option<(libc::qos_class_t, i32)>,
    #[cfg(target_os = "linux")]
    old: Option<i32>,
}
pub(crate) fn initialize_query_worker_priority() {
    #[cfg(target_os = "macos")]
    if crate::util::workload::config().enabled {
        unsafe {
            libc::pthread_set_qos_class_self_np(libc::qos_class_t::QOS_CLASS_DEFAULT, 0);
        }
    }
}
pub(crate) fn query_priority_scope(
    priority: crate::util::workload::Priority,
) -> QueryPriorityScope {
    let needed = crate::util::workload::config().enabled
        && crate::util::workload::higher_priority_demand(priority);
    #[cfg(target_os = "macos")]
    unsafe {
        if !needed {
            return QueryPriorityScope { old: None };
        }
        let mut relative = 0;
        let mut old = libc::qos_class_t::QOS_CLASS_UNSPECIFIED;
        let status = libc::pthread_get_qos_class_np(libc::pthread_self(), &mut old, &mut relative);
        let (desired, desired_relative) = macos_query_qos(priority, true);
        let changed = status == 0
            && old as u32 != libc::qos_class_t::QOS_CLASS_UNSPECIFIED as u32
            && (old as u32 != desired as u32 || relative != desired_relative)
            && libc::pthread_set_qos_class_self_np(desired, desired_relative) == 0;
        return QueryPriorityScope {
            old: changed.then_some((old, relative)),
        };
    }
    #[cfg(target_os = "linux")]
    unsafe {
        if !needed {
            return QueryPriorityScope { old: None };
        }
        let tid = libc::syscall(libc::SYS_gettid) as libc::pid_t;
        let old = libc::sched_getscheduler(tid);
        let parameter: libc::sched_param = std::mem::zeroed();
        let changed = old == libc::SCHED_OTHER
            && libc::sched_setscheduler(tid, libc::SCHED_BATCH, &parameter) == 0;
        return QueryPriorityScope {
            old: changed.then_some(old),
        };
    }
    #[cfg(not(any(target_os = "macos", target_os = "linux")))]
    {
        let _ = needed;
        QueryPriorityScope {}
    }
}
impl Drop for QueryPriorityScope {
    fn drop(&mut self) {
        #[cfg(target_os = "macos")]
        if let Some((old, relative)) = self.old {
            unsafe {
                libc::pthread_set_qos_class_self_np(old, relative);
            }
        }
        #[cfg(target_os = "linux")]
        if let Some(old) = self.old {
            unsafe {
                let parameter: libc::sched_param = std::mem::zeroed();
                let tid = libc::syscall(libc::SYS_gettid) as libc::pid_t;
                libc::sched_setscheduler(tid, old, &parameter);
            }
        }
    }
}

#[cfg(all(test, any(target_os = "macos", target_os = "linux")))]
mod task_scope_tests {
    #[test]
    fn reused_worker_priority_is_restored_after_unwind() {
        use crate::util::workload::{Priority, Ticket};
        let high = Ticket::new(Priority::High, false);
        let _high = high.acquire_sync(|| Ok(())).unwrap();
        crate::util::thread_spawn::spawn(|| {
            super::initialize_query_worker_priority();
            #[cfg(target_os = "macos")]
            fn policy() -> (u32, i32) {
                let mut qos = libc::qos_class_t::QOS_CLASS_UNSPECIFIED;
                let mut relative = 0;
                assert_eq!(
                    unsafe {
                        libc::pthread_get_qos_class_np(
                            libc::pthread_self(),
                            &mut qos,
                            &mut relative,
                        )
                    },
                    0
                );
                (qos as u32, relative)
            }
            #[cfg(target_os = "linux")]
            fn policy() -> i32 {
                unsafe { libc::sched_getscheduler(libc::syscall(libc::SYS_gettid) as libc::pid_t) }
            }
            let original = policy();
            let unwind = std::panic::catch_unwind(|| {
                let _scope = super::query_priority_scope(Priority::Low);
                #[cfg(target_os = "macos")]
                {
                    assert_eq!(policy().0, libc::qos_class_t::QOS_CLASS_DEFAULT as u32);
                    assert!(policy().1 < original.1);
                }
                #[cfg(target_os = "linux")]
                assert_eq!(policy(), libc::SCHED_BATCH);
                panic!("controlled task failure");
            });
            assert!(unwind.is_err());
            assert_eq!(
                policy(),
                original,
                "the next task must inherit the worker's original policy"
            );
        })
        .join()
        .unwrap();
    }
}
