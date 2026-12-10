//! Persistent worker pool for hot execution paths.
//!
//! The pool keeps OS threads and their allocator heaps alive across queries.
//! Short-lived scoped workers otherwise leave mimalloc pages behind when the
//! coordinator frees state after those workers have exited.

use std::sync::OnceLock;

fn pool() -> &'static rayon::ThreadPool {
    static POOL: OnceLock<rayon::ThreadPool> = OnceLock::new();
    POOL.get_or_init(|| {
        let workers = std::thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(4)
            .clamp(2, 64);
        rayon::ThreadPoolBuilder::new()
            .num_threads(workers)
            .thread_name(|index| format!("wodenbase-worker-{index}"))
            .build()
            .expect("cannot create persistent database worker pool")
    })
}

pub(crate) fn spawn<F>(task: F)
where
    F: FnOnce() + Send + 'static,
{
    pool().spawn(task);
}
