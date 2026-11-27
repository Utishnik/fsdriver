//! Сборка диспетчера [`compio_flexible_dispatch`] — распределение задач по
//! потокам с привязкой к ядрам.

use std::io;
use std::num::NonZeroUsize;

use compio_flexible_dispatch::{Dispatcher, DispatcherBuilder};

/// Собрать диспетчер с `nthreads` рабочими потоками.
///
/// Имена потоков — порядковый номер (`1..=nthreads`).
///
/// # Errors
/// [`io::Error`], если пул потоков создать не удалось.
pub fn build_dispatch(nthreads: NonZeroUsize) -> io::Result<Dispatcher> {
    DispatcherBuilder::new()
        .worker_threads(nthreads)
        .thread_names(|x| (x + 1).to_string())
        .build()
}
