//! Асинхронный файловый слой — по образцу `compio::fs`.
//!
//! Модуль даёт [`AsyncFile`]: открытый файл, чьи операции возвращают
//! [`Future`] и ждутся через [`block_on`](crate::block_on) (или любой другой
//! экзекьютор). Устройство слоя:
//!
//! * [`AsyncFile::open`] запускает собственный поток-воркер, внутри
//!   которого открывается [`FileSession`] — она
//!   (и её `Proactor`) никогда не покидает этот поток;
//! * методы [`read_at`](AsyncFile::read_at), [`write_at`](AsyncFile::write_at)
//!   и остальные кладут задачу в канал воркера и возвращают [`Future`],
//!   который разрешается, когда воркер ответит;
//! * [`AsyncFile`] — [`Send`] + [`Sync`]: держать его можно в любом потоке,
//!   сам он лишь дескриптор канала, а работа идёт в потоке воркера.
//!
//! API позиционный, как в `compio::fs`: методы `*_at` задают смещение
//! явно и позицию не трогают. Позиция (курсор) при этом есть — она живёт в
//! воркере и доступна через [`read_cursor`](AsyncFile::read_cursor),
//! [`write_cursor`](AsyncFile::write_cursor),
//! [`seek_to`](AsyncFile::seek_to) и [`position`](AsyncFile::position),
//! как у [`FileSession`].
//!
//! RAII-контракт тот же, что у [`FileSession`]:
//!
//! * [`AsyncFile::close`] — явное закрытие, его можно вызывать у клона;
//! * [`Drop`] последнего держателя отрывает канал — воркер закрывает
//!   сессию сам, поэтому двойного закрытия не бывает;
//! * после закрытия любая операция возвращает [`PushErr::Closed`] вместо
//!   работы с чужим дескриптором.
//!
//! У буферных операций есть варианты `_in` с кастомным аллокатором Rust
//! 1.100 ([`std::alloc::Allocator`]): [`read_at_in`](AsyncFile::read_at_in),
//! [`write_at_in`](AsyncFile::write_at_in),
//! [`read_cursor_in`](AsyncFile::read_cursor_in),
//! [`write_cursor_in`](AsyncFile::write_cursor_in). Аллокатор переезжает в
//! поток воркера, поэтому он должен быть [`Send`].
//!
//! # Пример
//! ```
//! use fsdriver::{AsyncFile, OpenMode, block_on};
//!
//! # let path = std::env::temp_dir().join("fsdriver_fs_example_zxc");
//! # let _ = std::fs::remove_file(&path);
//! let file = block_on(AsyncFile::open(&path, OpenMode::ReadWrite))
//!     .expect("открыть файл");
//! block_on(file.write_cursor(&b"hello "[..])).expect("записать");
//! block_on(file.write_cursor(&b"world"[..])).expect("дописать");
//! let data = block_on(file.read_at(0, 100)).expect("прочитать");
//! assert_eq!(data, b"hello world".to_vec(), "обе записи на месте");
//! block_on(file.close()).expect("закрыть файл");
//! # let _ = std::fs::remove_file(&path);
//! ```

use std::alloc::{Allocator, Global};
use std::fmt;
use std::future::Future;
use std::io::SeekFrom;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, Sender};
use std::sync::{Arc, Mutex, MutexGuard};
use std::task::{Poll, Waker};

use super::file::{FileSession, OpenMode};
use super::io::PushErr;

/// Открытый файл асинхронного слоя: поток-воркер с [`FileSession`] и
/// канал команд к нему.
///
/// * [`open`](Self::open) / [`create`](Self::create) запускают поток
///   воркера; сессия (и её `Proactor`) живут только в нём;
/// * операции возвращают [`Future`], который ждёт ответа воркера — ждите
///   его через [`block_on`](crate::block_on);
/// * [`close`](Self::close) закрывает файл явно; без него файл закроется,
///   когда последний держатель [`AsyncFile`] будет отброшен: воркер увидит
///   разрыв канала и закроет сессию;
/// * после закрытия любая операция возвращает [`PushErr::Closed`].
///
/// Тип клонируется: клон — это второй дескриптор того же открытого файла
/// (закрытие одного не мешает остальным — они получают [`PushErr::Closed`]).
///
/// Тип является [`Send`] и [`Sync`]: им можно пользоваться из любого
/// потока, сама сессия поток не покидает.
#[derive(Clone)]
pub struct AsyncFile {
    inner: Arc<Inner>,
}

impl fmt::Debug for AsyncFile {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AsyncFile")
            .field("path", &self.inner.path)
            .field("open", &self.is_open())
            .finish_non_exhaustive()
    }
}

impl AsyncFile {
    /// Открыть файл в заданном режиме.
    ///
    /// Возвращает [`Future`]: поток воркера запускается в момент первого
    /// опроса, а файл считается открытым, когда будущее разрешится в `Ok`.
    ///
    /// # Errors
    /// [`PushErr::Open`], если файл не открылся, [`PushErr::Driver`] — если
    /// не удалось запустить поток воркера.
    pub fn open(
        path: impl AsRef<Path>,
        mode: OpenMode,
    ) -> impl Future<Output = Result<AsyncFile, PushErr>> + Send + 'static {
        let path = path.as_ref().to_path_buf();
        async move {
            let slot: Arc<Slot<Result<AsyncFile, PushErr>>> = Arc::new(Slot::new());
            let reply = Arc::clone(&slot);
            let spawned = std::thread::Builder::new()
                .name("fsdriver-async-file".to_owned())
                .spawn(move || run_open(path, mode, reply));
            if let Err(err) = spawned {
                slot.fill(Err(PushErr::Driver(err)));
            }
            wait_reply(slot).await
        }
    }

    /// Создать файл и открыть его на запись с обрезкой прежнего содержимого
    /// ([`OpenMode::Write`]).
    ///
    /// # Errors
    /// Те же, что и у [`open`](Self::open).
    pub fn create(
        path: impl AsRef<Path>,
    ) -> impl Future<Output = Result<AsyncFile, PushErr>> + Send + 'static {
        Self::open(path, OpenMode::Write)
    }

    /// Путь файла, запомненный при открытии.
    pub fn path(&self) -> &Path {
        self.inner.path.as_path()
    }

    /// Открыт ли файл прямо сейчас: `false` после завершения
    /// [`close`](Self::close) или закрытия воркером.
    pub fn is_open(&self) -> bool {
        self.inner.open.load(Ordering::Acquire)
    }

    /// Прочитать не больше `len` байт, начиная с `offset` (позиция не
    /// трогается).
    ///
    /// Пустой вектор означает, что файл на этом смещении кончился.
    /// Эквивалент [`read_at_in`](Self::read_at_in) с аллокатором [`Global`].
    ///
    /// # Errors
    /// [`PushErr::Read`] при ошибке чтения, [`PushErr::Closed`] — если файл
    /// закрыт, [`PushErr::Driver`] — при ошибке драйвера.
    pub fn read_at(
        &self,
        offset: u64,
        len: usize,
    ) -> impl Future<Output = Result<Vec<u8>, PushErr>> + Send + 'static {
        self.read_at_in(Global, offset, len)
    }

    /// Вариант [`read_at`](Self::read_at) со своим аллокатором `alloc`
    /// (Rust 1.100 [`Allocator`], должен быть [`Send`]: переезжает в поток
    /// воркера).
    ///
    /// Память под результат выделяется именно `alloc`.
    ///
    /// # Errors
    /// Те же, что и у [`read_at`](Self::read_at).
    pub fn read_at_in<A: Allocator + Send + 'static>(
        &self,
        alloc: A,
        offset: u64,
        len: usize,
    ) -> impl Future<Output = Result<Vec<u8, A>, PushErr>> + Send + 'static {
        dispatch_op(Arc::clone(&self.inner), move |session: &mut FileSession| {
            session.read_at_in(alloc, offset, len)
        })
    }

    /// Записать `data` целиком, начиная с `offset` (позиция не трогается).
    ///
    /// Возвращает число записанных байт (всегда равно длине `data`, кроме
    /// ошибки).
    ///
    /// # Errors
    /// [`PushErr::Write`] при ошибке записи, [`PushErr::WriteZero`] — если
    /// драйвер не смог записать ни одного байта, [`PushErr::Closed`] — если
    /// файл закрыт, [`PushErr::Driver`] — при ошибке драйвера.
    pub fn write_at(
        &self,
        offset: u64,
        data: impl Into<Vec<u8>>,
    ) -> impl Future<Output = Result<usize, PushErr>> + Send + 'static {
        let data = data.into();
        self.write_at_in(offset, data)
    }

    /// Вариант [`write_at`](Self::write_at) для вектора с кастомным
    /// аллокатором (Rust 1.100 [`Allocator`], должен быть [`Send`]):
    /// данные пишутся из памяти `data` без копирования в глобальный буфер.
    ///
    /// # Errors
    /// Те же, что и у [`write_at`](Self::write_at).
    pub fn write_at_in<A: Allocator + Send + 'static>(
        &self,
        offset: u64,
        data: Vec<u8, A>,
    ) -> impl Future<Output = Result<usize, PushErr>> + Send + 'static {
        dispatch_op(Arc::clone(&self.inner), move |session: &mut FileSession| {
            session.write_at_in(offset, data)
        })
    }

    /// Прочитать не больше `len` байт в позиции курсора и продвинуть его на
    /// прочитанное.
    ///
    /// Пустой вектор означает, что файл на этом смещении кончился (EOF).
    ///
    /// # Errors
    /// Те же, что и у [`read_at`](Self::read_at).
    pub fn read_cursor(
        &self,
        len: usize,
    ) -> impl Future<Output = Result<Vec<u8>, PushErr>> + Send + 'static {
        self.read_cursor_in(Global, len)
    }

    /// Вариант [`read_cursor`](Self::read_cursor) со своим аллокатором
    /// (Rust 1.100 [`Allocator`], должен быть [`Send`]).
    ///
    /// # Errors
    /// Те же, что и у [`read_at`](Self::read_at).
    pub fn read_cursor_in<A: Allocator + Send + 'static>(
        &self,
        alloc: A,
        len: usize,
    ) -> impl Future<Output = Result<Vec<u8, A>, PushErr>> + Send + 'static {
        dispatch_op(Arc::clone(&self.inner), move |session: &mut FileSession| {
            session.read_cursor_in(alloc, len)
        })
    }

    /// Записать `data` в позиции курсора и продвинуть его на записанное.
    ///
    /// Возвращает число записанных байт (всегда равно длине `data`, кроме
    /// ошибки).
    ///
    /// # Errors
    /// Те же, что и у [`write_at`](Self::write_at).
    pub fn write_cursor(
        &self,
        data: impl Into<Vec<u8>>,
    ) -> impl Future<Output = Result<usize, PushErr>> + Send + 'static {
        let data = data.into();
        self.write_cursor_in(data)
    }

    /// Вариант [`write_cursor`](Self::write_cursor) для вектора с кастомным
    /// аллокатором (Rust 1.100 [`Allocator`], должен быть [`Send`]).
    ///
    /// # Errors
    /// Те же, что и у [`write_at`](Self::write_at).
    pub fn write_cursor_in<A: Allocator + Send + 'static>(
        &self,
        data: Vec<u8, A>,
    ) -> impl Future<Output = Result<usize, PushErr>> + Send + 'static {
        dispatch_op(Arc::clone(&self.inner), move |session: &mut FileSession| {
            session.write_cursor_in(data)
        })
    }

    /// Переместить курсор относительно начала, конца или текущей позиции.
    ///
    /// Возвращает новую позицию; сама позиция обновляется только при успехе.
    ///
    /// # Errors
    /// [`PushErr::Seek`], если итоговая позиция вышла за пределы файла
    /// (отрицательная), [`PushErr::Closed`] — если файл закрыт.
    pub fn seek_to(
        &self,
        from: SeekFrom,
    ) -> impl Future<Output = Result<u64, PushErr>> + Send + 'static {
        dispatch_op(Arc::clone(&self.inner), move |session: &mut FileSession| {
            session.seek_to(from)
        })
    }

    /// Текущая позиция (курсор) воркера — та, с которой работают
    /// [`read_cursor`](Self::read_cursor) и [`write_cursor`](Self::write_cursor).
    ///
    /// # Errors
    /// [`PushErr::Closed`], если файл закрыт.
    pub fn position(&self) -> impl Future<Output = Result<u64, PushErr>> + Send + 'static {
        dispatch_op(Arc::clone(&self.inner), |session: &mut FileSession| {
            Ok(session.position())
        })
    }

    /// Закрыть файл явно.
    ///
    /// Функцию можно вызывать повторно на клоне: повторное закрытие (и любая
    /// операция после закрытия) возвращает [`PushErr::Closed`], а дескриптор
    /// при этом не закрывается второй раз. Если `close()` не вызывать, файл
    /// закроется, когда последний держатель [`AsyncFile`] будет отброшен.
    ///
    /// # Errors
    /// [`PushErr::Closed`], если файл уже закрыт, [`PushErr::Close`] — если
    /// `CloseHandle` не прошёл, [`PushErr::Driver`] — если драйвер упал во
    /// время операции.
    pub fn close(self) -> impl Future<Output = Result<(), PushErr>> + Send + 'static {
        let open = Arc::clone(&self.inner.open);
        let inner = self.inner;
        dispatch_op(inner, move |session: &mut FileSession| {
            let result = session.close();
            // флаг гасим в той же задаче, что и закрывает файл
            open.store(false, Ordering::SeqCst);
            result
        })
    }
}

/// Общее состояние файла: канал воркеру, путь и флаг открытости.
///
/// Клонов [`AsyncFile`] сколько угодно — они делят один [`Arc`].
struct Inner {
    tx: Sender<Job>,
    path: PathBuf,
    open: Arc<AtomicBool>,
}

impl Inner {
    /// Отправить задачу воркеру; если воркер уже умер, задача сама
    /// отвечает [`PushErr::Closed`] — ожидающий не зависнет.
    fn dispatch(&self, job: Job) {
        if let Err(send_error) = self.tx.send(job) {
            send_error.0.fail();
        }
    }
}

/// Задача для воркера асинхронного файла.
struct Job {
    /// Работа с сессией: вызывается с `None`, если файл уже закрыт.
    run: SessionWork,
    /// Ответ, если задача не выполнена: воркер умер либо задача паниковала.
    on_fail: TaskFail,
}

/// Работа задачи: мутабельный доступ к сессии воркера.
type SessionWork = Box<dyn FnOnce(&mut Option<FileSession>) + Send>;

/// Ответ задачи, которую не удалось выполнить.
type TaskFail = Box<dyn FnOnce() + Send>;

impl Job {
    /// Ответить ошибкой вместо выполнения.
    fn fail(self) {
        (self.on_fail)();
    }
}

/// Одноразовый слот ответа: воркер кладёт результат, ожидающий забирает.
struct Slot<T> {
    state: Mutex<SlotState<T>>,
}

enum SlotState<T> {
    /// Ответ ещё не пришёл: ждём waker от ожидающего.
    Waiting(Option<Waker>),
    /// Ответ готов; `None` — ответ уже забрали (повторный опрос).
    Ready(Option<T>),
}

impl<T> Slot<T> {
    /// Пустой слот.
    const fn new() -> Self {
        Self {
            state: Mutex::new(SlotState::Waiting(None)),
        }
    }

    /// Положить ответ и разбудить ожидающего.
    ///
    /// Повторный вызов (например, от защитного `Drop`) не меняет уже
    /// положенный ответ.
    fn fill(&self, value: T) {
        let waker = {
            let mut state = lock(&self.state);
            // вынимаем прежнее состояние, чтобы не занято ли оно ожиданием
            match std::mem::replace(&mut *state, SlotState::Ready(None)) {
                SlotState::Waiting(waker) => {
                    *state = SlotState::Ready(Some(value));
                    waker
                }
                other => {
                    *state = other;
                    None
                }
            }
        };
        if let Some(waker) = waker {
            waker.wake();
        }
    }
}

/// Захватить мутекс, не паникуя на отравленном локе: ответ не должен
/// зависеть от того, упал ли с локом другой поток.
fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// Положить задачу в канал воркера и дождаться ответа.
///
/// Вызывается из [`Future`], поэтому задача уходит воркеру только в момент
/// первого опроса — так же, как тело `async fn` в `compio::fs`.
async fn dispatch_op<T: Send + 'static, F>(inner: Arc<Inner>, work: F) -> Result<T, PushErr>
where
    F: FnOnce(&mut FileSession) -> Result<T, PushErr> + Send + 'static,
{
    let slot: Arc<Slot<Result<T, PushErr>>> = Arc::new(Slot::new());
    let (run_slot, fail_slot) = (Arc::clone(&slot), Arc::clone(&slot));
    inner.dispatch(Job {
        run: Box::new(move |session: &mut Option<FileSession>| {
            let answer = match session.as_mut() {
                Some(session) => work(session),
                None => Err(PushErr::Closed),
            };
            run_slot.fill(answer);
        }),
        on_fail: Box::new(move || fail_slot.fill(Err(PushErr::Closed))),
    });
    wait_reply(slot).await
}

/// Дождаться ответа воркера: кладёт waker в слот и просыпается, когда
/// воркер заполнит ответ.
async fn wait_reply<T: Send + 'static>(slot: Arc<Slot<Result<T, PushErr>>>) -> Result<T, PushErr> {
    std::future::poll_fn(move |cx| {
        let mut state = lock(&slot.state);
        match &mut *state {
            SlotState::Ready(value) => Poll::Ready(value.take().unwrap_or(Err(PushErr::Closed))),
            SlotState::Waiting(waker) => {
                *waker = Some(cx.waker().clone());
                Poll::Pending
            }
        }
    })
    .await
}

/// Тело потока воркера: открыть файл, отвечать на задачи, закрыть файл.
///
/// Если воркер не доживёт до ответа (паника в открытии), ожидающий получит
/// ошибку, а не вечное ожидание.
fn run_open(path: PathBuf, mode: OpenMode, reply: Arc<Slot<Result<AsyncFile, PushErr>>>) {
    struct FailOnDrop(Arc<Slot<Result<AsyncFile, PushErr>>>);
    impl Drop for FailOnDrop {
        fn drop(&mut self) {
            self.0.fill(Err(PushErr::Closed));
        }
    }
    // защита живёт до конца работы воркера: fill идемпотентен, поэтому
    // поздний вызов не меняет уже отданный ответ
    let _fail = FailOnDrop(Arc::clone(&reply));

    let open = Arc::new(AtomicBool::new(true));
    let session = match FileSession::open(&path, mode) {
        Ok(session) => session,
        Err(err) => {
            reply.fill(Err(err));
            return;
        }
    };
    let (tx, rx) = mpsc::channel();
    let inner = Arc::new(Inner {
        tx,
        path,
        open: Arc::clone(&open),
    });
    reply.fill(Ok(AsyncFile {
        inner: Arc::clone(&inner),
    }));
    // отпускаем свою ссылку: воркер должен жить ровно столько, сколько
    // живут держатели AsyncFile, иначе канал не разорвётся никогда
    drop(inner);
    run_worker(rx, session, open);
}

/// Цикл воркера: разбор задач, пока последний владелец не отпустит файл.
///
/// Паника в задаче отвечает ошибкой и не роняет воркера: сессия после неё
/// остаётся рабочей, а зависших ожиданий не бывает.
fn run_worker(rx: mpsc::Receiver<Job>, session: FileSession, open: Arc<AtomicBool>) {
    /// Гасит флаг открытости при любом выходе из потока, включая панику.
    struct CloseFlag(Arc<AtomicBool>);
    impl Drop for CloseFlag {
        fn drop(&mut self) {
            self.0.store(false, Ordering::SeqCst);
        }
    }
    let _flag = CloseFlag(open);

    let mut session = Some(session);
    while let Ok(job) = rx.recv() {
        let Job { run, on_fail } = job;
        let done = catch_unwind(AssertUnwindSafe(|| run(&mut session)));
        if done.is_err() {
            on_fail();
        }
    }
    // канал разорван: последний владелец отпустил файл: сессия закроется
    // при выходе из потока (RAII [`FileSession`])
}

#[cfg(test)]
mod tests {
    use super::super::io::block_on;
    use super::super::testing::{CountingAlloc, cleanup_file, test_path};
    use super::*;

    #[cfg(windows)]
    use super::super::testing::{try_open_exclusive, wait_until_free};

    /// Компиляционная проверка: `AsyncFile` — [`Send`] + [`Sync`].
    // пустая проверка типов: подсказка сделать её const бессмысленна
    #[allow(clippy::missing_const_for_fn)]
    fn assert_send_sync<T: Send + Sync>() {}

    /// Компиляционная проверка: будущее слоя можно ждать в другом потоке.
    fn assert_send_future<F: Send + 'static>(future: F) {
        drop(future);
    }

    /// Файл живёт в своём потоке: пишет курсором, читает по смещению,
    /// двигает позицию — как [`crate::FileSession`], но асинхронно.
    #[test]
    fn async_file_write_read_cursor_roundtrip() {
        use std::io::SeekFrom;

        let path = test_path("fs", "roundtrip");
        cleanup_file(&path);

        // ReadWrite: create открывает только на запись (как std::fs::File::create)
        let file = block_on(AsyncFile::open(&path, OpenMode::ReadWrite))
            .expect("open должен открыть файл");
        assert_eq!(file.path(), path.as_path(), "path запоминает путь открытия");
        assert!(file.is_open(), "свежеоткрытый файл должен быть открытым");

        let n = block_on(file.write_cursor(&b"hello "[..])).expect("первая запись");
        assert_eq!(n, 6, "write_cursor пишет все байты");
        let n = block_on(file.write_cursor(&b"world"[..])).expect("вторая запись");
        assert_eq!(n, 5, "вторая запись пишет все байты");
        let pos = block_on(file.position()).expect("position должен вернуть позицию");
        assert_eq!(pos, 11, "курсор после двух записей в конце");

        let head = block_on(file.read_at(0, 100)).expect("read_at должен прочитать файл");
        assert_eq!(head, b"hello world".to_vec(), "read_at(0, 100) — весь файл");
        let pos = block_on(file.position()).expect("position после read_at");
        assert_eq!(pos, 11, "read_at не двигает курсор");

        let pos = block_on(file.seek_to(SeekFrom::Start(6))).expect("seek_to в середину");
        assert_eq!(pos, 6, "seek_to возвращает новую позицию");
        let tail = block_on(file.read_cursor(100)).expect("read_cursor до конца");
        assert_eq!(tail, b"world".to_vec(), "чтение продолжается с позиции");

        let end = block_on(file.seek_to(SeekFrom::End(0))).expect("seek_to в конец");
        assert_eq!(end, 11, "конец файла — 11 байт");
        let err = block_on(file.seek_to(SeekFrom::End(-100)))
            .expect_err("позиция меньше нуля должна падать");
        assert!(
            matches!(err, PushErr::Seek(_)),
            "ожидалась ошибка Seek, получено {err:?}"
        );

        block_on(file.close()).expect("close должен закрыть файл");
        let data = std::fs::read(&path).expect("прочитать файл после закрытия");
        assert_eq!(data, b"hello world".to_vec(), "записи должны сохраниться");

        cleanup_file(&path);
    }

    /// Клон — второй дескриптор того же файла: закрытие одного не ломает
    /// остальные, все операции после закрытия отвечают [`PushErr::Closed`].
    #[test]
    fn async_file_ops_after_close_return_closed() {
        let path = test_path("fs", "after_close");
        cleanup_file(&path);

        let file = block_on(AsyncFile::create(&path)).expect("create должен открыть файл");
        block_on(file.write_cursor(&b"data"[..])).expect("запись должна пройти");
        let second = file.clone();

        block_on(file.close()).expect("первое close должно пройти");
        assert!(
            !second.is_open(),
            "флаг открытости общий: после close оба видят закрытый файл"
        );

        let err = block_on(second.read_at(0, 1)).expect_err("чтение после close должно падать");
        assert!(
            matches!(err, PushErr::Closed),
            "ожидалась ошибка Closed, получено {err:?}"
        );

        let err =
            block_on(second.write_cursor(&b"x"[..])).expect_err("запись после close должна падать");
        assert!(
            matches!(err, PushErr::Closed),
            "ожидалась ошибка Closed, получено {err:?}"
        );

        let err = block_on(second.close()).expect_err("повторное close должно падать");
        assert!(
            matches!(err, PushErr::Closed),
            "ожидалась ошибка Closed, получено {err:?}"
        );

        cleanup_file(&path);
    }

    /// RAII: отброшенный [`AsyncFile`] отрывает канал — воркер закрывает
    /// файл, и он освобождается без явного `close()`.
    #[cfg(windows)]
    #[test]
    fn async_file_drop_releases_file() {
        let path = test_path("fs", "drop");
        cleanup_file(&path);

        let file = block_on(AsyncFile::open(&path, OpenMode::ReadWrite))
            .expect("open должен открыть файл");
        assert!(
            !try_open_exclusive(&path, false),
            "файл должен быть занят живым AsyncFile"
        );
        drop(file);
        assert!(
            wait_until_free(&path, false),
            "после Drop файл должен быть полностью свободен"
        );

        cleanup_file(&path);
    }

    /// Буферы с кастомным аллокатором (allocator API, Rust 1.100): чтение
    /// выделяет память аллокатором, запись идёт из такого буфера, после
    /// drop всех векторов освобождается ровно столько же, сколько выделено.
    #[test]
    fn async_file_custom_allocator_roundtrip() {
        let path = test_path("fs", "alloc_api");
        cleanup_file(&path);
        let alloc = CountingAlloc::default();

        let file = block_on(AsyncFile::open(&path, OpenMode::ReadWrite))
            .expect("open должен открыть файл");
        let mut payload: Vec<u8, CountingAlloc> = Vec::with_capacity_in(13, alloc.clone());
        payload.extend_from_slice(b"allocator api");
        let written = block_on(file.write_at_in(0, payload)).expect("write_at_in должен записать");
        assert_eq!(written, 13, "write_at_in должен записать все байты");

        let data = block_on(file.read_at_in(alloc.clone(), 0, 100))
            .expect("read_at_in должен прочитать файл");
        assert_eq!(
            data.as_slice(),
            &b"allocator api"[..],
            "read_at_in возвращает содержимое файла"
        );

        let part = block_on(file.read_cursor_in(alloc.clone(), 9))
            .expect("read_cursor_in должен прочитать кусок");
        assert_eq!(
            part.as_slice(),
            &b"allocator"[..],
            "read_cursor_in с позиции 0"
        );
        let cur = block_on(file.position()).expect("position должен вернуть позицию");
        assert_eq!(cur, 9, "курсор сдвинулся на прочитанное");

        block_on(file.close()).expect("close должен закрыть файл");

        // всё, что выделил аллокатор, должно освободиться после drop
        let allocated = alloc.allocations();
        assert!(allocated > 0, "аллокатор должен был выделять память");
        drop(data);
        drop(part);
        assert_eq!(
            alloc.deallocations(),
            allocated,
            "после drop всех буферов освободиться должно ровно столько, \
             сколько выделено"
        );

        cleanup_file(&path);
    }

    /// Держатель и все будущие слоя переносимы между потоками.
    #[test]
    fn async_file_handle_is_send_and_sync() {
        assert_send_sync::<AsyncFile>();

        let path = test_path("fs", "send_sync");
        cleanup_file(&path);
        let file = block_on(AsyncFile::create(&path)).expect("create должен открыть файл");
        assert_send_future(file.read_at(0, 1));
        assert_send_future(file.position());
        block_on(file.close()).expect("close должен закрыть файл");

        cleanup_file(&path);
    }

    /// Открытие несуществующего файла — ошибка открытия, а не паника.
    #[test]
    fn async_file_open_missing_file_is_error() {
        let missing =
            std::env::temp_dir().join(format!("zxc_write_fs_missing_{}.zxc", std::process::id()));
        cleanup_file(&missing);
        let err = block_on(AsyncFile::open(&missing, OpenMode::Read))
            .expect_err("чтение несуществующего файла должно падать");
        assert!(
            matches!(err, PushErr::Open(_)),
            "ожидалась ошибка открытия, получено {err:?}"
        );
    }

    /// Повторный `create` обрезает прежнее содержимое — как `OpenMode::Write`.
    #[test]
    fn async_file_create_truncates() {
        let path = test_path("fs", "create_trunc");
        cleanup_file(&path);

        let file = block_on(AsyncFile::create(&path)).expect("первый create");
        block_on(file.write_cursor(&b"abcdef"[..])).expect("первая запись");
        block_on(file.close()).expect("первое закрытие");

        let file = block_on(AsyncFile::create(&path)).expect("второй create");
        block_on(file.write_cursor(&b"xy"[..])).expect("запись после обрезки");
        block_on(file.close()).expect("второе закрытие");

        let data = std::fs::read(&path).expect("прочитать файл");
        assert_eq!(
            data,
            b"xy".to_vec(),
            "create должен обрезать прежнее содержимое"
        );

        cleanup_file(&path);
    }
}
