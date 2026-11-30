//! Асинхронный слой — по образцу `compio::fs`: файлы и директории.
//!
//! Модуль даёт [`AsyncFile`] и [`AsyncDir`]: открытый файл или директория,
//! чьи операции возвращают [`Future`] и ждутся через
//! [`block_on`](crate::block_on) (или любой другой экзекьютор). Устройство
//! слоя:
//!
//! * [`AsyncFile::open`] и [`AsyncDir::open`] запускают собственный
//!   поток-воркер, внутри которого открывается сессия ([`FileSession`],
//!   [`DirSession`]) — она (и её `Proactor`) никогда не покидает этот
//!   поток;
//! * методы [`read_at`](AsyncFile::read_at), [`write_at`](AsyncFile::write_at)
//!   и остальные (у директорий — [`list`](AsyncDir::list),
//!   [`create_dir`](AsyncDir::create_dir)) кладут задачу в канал воркера и
//!   возвращают [`Future`], который разрешается, когда воркер ответит;
//! * синхронизация внутри слоя — `asyncband`: ответ воркера ждётся через
//!   `asyncband::oneshot`, команды идут по `asyncband::mpsc` (unbounded, `send`
//!   не ждёт), а выделенный поток воркера ждёт очередь через
//!   `asyncband::blocking` — блокирующего `std::sync` в асинк-пути нет;
//! * [`AsyncFile`] и [`AsyncDir`] — [`Send`]: держать их можно в любом
//!   потоке, сами они лишь дескриптор канала, а работа идёт в потоке
//!   воркера. [`Sync`] у них — свойство аллокатора (см. ниже).
//!
//! API позиционный, как в `compio::fs`: методы `*_at` задают смещение
//! явно и позицию не трогают. Позиция (курсор) при этом есть — она живёт в
//! воркере и доступна через [`read_cursor`](AsyncFile::read_cursor),
//! [`write_cursor`](AsyncFile::write_cursor),
//! [`seek_to`](AsyncFile::seek_to) и [`position`](AsyncFile::position),
//! как у [`FileSession`].
//!
//! RAII-контракт тот же, что у [`FileSession`] и [`DirSession`]:
//!
//! * [`AsyncFile::close`] / [`AsyncDir::close`] — явное закрытие, его можно
//!   вызывать у клона;
//! * [`Drop`] последнего держателя отрывает канал — воркер закрывает
//!   сессию сам, поэтому двойного закрытия не бывает;
//! * после закрытия любая операция возвращает [`PushErr::Closed`] вместо
//!   работы с чужим дескриптором.
//!
//! Тип параметризован аллокатором Rust 1.100 ([`std::alloc::Allocator`]),
//! по умолчанию [`Global`]: [`open_in`](AsyncFile::open_in),
//! [`create_in`](AsyncFile::create_in) и [`AsyncDir::open_in`] открывают
//! объект с аллокатором `A`. Аллокатор сквозной — им выделяются задачи
//! воркера (боксы команд) и буферы обычных методов
//! ([`read_at`](AsyncFile::read_at), [`read_cursor`](AsyncFile::read_cursor),
//! [`write_at`](AsyncFile::write_at), [`write_cursor`](AsyncFile::write_cursor),
//! [`list`](AsyncDir::list)).
//!
//! У буферных операций есть варианты `_in` со своим аллокатором буфера
//! (может отличаться от аллокатора файла): [`read_at_in`](AsyncFile::read_at_in),
//! [`write_at_in`](AsyncFile::write_at_in),
//! [`read_cursor_in`](AsyncFile::read_cursor_in),
//! [`write_cursor_in`](AsyncFile::write_cursor_in) и
//! [`AsyncDir::list_in`]. Аллокатор переезжает в поток воркера, поэтому он
//! должен быть [`Send`].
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
//!
//! Директория устроена так же:
//!
//! ```
//! use fsdriver::{AsyncDir, block_on};
//!
//! # let dir = std::env::temp_dir().join("fsdriver_fs_dir_example_zxc");
//! # let _ = std::fs::create_dir_all(&dir);
//! let d = block_on(AsyncDir::open(&dir)).expect("открыть директорию");
//! block_on(d.create_dir("child")).expect("создать поддиректорию");
//! let entries = block_on(d.list()).expect("прочитать содержимое");
//! assert!(
//!     entries.iter().any(|e| e.name == "child"),
//!     "поддиректория child должна быть в списке"
//! );
//! block_on(d.remove_dir("child")).expect("удалить поддиректорию");
//! block_on(d.close()).expect("закрыть директорию");
//! # let _ = std::fs::remove_dir(&dir);
//! ```

use std::alloc::{Allocator, Global};
use std::ffi::OsStr;
use std::fmt;
use std::future::Future;
use std::io::SeekFrom;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::{Path, PathBuf};
use std::sync::OnceLock;
use std::sync::atomic::{AtomicBool, Ordering};
use triomphe::Arc;

use asyncband::blocking::FutureExt;
use asyncband::mpsc::{UnboundedReceiver, UnboundedSender, unbounded};
use asyncband::oneshot;

use super::dir::{DirEntry, DirSession};
use super::file::{FileSession, OpenMode};
use super::io::{IoDriver, IoDriverConfig, PushErr};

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
/// Тип является [`Send`]: им можно пользоваться из любого потока, сама
/// сессия поток не покидает. [`Sync`] для него — свойство аллокатора:
/// поле `alloc` лежит прямо в держателе, поэтому `AsyncFile<A>: Sync`
/// выполняется только при `A: Sync`.
///
/// Параметр `A` — аллокатор файла ([`std::alloc::Allocator`], по умолчанию
/// [`Global`]): им выделяются задачи воркера и буферы обычных методов.
/// Должен быть [`Clone`] (нужен каждому клона [`AsyncFile`]), [`Send`]
/// (переезжает в поток воркера) и `'static`; [`Sync`] не требуется.
#[derive(Clone)]
pub struct AsyncFile<A: Allocator = Global> {
    inner: Arc<Inner<FileSession, A>>,
    /// Аллокатор файла: им боксуются задачи воркера (и буферы обычных
    /// методов — через [`AsyncFile::read_at`] и т.п.).
    ///
    /// Лежит в держателе, а не в [`Inner`]: [`Inner`] живёт в [`Arc`],
    /// а `Arc<T>: Send` требует `T: Sync` — с аллокатором внутри это
    /// вынуждало бы требовать `A: Sync` у каждого [`open_in`](Self::open_in).
    alloc: A,
}

impl<A: Allocator> fmt::Debug for AsyncFile<A> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AsyncFile")
            .field("path", &self.inner.path)
            // поле, а не is_open(): тот метод требует более широких границ
            .field("open", &self.inner.open.load(Ordering::Acquire))
            .finish_non_exhaustive()
    }
}

/// Открытие с аллокатором [`Global`]: [`open`](Self::open) /
/// [`create`](Self::create). Свой аллокатор — у
/// [`open_in`](AsyncFile::open_in) / [`create_in`](AsyncFile::create_in).
impl AsyncFile<Global> {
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
    ) -> impl Future<Output = Result<AsyncFile<Global>, PushErr>> + Send + 'static {
        Self::open_in(Global, path, mode)
    }

    /// Создать файл и открыть его на запись с обрезкой прежнего содержимого
    /// ([`OpenMode::Write`]).
    ///
    /// # Errors
    /// Те же, что и у [`open`](Self::open).
    pub fn create(
        path: impl AsRef<Path>,
    ) -> impl Future<Output = Result<AsyncFile<Global>, PushErr>> + Send + 'static {
        Self::open(path, OpenMode::Write)
    }
}

impl<A> AsyncFile<A>
where
    A: Allocator + Clone + Send + 'static,
{
    /// Открыть файл в заданном режиме с аллокатором `alloc`
    /// (Rust 1.100 [`Allocator`]).
    ///
    /// Аллокатор сквозной: им выделяются задачи воркера (боксы команд) и
    /// буферы обычных методов ([`read_at`](Self::read_at) и т.п.); варианты
    /// `_in` могут передать и другой аллокатор буфера.
    ///
    /// Возвращает [`Future`]: поток воркера запускается в момент первого
    /// опроса, а файл считается открытым, когда будущее разрешится в `Ok`.
    ///
    /// # Errors
    /// [`PushErr::Open`], если файл не открылся, [`PushErr::Driver`] — если
    /// не удалось запустить поток воркера.
    pub fn open_in(
        alloc: A,
        path: impl AsRef<Path>,
        mode: OpenMode,
    ) -> impl Future<Output = Result<AsyncFile<A>, PushErr>> + Send + 'static {
        let path = path.as_ref().to_path_buf();
        async move {
            let (reply, answer) = oneshot::channel::<Opened<FileSession, A>>();
            let spawned = std::thread::Builder::new()
                .name("fsdriver-async-file".to_owned())
                .spawn(move || {
                    run_open(
                        path,
                        move |path: &Path| FileSession::open(path, mode),
                        alloc,
                        reply,
                    )
                });
            if let Err(err) = spawned {
                // поток не запустился: отправитель уже уничтожен вместе с
                // замыканием, отвечаем сами
                return Err(PushErr::Driver(err));
            }
            // паника воркера до ответа закрывает отправителя — придёт
            // RecvError вместо ответа, ждать вечно не придётся
            match answer.await {
                // воркер возвращает части держателя, держатель собирает
                // будущее здесь: аллокатор ездит туда-обратно через
                // run_open, чтобы тот не зависел от типа AsyncFile
                Ok(Ok((inner, alloc))) => Ok(AsyncFile { inner, alloc }),
                Ok(Err(err)) => Err(err),
                Err(_) => Err(PushErr::Closed),
            }
        }
    }

    /// Создать файл и открыть его на запись с обрезкой прежнего содержимого
    /// ([`OpenMode::Write`]) и аллокатором `alloc`.
    ///
    /// # Errors
    /// Те же, что и у [`open_in`](Self::open_in).
    pub fn create_in(
        alloc: A,
        path: impl AsRef<Path>,
    ) -> impl Future<Output = Result<AsyncFile<A>, PushErr>> + Send + 'static {
        Self::open_in(alloc, path, OpenMode::Write)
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
    /// Эквивалент [`read_at_in`](Self::read_at_in) с аллокатором файла
    /// (см. [`open_in`](Self::open_in)).
    ///
    /// # Errors
    /// [`PushErr::Read`] при ошибке чтения, [`PushErr::Closed`] — если файл
    /// закрыт, [`PushErr::Driver`] — при ошибке драйвера.
    pub fn read_at(
        &self,
        offset: u64,
        len: usize,
    ) -> impl Future<Output = Result<Vec<u8, A>, PushErr>> + Send + 'static {
        self.read_at_in(self.alloc.clone(), offset, len)
    }

    /// Вариант [`read_at`](Self::read_at) со своим аллокатором `alloc`
    /// (Rust 1.100 [`Allocator`], должен быть [`Send`]: переезжает в поток
    /// воркера).
    ///
    /// Память под результат выделяется именно `alloc` — он может отличаться
    /// от аллокатора файла.
    ///
    /// # Errors
    /// Те же, что и у [`read_at`](Self::read_at).
    pub fn read_at_in<B: Allocator + Send + 'static>(
        &self,
        alloc: B,
        offset: u64,
        len: usize,
    ) -> impl Future<Output = Result<Vec<u8, B>, PushErr>> + Send + 'static {
        dispatch_op(
            Arc::clone(&self.inner),
            self.alloc.clone(),
            move |session: &mut FileSession| session.read_at_in(alloc, offset, len),
        )
    }

    /// Записать `data` целиком, начиная с `offset` (позиция не трогается).
    ///
    /// Возвращает число записанных байт (всегда равно длине `data`, кроме
    /// ошибки). `data` копируется в буфер, выданный аллокатором файла; без
    /// копирования — [`write_at_in`](Self::write_at_in).
    ///
    /// # Errors
    /// [`PushErr::Write`] при ошибке записи, [`PushErr::WriteZero`] — если
    /// драйвер не смог записать ни одного байта, [`PushErr::Closed`] — если
    /// файл закрыт, [`PushErr::Driver`] — при ошибке драйвера.
    pub fn write_at(
        &self,
        offset: u64,
        data: impl AsRef<[u8]>,
    ) -> impl Future<Output = Result<usize, PushErr>> + Send + 'static {
        let data = as_owned_buf(data, &self.alloc);
        self.write_at_in(offset, data)
    }

    /// Вариант [`write_at`](Self::write_at) для вектора с кастомным
    /// аллокатором (Rust 1.100 [`Allocator`], должен быть [`Send`]):
    /// данные пишутся из памяти `data` без копирования в глобальный буфер.
    ///
    /// # Errors
    /// Те же, что и у [`write_at`](Self::write_at).
    pub fn write_at_in<B: Allocator + Send + 'static>(
        &self,
        offset: u64,
        data: Vec<u8, B>,
    ) -> impl Future<Output = Result<usize, PushErr>> + Send + 'static {
        dispatch_op(
            Arc::clone(&self.inner),
            self.alloc.clone(),
            move |session: &mut FileSession| session.write_at_in(offset, data),
        )
    }

    /// Прочитать не больше `len` байт в позиции курсора и продвинуть его на
    /// прочитанное.
    ///
    /// Пустой вектор означает, что файл на этом смещении кончился (EOF).
    /// Буфер результата собирается аллокатором файла.
    ///
    /// # Errors
    /// Те же, что и у [`read_at`](Self::read_at).
    pub fn read_cursor(
        &self,
        len: usize,
    ) -> impl Future<Output = Result<Vec<u8, A>, PushErr>> + Send + 'static {
        self.read_cursor_in(self.alloc.clone(), len)
    }

    /// Вариант [`read_cursor`](Self::read_cursor) со своим аллокатором
    /// (Rust 1.100 [`Allocator`], должен быть [`Send`]).
    ///
    /// # Errors
    /// Те же, что и у [`read_at`](Self::read_at).
    pub fn read_cursor_in<B: Allocator + Send + 'static>(
        &self,
        alloc: B,
        len: usize,
    ) -> impl Future<Output = Result<Vec<u8, B>, PushErr>> + Send + 'static {
        dispatch_op(
            Arc::clone(&self.inner),
            self.alloc.clone(),
            move |session: &mut FileSession| session.read_cursor_in(alloc, len),
        )
    }

    /// Записать `data` в позиции курсора и продвинуть его на записанное.
    ///
    /// Возвращает число записанных байт (всегда равно длине `data`, кроме
    /// ошибки). `data` копируется в буфер, выданный аллокатором файла; без
    /// копирования — [`write_cursor_in`](Self::write_cursor_in).
    ///
    /// # Errors
    /// Те же, что и у [`write_at`](Self::write_at).
    pub fn write_cursor(
        &self,
        data: impl AsRef<[u8]>,
    ) -> impl Future<Output = Result<usize, PushErr>> + Send + 'static {
        let data = as_owned_buf(data, &self.alloc);
        self.write_cursor_in(data)
    }

    /// Вариант [`write_cursor`](Self::write_cursor) для вектора с кастомным
    /// аллокатором (Rust 1.100 [`Allocator`], должен быть [`Send`]).
    ///
    /// # Errors
    /// Те же, что и у [`write_at`](Self::write_at).
    pub fn write_cursor_in<B: Allocator + Send + 'static>(
        &self,
        data: Vec<u8, B>,
    ) -> impl Future<Output = Result<usize, PushErr>> + Send + 'static {
        dispatch_op(
            Arc::clone(&self.inner),
            self.alloc.clone(),
            move |session: &mut FileSession| session.write_cursor_in(data),
        )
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
        dispatch_op(
            Arc::clone(&self.inner),
            self.alloc.clone(),
            move |session: &mut FileSession| session.seek_to(from),
        )
    }

    /// Текущая позиция (курсор) воркера — та, с которой работают
    /// [`read_cursor`](Self::read_cursor) и [`write_cursor`](Self::write_cursor).
    ///
    /// # Errors
    /// [`PushErr::Closed`], если файл закрыт.
    pub fn position(&self) -> impl Future<Output = Result<u64, PushErr>> + Send + 'static {
        dispatch_op(
            Arc::clone(&self.inner),
            self.alloc.clone(),
            |session: &mut FileSession| Ok(session.position()),
        )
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
        // `self` разбирается: задача (и её аллокатор) уходят в будущее
        let inner = self.inner;
        dispatch_op(inner, self.alloc, move |session: &mut FileSession| {
            let result = session.close();
            // флаг гасим в той же задаче, что и закрывает файл
            open.store(false, Ordering::SeqCst);
            result
        })
    }
}

/// Открытая директория асинхронного слоя — по образцу [`AsyncFile`]:
/// поток-воркер с [`DirSession`] и канал команд к нему.
///
/// * [`open`](Self::open) / [`open_in`](Self::open_in) запускают поток
///   воркера; сессия живёт только в нём и поток не покидает;
/// * операции возвращают [`Future`], который ждёт ответа воркера — ждите
///   его через [`block_on`](crate::block_on);
/// * [`close`](Self::close) закрывает директорию явно; без неё файл
///   (директория) закроется, когда последний держатель [`AsyncDir`] будет
///   отброшен: воркер увидит разрыв канала и закроет сессию;
/// * после закрытия любая операция возвращает [`PushErr::Closed`].
///
/// Тип клонируется: клон — это второй дескриптор того же открытого файла
/// (закрытие одного не мешает остальным — они получают [`PushErr::Closed`]).
///
/// Тип является [`Send`]: им можно пользоваться из любого потока, сама
/// сессия поток не покидает. [`Sync`] для него — свойство аллокатора:
/// `AsyncDir<A>: Sync` выполняется только при `A: Sync` (см.
/// [`AsyncFile`]).
///
/// Вложенные объекты задаются именем — ровно одним обычным компонентом
/// пути (см. [`DirSession::create_dir`]): абсолютные пути, `..` и
/// разделители отклоняются с [`PushErr::BadName`].
///
/// Параметр `A` — аллокатор директории ([`std::alloc::Allocator`], по
/// умолчанию [`Global`]): им боксуются задачи воркера и собирается вектор
/// [`list`](Self::list). Должен быть [`Clone`] (нужен каждому клона),
/// [`Send`] (переезжает в поток воркера) и `'static`; [`Sync`] не требуется.
#[derive(Clone)]
pub struct AsyncDir<A: Allocator = Global> {
    inner: Arc<Inner<DirSession, A>>,
    /// Аллокатор директории: им боксуются задачи воркера и вектор
    /// [`list`](Self::list) — см. поле [`AsyncFile::alloc`].
    alloc: A,
}

impl<A: Allocator> fmt::Debug for AsyncDir<A> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AsyncDir")
            .field("path", &self.inner.path)
            // поле, а не is_open(): тот метод требует более широких границ
            .field("open", &self.inner.open.load(Ordering::Acquire))
            .finish_non_exhaustive()
    }
}

/// Общий [`IoDriver`] всех [`AsyncDir`]: создаётся один раз на процесс.
///
/// [`DirSession`] устроена с драйвером — ради его пула для `spawn_*`-
/// операций; слой `AsyncDir` их не показывает (все операции идут в потоке
/// воркера). Конфигурация пула — полная ([`IoDriverConfig`]) и задаётся
/// до первого обращения через [`AsyncDir::init_pool`]: выигрывает первый
/// вызов — этот или первый [`AsyncDir::open`] с [`IoDriverConfig::default`].
static SHARED_DRIVER: OnceLock<IoDriver> = OnceLock::new();

fn shared_driver() -> &'static IoDriver {
    SHARED_DRIVER.get_or_init(IoDriver::new)
}

/// Открытие директории с аллокатором [`Global`]: [`open`](Self::open).
/// Свой аллокатор — у [`open_in`](AsyncDir::open_in).
impl AsyncDir<Global> {
    /// Открыть директорию `path`.
    ///
    /// Возвращает [`Future`]: поток воркера запускается в момент первого
    /// опроса, а директория считается открытой, когда будущее разрешится
    /// в `Ok`.
    ///
    /// # Errors
    /// [`PushErr::Open`], если пути нет, он ведёт не к директории или
    /// дескриптор открыть не удалось, [`PushErr::Driver`] — если не удалось
    /// запустить поток воркера.
    pub fn open(
        path: impl AsRef<Path>,
    ) -> impl Future<Output = Result<AsyncDir<Global>, PushErr>> + Send + 'static {
        Self::open_in(Global, path)
    }

    /// Полностью настроить пул общего драйвера директорий: все поля
    /// [`IoDriverConfig`] — число потоков, привязка к ядрам, размер стека,
    /// число шардов, размер чанка.
    ///
    /// Драйвер создаётся один раз на процесс, поэтому выигрывает первый
    /// вызов: либо этот, либо первый [`open`](Self::open), если настройка
    /// не понадобилась. Повторный вызов (и вызов после первого открытия)
    /// возвращает `false` — настройка игнорируется.
    ///
    /// ```
    /// use fsdriver::{AsyncDir, IoDriverConfig};
    ///
    /// // до первого открытия директории пул ещё можно настроить
    /// let _configured = AsyncDir::init_pool(IoDriverConfig {
    ///     num_threads: Some(4),
    ///     ..IoDriverConfig::default()
    /// });
    /// ```
    pub fn init_pool(config: IoDriverConfig) -> bool {
        // пул не строим зря, если драйвер уже создан
        if SHARED_DRIVER.get().is_some() {
            return false;
        }
        SHARED_DRIVER.set(IoDriver::with_config(config)).is_ok()
    }
}

impl<A> AsyncDir<A>
where
    A: Allocator + Clone + Send + 'static,
{
    /// Открыть директорию `path` с аллокатором `alloc` (Rust 1.100
    /// [`Allocator`]).
    ///
    /// Аллокатор сквозной: им выделяются задачи воркера (боксы команд) и
    /// вектор [`list`](Self::list); вариант [`list_in`](Self::list_in)
    /// может передать и другой аллокатор.
    ///
    /// Возвращает [`Future`]: поток воркера запускается в момент первого
    /// опроса, а директория считается открытой, когда будущее разрешится
    /// в `Ok`.
    ///
    /// # Errors
    /// Те же, что и у [`open`](Self::open).
    pub fn open_in(
        alloc: A,
        path: impl AsRef<Path>,
    ) -> impl Future<Output = Result<AsyncDir<A>, PushErr>> + Send + 'static {
        let path = path.as_ref().to_path_buf();
        async move {
            let (reply, answer) = oneshot::channel::<Opened<DirSession, A>>();
            let spawned = std::thread::Builder::new()
                .name("fsdriver-async-dir".to_owned())
                .spawn(move || {
                    run_open(
                        path,
                        move |path: &Path| shared_driver().open_dir(path),
                        alloc,
                        reply,
                    )
                });
            if let Err(err) = spawned {
                // поток не запустился: отправитель уже уничтожен вместе с
                // замыканием, отвечаем сами
                return Err(PushErr::Driver(err));
            }
            // паника воркера до ответа закрывает отправителя — придёт
            // RecvError вместо ответа, ждать вечно не придётся
            match answer.await {
                Ok(Ok((inner, alloc))) => Ok(AsyncDir { inner, alloc }),
                Ok(Err(err)) => Err(err),
                Err(_) => Err(PushErr::Closed),
            }
        }
    }

    /// Путь директории, запомненный при открытии.
    pub fn path(&self) -> &Path {
        self.inner.path.as_path()
    }

    /// Открыта ли директория прямо сейчас: `false` после завершения
    /// [`close`](Self::close) или закрытия воркером.
    pub fn is_open(&self) -> bool {
        self.inner.open.load(Ordering::Acquire)
    }

    /// Прочитать содержимое директории, отсортированное по имени.
    ///
    /// Вектор [`DirEntry`] собирается аллокатором директории (см.
    /// [`open_in`](Self::open_in)).
    ///
    /// # Errors
    /// [`PushErr::List`] если директорию прочитать не удалось,
    /// [`PushErr::Closed`] — если директория закрыта, [`PushErr::Driver`]
    /// — при ошибке драйвера.
    pub fn list(&self) -> impl Future<Output = Result<Vec<DirEntry, A>, PushErr>> + Send + 'static {
        self.list_in(self.alloc.clone())
    }

    /// Вариант [`list`](Self::list) со своим аллокатором `alloc`
    /// (Rust 1.100 [`Allocator`], должен быть [`Send`]: переезжает в поток
    /// воркера).
    ///
    /// Память под результат выделяется именно `alloc` — он может отличаться
    /// от аллокатора директории.
    ///
    /// # Errors
    /// Те же, что и у [`list`](Self::list).
    pub fn list_in<B: Allocator + Send + 'static>(
        &self,
        alloc: B,
    ) -> impl Future<Output = Result<Vec<DirEntry, B>, PushErr>> + Send + 'static {
        dispatch_op(
            Arc::clone(&self.inner),
            self.alloc.clone(),
            move |session: &mut DirSession| session.list_in(alloc),
        )
    }

    /// Создать вложенную директорию с именем `name`.
    ///
    /// # Errors
    /// [`PushErr::BadName`] если `name` не является одним обычным компонентом
    /// пути, [`PushErr::Create`] — если создать не удалось,
    /// [`PushErr::Closed`] — если директория закрыта, [`PushErr::Driver`]
    /// — при ошибке драйвера.
    pub fn create_dir(
        &self,
        name: impl AsRef<OsStr>,
    ) -> impl Future<Output = Result<(), PushErr>> + Send + 'static {
        let name = name.as_ref().to_os_string();
        dispatch_op(
            Arc::clone(&self.inner),
            self.alloc.clone(),
            move |session: &mut DirSession| session.create_dir(&name),
        )
    }

    /// Удалить вложенную директорию `name` (она должна быть пустой).
    ///
    /// # Errors
    /// [`PushErr::BadName`] если `name` не является одним обычным компонентом
    /// пути, [`PushErr::Remove`] — если удалить не удалось (в том числе
    /// директория не пуста), [`PushErr::Closed`] — если директория закрыта,
    /// [`PushErr::Driver`] — при ошибке драйвера.
    pub fn remove_dir(
        &self,
        name: impl AsRef<OsStr>,
    ) -> impl Future<Output = Result<(), PushErr>> + Send + 'static {
        let name = name.as_ref().to_os_string();
        dispatch_op(
            Arc::clone(&self.inner),
            self.alloc.clone(),
            move |session: &mut DirSession| session.remove_dir(&name),
        )
    }

    /// Закрыть директорию явно.
    ///
    /// Функцию можно вызывать повторно на клоне: повторное закрытие (и любая
    /// операция после закрытия) возвращает [`PushErr::Closed`], а дескриптор
    /// при этом не закрывается второй раз. Если `close()` не вызывать,
    /// директория закроется, когда последний держатель [`AsyncDir`] будет
    /// отброшен.
    ///
    /// # Errors
    /// [`PushErr::Closed`], если директория уже закрыта, [`PushErr::Driver`]
    /// — если драйвер упал во время операции.
    pub fn close(self) -> impl Future<Output = Result<(), PushErr>> + Send + 'static {
        let open = Arc::clone(&self.inner.open);
        // `self` разбирается: задача (и её аллокатор) уходят в будущее
        let inner = self.inner;
        dispatch_op(inner, self.alloc, move |session: &mut DirSession| {
            let result = session.close();
            // флаг гасим в той же задаче, что и закрывает директорию
            open.store(false, Ordering::SeqCst);
            result
        })
    }
}

/// Общее состояние сессии воркера: канал команд, путь и флаг открытости.
///
/// Параметр `S` — сессия, которая живёт в потоке воркера ([`FileSession`]
/// у [`AsyncFile`], [`DirSession`] у [`AsyncDir`]), `A` — аллокатор задач.
/// Клонов держателя сколько угодно — они делят один [`Arc`].
/// Аллокатор здесь намеренно не лежит: `Arc<T>: Send` требует
/// `T: Sync`, а это вынуждало бы требовать `A: Sync` у каждого
/// [`AsyncFile::open_in`] — см. поле [`AsyncFile::alloc`].
struct Inner<S, A: Allocator> {
    tx: UnboundedSender<SessionWork<S, A>>,
    path: PathBuf,
    open: Arc<AtomicBool>,
}

impl<S, A: Allocator> Inner<S, A> {
    /// Отправить задачу воркеру.
    ///
    /// Если воркер уже умер, задача отбрасывается: отправленный в неё
    /// `oneshot`-отправитель закроется вместе с ней, и ожидающий получит
    /// [`PushErr::Closed`] — зависшего ожидания не бывает.
    fn dispatch(&self, work: SessionWork<S, A>) {
        drop(self.tx.send(work));
    }
}

/// Работа задачи: мутабельный доступ к сессии воркера (`FileSession` или
/// `DirSession`); вызывается с `None`, если файл уже закрыт. Бокс
/// выделяется аллокатором сессии — поэтому [`AsyncFile`] и [`AsyncDir`]
/// несут параметр `A`.
type SessionWork<S, A> = Box<dyn FnOnce(&mut Option<S>) + Send, A>;

/// Части держателя, которые воркер возвращает при открытии: «внутри»
/// (канал, путь, флаг открытости) и аллокатор. Держатель
/// ([`AsyncFile`]/[`AsyncDir`]) собирает себя сам после ответа — так
/// [`run_open`] не зависит от типа держателя.
type Opened<S, A> = Result<(Arc<Inner<S, A>>, A), PushErr>;

/// Скопировать данные в вектор, выданный аллокатором `alloc`.
///
/// Обычные методы записи принимают `impl AsRef<[u8]>` (срез, массив, вектор),
/// но задача уходит в поток воркера — значению нужен собственный буфер.
/// Без копирования данных можно передать своё через [`AsyncFile::write_at_in`].
fn as_owned_buf<A: Allocator + Clone>(data: impl AsRef<[u8]>, alloc: &A) -> Vec<u8, A> {
    let slice = data.as_ref();
    let mut buf = Vec::with_capacity_in(slice.len(), alloc.clone());
    buf.extend_from_slice(slice);
    buf
}

/// Положить задачу в канал воркера и дождаться ответа через
/// [`oneshot`]-канал `asyncband`.
///
/// Задача боксуется аллокатором держателя (`alloc` — поле [`AsyncFile`] /
/// [`AsyncDir`], передаётся сюда явно, потому что [`Inner`] его не хранит).
///
/// Вызывается из [`Future`], поэтому задача уходит воркеру только в момент
/// первого опроса — так же, как тело `async fn` в `compio::fs`. Блокирующей
/// синхронизации здесь нет: ожидающий лишь ждёт `oneshot`, а воркер кладёт
/// ответ синхронным `send`.
async fn dispatch_op<S, A, T, F>(inner: Arc<Inner<S, A>>, alloc: A, work: F) -> Result<T, PushErr>
where
    A: Allocator + Send + 'static,
    T: Send + 'static,
    F: FnOnce(&mut S) -> Result<T, PushErr> + Send + 'static,
{
    let (reply, answer) = oneshot::channel::<Result<T, PushErr>>();
    let task: SessionWork<S, A> = Box::new_in(
        move |session: &mut Option<S>| {
            let answer = match session.as_mut() {
                Some(session) => work(session),
                None => Err(PushErr::Closed),
            };
            // получатель мог отпасть (будущее отброшено) — ответить некуда
            drop(reply.send(answer));
        },
        alloc,
    );
    inner.dispatch(task);
    // закрытый отправитель (воркер умер, задача не выполнена) даёт RecvError
    match answer.await {
        Ok(result) => result,
        Err(_) => Err(PushErr::Closed),
    }
}

/// Тело потока воркера: открыть сессию, отвечать на задачи, закрыть её.
///
/// `open_session` открывает сессию в потоке воркера ([`FileSession::open`]
/// у файлов, [`IoDriver::open_dir`] у директорий); в ответ уходит не сама
/// сессия (она поток не покидает), а разобранный держатель — `(inner, alloc)`.
/// Ответ идёт через [`oneshot`]-канал `asyncband`: если воркер не доживёт
/// до ответа (например, упадёт при открытии), отправитель закроется при
/// раскрутке стека — ожидающий получит ошибку, а не вечное ожидание.
fn run_open<S, A>(
    path: PathBuf,
    open_session: impl FnOnce(&Path) -> Result<S, PushErr>,
    alloc: A,
    reply: oneshot::Sender<Opened<S, A>>,
) where
    A: Allocator + Send + 'static,
{
    let open = Arc::new(AtomicBool::new(true));
    let session = match open_session(&path) {
        Ok(session) => session,
        Err(err) => {
            drop(reply.send(Err(err)));
            return;
        }
    };
    let (tx, rx) = unbounded();
    let inner = Arc::new(Inner {
        tx,
        path,
        open: Arc::clone(&open),
    });
    drop(reply.send(Ok((Arc::clone(&inner), alloc))));
    // отпускаем свою ссылку: воркер должен жить ровно столько, сколько
    // живут держатели AsyncFile/AsyncDir, иначе канал не разорвётся никогда
    drop(inner);
    run_worker(rx, session, open);
}

/// Цикл воркера: разбор задач, пока последний владелец не отпустит сессию.
///
/// Воркер — выделенный поток, поэтому ждёт очередь через
/// [`FutureExt::block_on`] из `asyncband::blocking` — это ровно тот случай,
/// для которого модуль создан (синхронный код, а не экзекьютор). Паника в
/// задаче не роняет воркера: её `oneshot`-отправитель закрывается при
/// раскрутке стека, ожидающий получает ошибку, сессия остаётся рабочей.
fn run_worker<S, A: Allocator>(
    mut rx: UnboundedReceiver<SessionWork<S, A>>,
    session: S,
    open: Arc<AtomicBool>,
) {
    /// Гасит флаг открытости при любом выходе из потока, включая панику.
    struct CloseFlag(Arc<AtomicBool>);
    impl Drop for CloseFlag {
        fn drop(&mut self) {
            self.0.store(false, Ordering::SeqCst);
        }
    }
    let _flag = CloseFlag(open);

    let mut session = Some(session);
    while let Ok(work) = rx.recv().block_on() {
        drop(catch_unwind(AssertUnwindSafe(|| work(&mut session))));
    }
    // очередь пуста и все отправители ушли: последний владелец отпустил
    // сессию — она закроется при выходе из потока (RAII сессии)
}

#[cfg(test)]
mod tests {
    use super::super::io::block_on;
    use super::super::testing::{BumpAlloc, CountingAlloc, cleanup_dir, cleanup_file, test_path};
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

    /// Аллокатор файла сквозной ([`AsyncFile::open_in`]): им боксуются
    /// задачи воркера и собираются буферы обычных методов; после закрытия и
    /// drop всех буферов освобождается ровно столько, сколько выделено.
    #[test]
    fn async_file_open_in_allocator_is_end_to_end() {
        let path = test_path("fs", "open_in");
        cleanup_file(&path);
        let alloc = CountingAlloc::default();

        assert_send_sync::<AsyncFile<CountingAlloc>>();
        let file = block_on(AsyncFile::open_in(
            alloc.clone(),
            &path,
            OpenMode::ReadWrite,
        ))
        .expect("open_in должен открыть файл");

        // запись обычным методом: и буфер `data`, и задача воркера
        // выделяются аллокатором файла
        let n = block_on(file.write_cursor(&b"allocator"[..])).expect("запись должна пройти");
        assert_eq!(n, 9, "write_cursor пишет все байты");
        assert!(
            alloc.allocations() > 0,
            "задачи воркера и буферы должны выделяться аллокатором файла"
        );

        let data = block_on(file.read_at(0, 100)).expect("read_at должен прочитать файл");
        assert_eq!(
            data.as_slice(),
            &b"allocator"[..],
            "read_at возвращает содержимое файла"
        );

        block_on(file.close()).expect("close должен закрыть файл");
        drop(data);

        // воркер освобождает бокс задачи после её выполнения — даём ему
        // время, затем сверяем счётчики
        for _ in 0..50 {
            if alloc.deallocations() == alloc.allocations() {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(2));
        }
        assert_eq!(
            alloc.deallocations(),
            alloc.allocations(),
            "после close и drop всех буферов освободиться должно ровно \
             столько, сколько выделено"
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

    /// Арена `bumpalo` как аллокатор файла **вместе** с глобальным:
    /// файл открывается бамповым аллокатором (который не `Sync` —
    /// границы `open_in` этого больше не требуют), запись идёт буфером
    /// бампа, а чтение — попеременно буфером [`Global`] и бампа.
    #[test]
    fn async_file_bump_allocator_works_together_with_global() {
        use std::alloc::Global;

        let path = test_path("fs", "bump");
        cleanup_file(&path);
        let bump = BumpAlloc::new();

        // `!Sync`-арена проходит границы open_in: нужен только Send
        let file = block_on(AsyncFile::open_in(bump.clone(), &path, OpenMode::ReadWrite))
            .expect("open_in с бамповым аллокатором должен открыть файл");

        // запись: буфер `data` собирается аллокатором файла (бамп)
        let n = block_on(file.write_cursor(&b"bump+global"[..]))
            .expect("запись бамповым буфером должна пройти");
        assert_eq!(n, 11, "write_cursor пишет все байты");
        assert!(
            bump.bytes() > 0,
            "бамп-аллокатор файла должен был выделять память задач и буферов"
        );

        // чтение буфером глобального аллокатора при бамповом аллокаторе файла
        let via_global = block_on(file.read_at_in(Global, 0, 100))
            .expect("чтение глобальным буфером должно пройти");
        assert_eq!(
            via_global.as_slice(),
            &b"bump+global"[..],
            "буфер Global видит записанные бампом данные"
        );

        // чтение буфером самого бампа
        let via_bump = block_on(file.read_at_in(bump.clone(), 0, 100))
            .expect("чтение бамповым буфером должно пройти");
        assert_eq!(
            via_bump.as_slice(),
            &b"bump+global"[..],
            "бамповый буфер видит данные файла"
        );
        assert!(
            bump.bytes() > 0,
            "бамп продолжает выделять и после первых операций"
        );

        block_on(file.close()).expect("close должен закрыть файл");
        cleanup_file(&path);
    }

    /// Обратная сторона «вместе»: файл с [`Global`]-аллокатором, а буферы —
    /// бамповые: запись из памяти арены и чтение в арену.
    #[test]
    fn async_file_global_file_with_bump_buffers() {
        let path = test_path("fs", "bump_buf");
        cleanup_file(&path);
        let bump = BumpAlloc::new();

        let file = block_on(AsyncFile::open(&path, OpenMode::ReadWrite))
            .expect("open ReadWrite должен открыть файл");

        // запись без копирования: данные лежат в бамповой арене
        let mut payload: Vec<u8, BumpAlloc> = Vec::with_capacity_in(11, bump.clone());
        payload.extend_from_slice(b"bump+global");
        assert!(
            bump.bytes() >= payload.len(),
            "сам вектор должен жить в арене: {} байт",
            bump.bytes()
        );
        let n = block_on(file.write_at_in(0, payload)).expect("запись из арены");
        assert_eq!(n, 11, "write_at_in пишет все байты");

        // чтение буфером бампа при файловом Global
        let data =
            block_on(file.read_at_in(bump.clone(), 0, 100)).expect("чтение бамповым буфером");
        assert_eq!(
            data.as_slice(),
            &b"bump+global"[..],
            "бамповый буфер читает файл с Global-аллокатором"
        );

        block_on(file.close()).expect("close должен закрыть файл");
        cleanup_file(&path);
    }

    /// Директория живёт в своём потоке-воркере: листинг, создание и
    /// удаление вложенной директории, [`Send`] + [`Sync`] держателя и
    /// [`PushErr::Closed`] после `close()`.
    #[test]
    fn async_dir_open_list_create_remove_roundtrip() {
        let root = test_path("fs", "dir");
        cleanup_dir(&root);
        let missing = test_path("fs", "dir_missing");

        // открытие несуществующей директории — ошибка, а не паника
        let err = block_on(AsyncDir::open(&missing))
            .expect_err("открытие несуществующей директории должно падать");
        assert!(
            matches!(err, PushErr::Open(_)),
            "ожидалась ошибка открытия, получено {err:?}"
        );

        std::fs::create_dir(&root).expect("подготовить тестовую директорию");
        std::fs::write(root.join("file.txt"), b"x").expect("создать файл-заполнитель");

        assert_send_sync::<AsyncDir>();
        let dir = block_on(AsyncDir::open(&root)).expect("open должен открыть директорию");
        assert_eq!(dir.path(), root.as_path(), "path запоминает путь открытия");
        assert!(
            dir.is_open(),
            "свежеоткрытая директория должна быть открытой"
        );

        let entries = block_on(dir.list()).expect("list должен прочитать содержимое");
        assert!(
            entries.iter().any(|e| e.name == "file.txt"),
            "файл file.txt должен быть в списке"
        );

        block_on(dir.create_dir("child")).expect("create_dir должен создать поддиректорию");
        let entries = block_on(dir.list()).expect("list после create_dir");
        assert!(
            entries.iter().any(|e| e.is_dir && e.name == "child"),
            "child должна быть в списке и помечена директорией"
        );

        // вложенные объекты — только одно обычное имя компонента пути
        let err = block_on(dir.create_dir("..")).expect_err("create_dir(..) должен падать");
        assert!(
            matches!(err, PushErr::BadName(_)),
            "ожидалась ошибка BadName, получено {err:?}"
        );

        block_on(dir.remove_dir("child")).expect("remove_dir должен удалить пустую поддиректорию");
        let second = dir.clone();
        block_on(dir.close()).expect("close должен закрыть директорию");
        assert!(
            !second.is_open(),
            "флаг открытости общий: после close оба видят закрытие"
        );

        let err = block_on(second.list()).expect_err("list после close должен падать");
        assert!(
            matches!(err, PushErr::Closed),
            "ожидалась ошибка Closed, получено {err:?}"
        );

        cleanup_dir(&root);
    }

    /// Аллокатор директории сквозной ([`AsyncDir::open_in`]): им боксуются
    /// задачи воркера и собирается вектор [`list`]; бамповая арена
    /// (не `Sync`) работает вместе с глобальным аллокатором.
    #[test]
    fn async_dir_open_in_allocator_is_end_to_end() {
        use std::alloc::Global;

        let root = test_path("fs", "dir_alloc");
        cleanup_dir(&root);
        std::fs::create_dir(&root).expect("подготовить тестовую директорию");
        std::fs::write(root.join("a.txt"), b"a").expect("создать файл-заполнитель");
        let bump = BumpAlloc::new();

        // `!Sync`-арена проходит границы open_in: нужен только Send
        let dir = block_on(AsyncDir::open_in(bump.clone(), &root))
            .expect("open_in с бамповым аллокатором должен открыть директорию");
        assert_send_future(dir.list());

        // листинг вектором, собранным аллокатором директории (бамп)
        let entries = block_on(dir.list()).expect("list должен прочитать содержимое");
        assert!(
            !entries.as_slice().is_empty(),
            "в директории должен быть хотя бы файл a.txt"
        );
        assert!(
            bump.bytes() > 0,
            "бамп-аллокатор директории должен был выделять память задач и вектора"
        );

        // чтение вектором глобального аллокатора при бамповом аллокаторе
        let via_global = block_on(dir.list_in(Global)).expect("list_in(Global) должен прочитать");
        assert!(
            via_global.iter().any(|e| e.name == "a.txt"),
            "глобальный буфер видит содержимое директории"
        );

        block_on(dir.close()).expect("close должен закрыть директорию");
        cleanup_dir(&root);
    }

    /// RAII: отброшенный [`AsyncDir`] отрывает канал — воркер закрывает
    /// сессию, и директория освобождается без явного `close()`.
    #[cfg(windows)]
    #[test]
    fn async_dir_drop_releases_directory() {
        let root = test_path("fs", "dir_drop");
        cleanup_dir(&root);
        std::fs::create_dir(&root).expect("подготовить тестовую директорию");

        let dir = block_on(AsyncDir::open(&root)).expect("open должен открыть директорию");
        assert!(
            !try_open_exclusive(&root, true),
            "директория должна быть занятой живым AsyncDir"
        );
        drop(dir);
        assert!(
            wait_until_free(&root, true),
            "после Drop директория должна быть полностью свободна"
        );

        cleanup_dir(&root);
    }

    /// Настройка пула общего драйвера — «первый вызов побеждает»:
    /// повторный `init_pool` отклоняется, а драйвер от настройки
    /// не ломается: директория открывается, читается и закрывается.
    #[test]
    fn async_dir_init_pool_first_call_wins() {
        let first = AsyncDir::init_pool(IoDriverConfig::default());
        let second = AsyncDir::init_pool(IoDriverConfig {
            num_threads: Some(2),
            ..IoDriverConfig::default()
        });
        assert!(
            !second,
            "повторная настройка пула должна отклоняться (первый вызов: {first})"
        );

        let root = test_path("fs", "dir_pool");
        cleanup_dir(&root);
        std::fs::create_dir(&root).expect("подготовить тестовую директорию");
        std::fs::write(root.join("pool.txt"), b"p").expect("создать файл-заполнитель");

        let dir = block_on(AsyncDir::open(&root)).expect("open должен открыть директорию");
        let entries = block_on(dir.list()).expect("list должен прочитать содержимое");
        assert!(
            entries.iter().any(|e| e.name == "pool.txt"),
            "файл pool.txt должен быть в списке"
        );
        block_on(dir.close()).expect("close должен закрыть директорию");

        cleanup_dir(&root);
    }

    /// Тест на 8 потоках: конфиг `num_threads: Some(8)` даёт пул ровно
    /// из 8 воркеров, а восемь потоков параллельно работают со слоем —
    /// в каждом своя задача в пул, свой файл и своя директория.
    #[test]
    fn async_layer_eight_threads() {
        let cfg = IoDriverConfig {
            num_threads: Some(8),
            thread_per_core: false,
            ..IoDriverConfig::default()
        };

        // настройка тем же конфигом, что принимает init_pool
        let local = IoDriver::with_config(cfg.clone());
        assert_eq!(
            local.pool().num_threads(),
            8,
            "конфиг num_threads: Some(8) должен давать пул из 8 воркеров"
        );

        // общий драйвер директорий пытаемся поставить на 8; если его уже
        // настроил другой тест — сверять нечего, конфиг там уже задан
        let shared_won = AsyncDir::init_pool(cfg);
        if shared_won {
            assert_eq!(
                shared_driver().pool().num_threads(),
                8,
                "общий пул директорий должен получить настроенные 8 воркеров"
            );
        }

        let mut threads = Vec::new();
        for i in 0..8 {
            let local = local.clone();
            threads.push(std::thread::spawn(move || {
                // по задаче в 8-поточный пул: восемь ожидающих задач
                // не переполняют его
                let task = local.spawn(move || i * i);
                assert_eq!(
                    block_on(task),
                    i * i,
                    "задача пула должна вернуть i*i для потока {i}"
                );

                // файл: запись → чтение → закрытие
                let path = test_path("fs", &format!("t8_file_{i}"));
                cleanup_file(&path);
                let file = block_on(AsyncFile::open(&path, OpenMode::ReadWrite))
                    .expect("open должен открыть файл");
                let payload = format!("thread-{i}").into_bytes();
                let n =
                    block_on(file.write_cursor(payload.as_slice())).expect("запись должна пройти");
                assert_eq!(n, payload.len(), "write_cursor пишет все байты");
                let data = block_on(file.read_at(0, 100)).expect("чтение должно пройти");
                assert_eq!(
                    data.as_slice(),
                    payload.as_slice(),
                    "прочитанное должно совпасть с записанным в потоке {i}"
                );
                block_on(file.close()).expect("close должен закрыть файл");
                cleanup_file(&path);

                // директория: создать → листинг → удалить → закрыть
                let root = test_path("fs", &format!("t8_dir_{i}"));
                cleanup_dir(&root);
                std::fs::create_dir(&root).expect("подготовить тестовую директорию");
                let dir = block_on(AsyncDir::open(&root)).expect("open должен открыть директорию");
                block_on(dir.create_dir("child")).expect("create_dir должен создать поддиректорию");
                let entries = block_on(dir.list()).expect("list должен прочитать содержимое");
                assert!(
                    entries.iter().any(|e| e.name == "child"),
                    "child должна быть в списке потока {i}"
                );
                block_on(dir.remove_dir("child")).expect("remove_dir должен удалить поддиректорию");
                block_on(dir.close()).expect("close должен закрыть директорию");
                cleanup_dir(&root);
            }));
        }
        for (i, thread) in threads.into_iter().enumerate() {
            if thread.join().is_err() {
                panic!("поток {i} должен завершиться без паники");
            }
        }
    }
}
