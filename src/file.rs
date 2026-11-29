//! Файлы: [`OpenMode`], [`FileSession`] и файловые операции [`IoDriver`].
//!
//! [`FileSession`] — RAII-структура: файл закрывается явно в
//! [`FileSession::close`] и автоматически при [`Drop`], причём дескриптор
//! забирается ровно в одном из этих двух мест, поэтому двойного закрытия не
//! бывает. После закрытия любая операция возвращает [`PushErr::Closed`].
//!
//! Если операций с файлом несколько, удобнее [`FileSession`]: открывает файл
//! один раз, помнит позицию (курсор) и позволяет читать/писать по смещению
//! ([`FileSession::read_at`], [`FileSession::write_at`]) или подряд, двигая
//! курсор ([`FileSession::read_cursor`], [`FileSession::write_cursor`],
//! [`std::io::Read`], [`std::io::Write`], [`std::io::Seek`]). Закрывается
//! явно через [`FileSession::close`] или [`Drop`] — закрывать сразу после
//! записи не нужно.
//!
//! У буферных операций есть варианты `_in` с кастомным аллокатором Rust
//! 1.100 ([`std::alloc::Allocator`]): [`FileSession::read_at_in`],
//! [`FileSession::read_all_in`], [`FileSession::write_at_in`],
//! [`FileSession::read_cursor_in`], [`FileSession::write_cursor_in`], а также
//! [`IoDriver::read_file_in`], [`IoDriver::write_file_in`],
//! [`IoDriver::append_file_in`] и `spawn_*_in`. Обычные методы — обёртки
//! над ними с аллокатором [`std::alloc::Global`].

use std::alloc::{Allocator, Global};
use std::fmt;
use std::future::Future;
use std::io::{self, SeekFrom};
use std::path::{Path, PathBuf};

use compio::BufResult;
use compio::buf::IntoInner;
use compio::driver::{
    AsRawFd, OwnedFd, Proactor, SharedFd,
    op::{CloseFile, ReadAt, WriteAt},
};

use super::buf::AllocBuf;
use super::io::{IoDriver, PushErr, file_to_raw, push_and_wait, raw_to_owned};

/// Режим открытия файла.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum OpenMode {
    /// Только чтение.
    #[default]
    Read,
    /// Запись с созданием и обрезкой файла.
    Write,
    /// Запись в конец файла (создаёт, если нет).
    ///
    /// Смещение вычисляется по `std::fs::metadata` в момент открытия, поэтому
    /// при конкурентной дозаписи из нескольких процессов записи могут
    /// наложиться.
    Append,
    /// Чтение и запись (файл создаётся, если нет).
    ReadWrite,
}

/// Открытый файл: один `Proactor` + один дескриптор + позиция (курсор).
///
/// RAII-контракт:
/// * [`FileSession::close`] — явное закрытие через операцию [`CloseFile`];
/// * [`Drop`] — гарантирует закрытие дескриптора, даже если `close()` не
///   вызывался (и ничего не делает, если файл уже закрыт: дескриптор
///   забирается ровно в одном из двух мест, поэтому двойного закрытия нет);
/// * после закрытия любая операция возвращает [`PushErr::Closed`] вместо
///   работы с чужим дескриптором.
///
/// # Позиция (курсор)
/// Как и [`std::fs::File`], сессия помнит текущую позицию: [`read_cursor`],
/// [`write_cursor`] и трейты [`std::io::Read`], [`std::io::Write`],
/// [`std::io::Seek`] работают именно с ней, продвигая её после каждой
/// операции. Поэтому файл можно открыть один раз и писать в него
/// сколько угодно раз, не переоткрывая. Методы `*_at` позицию не трогают и
/// задают смещение явно.
///
/// Для [`OpenMode::Append`] курсор ставится в конец файла — так же, как это
/// делает [`append`](std::fs::OpenOptions::append).
///
/// [`read_cursor`]: Self::read_cursor
/// [`write_cursor`]: Self::write_cursor
///
/// Тип не является `Send`: им можно пользоваться только в том потоке, где он
/// был открыт.
pub struct FileSession {
    driver: Proactor,
    /// [`None`] после [`FileSession::close`].
    fd: Option<SharedFd<OwnedFd>>,
    /// Путь, запомненный при открытии (нужен для [`SeekFrom::End`]).
    path: PathBuf,
    /// Текущая позиция (курсор).
    position: u64,
}

impl fmt::Debug for FileSession {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FileSession")
            .field("path", &self.path)
            .field("position", &self.position)
            .field("open", &self.is_open())
            .finish_non_exhaustive()
    }
}

impl FileSession {
    /// Открыть файл в заданном режиме.
    ///
    /// # Errors
    /// [`PushErr::Open`], если файл не открылся, [`PushErr::Driver`] — если
    /// не удалось создать `Proactor` или привязать к нему дескриптор.
    pub fn open(path: impl AsRef<Path>, mode: OpenMode) -> Result<Self, PushErr> {
        let path = path.as_ref().to_path_buf();
        let mut driver = Proactor::new().map_err(PushErr::Driver)?;
        let fd = open_fd(&mut driver, &path, mode)?;
        let fd = SharedFd::new(fd);
        driver.attach(fd.as_raw_fd()).map_err(PushErr::Driver)?;
        // курсор: в конец для дозаписи, в начало — во всех остальных режимах
        let position = if mode == OpenMode::Append {
            file_len(&path)
        } else {
            0
        };
        Ok(Self {
            driver,
            fd: Some(fd),
            path,
            position,
        })
    }

    /// Путь файла, запомненный при открытии.
    pub fn path(&self) -> &Path {
        self.path.as_path()
    }

    /// Текущая позиция (курсор), с которой работают [`read_cursor`] и
    /// [`write_cursor`].
    ///
    /// [`read_cursor`]: Self::read_cursor
    /// [`write_cursor`]: Self::write_cursor
    pub const fn position(&self) -> u64 {
        self.position
    }

    /// Поставить курсор в `position` без проверок.
    ///
    /// Для перемещения относительно начала/конца/текущей позиции есть
    /// [`seek_to`](Self::seek_to).
    pub const fn set_position(&mut self, position: u64) {
        self.position = position;
    }

    /// Переместить курсор относительно начала, конца или текущей позиции.
    ///
    /// Возвращает новую позицию; сама позиция обновляется только при успехе.
    ///
    /// # Errors
    /// [`PushErr::Seek`], если итоговая позиция вышла за пределы файла
    /// (отрицательная), [`PushErr::Closed`] — если файл закрыт.
    pub fn seek_to(&mut self, from: SeekFrom) -> Result<u64, PushErr> {
        // проверяем, что дескриптор ещё наш
        self.fd()?;
        let position = match from {
            SeekFrom::Start(pos) => pos,
            SeekFrom::Current(delta) => shift(self.position, delta)?,
            SeekFrom::End(delta) => shift(file_len(&self.path), delta)?,
        };
        self.position = position;
        Ok(position)
    }

    /// Прочитать не больше `len` байт в позиции курсора и продвинуть его на
    /// прочитанное.
    ///
    /// Пустой вектор означает, что файл на этом смещении кончился (EOF).
    ///
    /// # Errors
    /// Те же, что и у [`read_at`](Self::read_at).
    pub fn read_cursor(&mut self, len: usize) -> Result<Vec<u8>, PushErr> {
        self.read_cursor_in(Global, len)
    }

    /// Вариант [`read_cursor`](Self::read_cursor) со своим аллокатором
    /// (Rust 1.100 [`Allocator`]).
    ///
    /// # Errors
    /// Те же, что и у [`read_at`](Self::read_at).
    pub fn read_cursor_in<A: Allocator + 'static>(
        &mut self,
        alloc: A,
        len: usize,
    ) -> Result<Vec<u8, A>, PushErr> {
        let start = self.position;
        let data = self.read_at_in(alloc, start, len)?;
        self.position = start + data.len() as u64;
        Ok(data)
    }

    /// Записать `data` в позиции курсора и продвинуть его на записанное.
    ///
    /// Возвращает число записанных байт (всегда равно длине `data`, кроме
    /// ошибки).
    ///
    /// # Errors
    /// Те же, что и у [`write_at`](Self::write_at).
    pub fn write_cursor(&mut self, data: impl Into<Vec<u8>>) -> Result<usize, PushErr> {
        self.write_cursor_in(data.into())
    }

    /// Вариант [`write_cursor`](Self::write_cursor) для вектора с кастомным
    /// аллокатором (Rust 1.100 [`Allocator`]): данные пишутся из памяти
    /// `data` без копирования в глобальный буфер.
    ///
    /// # Errors
    /// Те же, что и у [`write_at`](Self::write_at).
    pub fn write_cursor_in<A: Allocator + 'static>(
        &mut self,
        data: Vec<u8, A>,
    ) -> Result<usize, PushErr> {
        let start = self.position;
        let written = self.write_at_in(start, data)?;
        self.position = start + written as u64;
        Ok(written)
    }

    /// Открыт ли файл.
    pub const fn is_open(&self) -> bool {
        self.fd.is_some()
    }

    /// Дескриптор для очередной операции.
    ///
    /// Возвращает [`PushErr::Closed`], если файл уже закрыт: так операции не
    /// могут получить чужой или закрытый дескриптор.
    fn fd(&self) -> Result<SharedFd<OwnedFd>, PushErr> {
        self.fd.clone().ok_or(PushErr::Closed)
    }

    /// Прочитать не больше `len` байт, начиная с `offset`.
    ///
    /// Пустой вектор означает, что файл на этом смещении кончился.
    /// Эквивалент [`read_at_in`](Self::read_at_in) с аллокатором [`Global`].
    ///
    /// # Errors
    /// [`PushErr::Read`] при ошибке чтения, [`PushErr::Closed`] если файл
    /// закрыт, [`PushErr::Driver`] — при ошибке драйвера.
    pub fn read_at(&mut self, offset: u64, len: usize) -> Result<Vec<u8>, PushErr> {
        self.read_at_in(Global, offset, len)
    }

    /// Прочитать не больше `len` байт, начиная с `offset`, своим
    /// аллокатором `alloc` (Rust 1.100 [`Allocator`]).
    ///
    /// Пустой вектор означает, что файл на этом смещении кончился. Память
    /// под результат выделяется именно `alloc` — так буфер можно взять из
    /// своей арены или пула и не трогать глобальный аллокатор.
    ///
    /// # Errors
    /// [`PushErr::Read`] при ошибке чтения, [`PushErr::Closed`] если файл
    /// закрыт, [`PushErr::Driver`] — при ошибке драйвера.
    pub fn read_at_in<A: Allocator + 'static>(
        &mut self,
        alloc: A,
        offset: u64,
        len: usize,
    ) -> Result<Vec<u8, A>, PushErr> {
        if len == 0 {
            return Ok(Vec::new_in(alloc));
        }
        let op = ReadAt::new(
            self.fd()?,
            offset,
            AllocBuf::new(Vec::with_capacity_in(len, alloc)),
        );
        let BufResult(res, op) = push_and_wait(&mut self.driver, op)?;
        let n = res.map_err(PushErr::Read)?;
        let mut buf = op.into_inner().into_vec();
        debug_assert!(n <= buf.capacity(), "драйвер прочитал больше буфера");
        // SAFETY: драйвер пишет не больше capacity буфера, поэтому байты 0..n
        // гарантированно инициализированы
        unsafe { buf.set_len(n) };
        Ok(buf)
    }

    /// Прочитать файл целиком чанками по `chunk` байт.
    ///
    /// Эквивалент [`read_all_in`](Self::read_all_in) с аллокатором [`Global`].
    ///
    /// # Errors
    /// [`PushErr::Read`] при ошибке чтения, [`PushErr::Closed`] если файл
    /// закрыт, [`PushErr::Driver`] — при ошибке драйвера.
    pub fn read_all(&mut self, chunk: usize) -> Result<Vec<u8>, PushErr> {
        self.read_all_in(Global, chunk)
    }

    /// Прочитать файл целиком чанками по `chunk` байт своим аллокатором
    /// `alloc` (Rust 1.100 [`Allocator`]).
    ///
    /// Весь результат (и рабочий чанк) выделяется через `alloc`.
    ///
    /// # Errors
    /// [`PushErr::Read`] при ошибке чтения, [`PushErr::Closed`] если файл
    /// закрыт, [`PushErr::Driver`] — при ошибке драйвера.
    pub fn read_all_in<A: Allocator + Clone + 'static>(
        &mut self,
        alloc: A,
        chunk: usize,
    ) -> Result<Vec<u8, A>, PushErr> {
        let chunk = chunk.max(1);
        let fd = self.fd()?;
        let mut out: Vec<u8, A> = Vec::with_capacity_in(chunk, alloc.clone());
        let mut buf: Vec<u8, A> = Vec::new_in(alloc.clone());
        let mut offset: u64 = 0;
        loop {
            if buf.capacity() < chunk {
                buf = Vec::with_capacity_in(chunk, alloc.clone());
            }
            // у Vec<T, A> нет Default, поэтому выносим буфер заменой
            let taken = std::mem::replace(&mut buf, Vec::new_in(alloc.clone()));
            let op = ReadAt::new(fd.clone(), offset, AllocBuf::new(taken));
            let BufResult(res, op) = push_and_wait(&mut self.driver, op)?;
            let n = res.map_err(PushErr::Read)?;
            buf = op.into_inner().into_vec();
            if n == 0 {
                break;
            }
            debug_assert!(n <= buf.capacity(), "драйвер прочитал больше буфера");
            // SAFETY: буфер перед операцией имел capacity >= chunk >= n, а
            // драйвер заполнил байты 0..n
            unsafe { buf.set_len(n) };
            out.append(&mut buf);
            offset += n as u64;
        }
        Ok(out)
    }

    /// Записать `data` целиком, начиная с `offset`.
    ///
    /// Возвращает число записанных байт (всегда равно длине `data`, кроме
    /// ошибки). Эквивалент [`write_at_in`](Self::write_at_in).
    ///
    /// # Errors
    /// [`PushErr::Write`] при ошибке записи, [`PushErr::WriteZero`], если
    /// драйвер не смог записать ни одного байта, [`PushErr::Closed`] если файл
    /// закрыт, [`PushErr::Driver`] — при ошибке драйвера.
    pub fn write_at(&mut self, offset: u64, data: impl Into<Vec<u8>>) -> Result<usize, PushErr> {
        self.write_at_in(offset, data.into())
    }

    /// Записать вектор `data` с кастомным аллокатором целиком, начиная с
    /// `offset` (Rust 1.100 [`Allocator`]).
    ///
    /// Данные не копируются в глобальный буфер: драйвер читает прямо из
    /// памяти `data`, выделенной вашим аллокатором. Возвращает число
    /// записанных байт (всегда равно длине `data`, кроме ошибки).
    ///
    /// # Errors
    /// [`PushErr::Write`] при ошибке записи, [`PushErr::WriteZero`], если
    /// драйвер не смог записать ни одного байта, [`PushErr::Closed`] если файл
    /// закрыт, [`PushErr::Driver`] — при ошибке драйвера.
    pub fn write_at_in<A: Allocator + 'static>(
        &mut self,
        offset: u64,
        data: Vec<u8, A>,
    ) -> Result<usize, PushErr> {
        let mut data = data;
        let total = data.len();
        let mut offset = offset;
        while !data.is_empty() {
            let op = WriteAt::new(self.fd()?, offset, AllocBuf::new(data));
            let BufResult(res, op) = push_and_wait(&mut self.driver, op)?;
            let n = res.map_err(PushErr::Write)?;
            data = op.into_inner().into_vec();
            if n == 0 {
                return Err(PushErr::WriteZero);
            }
            if n >= data.len() {
                break;
            }
            // частичная запись: отбрасываем уже записанный префикс, сдвигая
            // хвост влево внутри того же буфера (клонировать аллокатор не
            // нужно — split_off у Vec<T, A> требует A: Clone)
            let rest_len = data.len() - n;
            // SAFETY: src = dst + n лежит внутри буфера, ptr::copy разрешает
            // перекрытие; u8: Copy, поэтому после сдвига байты 0..rest_len
            // инициализированы, а rest_len <= len <= capacity
            unsafe {
                let dst = data.as_mut_ptr();
                std::ptr::copy(dst.add(n), dst, rest_len);
                data.set_len(rest_len);
            }
            offset += n as u64;
        }
        Ok(total)
    }

    /// Закрыть файл явно через [`CloseFile`].
    ///
    /// Функцию можно вызывать повторно: повторное закрытие (и любая операция
    /// после закрытия) возвращает [`PushErr::Closed`], а дескриптор при этом
    /// не закрывается второй раз. Если `close()` не вызывать, файл закроет
    /// [`Drop`].
    ///
    /// # Errors
    /// [`PushErr::Closed`], если файл уже закрыт или дескриптором владеют
    /// другие операции, [`PushErr::Close`] — если `CloseHandle` не прошёл,
    /// [`PushErr::Driver`] — если драйвер упал во время операции (в этом
    /// случае дескриптор уже перемещён в драйвер и может не быть закрыт).
    pub fn close(&mut self) -> Result<(), PushErr> {
        let Some(fd) = self.fd.take() else {
            return Err(PushErr::Closed);
        };
        let owned = match fd.try_unwrap() {
            Ok(owned) => owned,
            Err(fd) => {
                // дескриптором владеют другие операции: возвращаем его,
                // чтобы закрыл Drop, и не притворяемся, что закрыли
                self.fd = Some(fd);
                return Err(PushErr::Closed);
            }
        };
        let BufResult(res, _) = push_and_wait(&mut self.driver, CloseFile::new(owned))?;
        res.map(|_| ()).map_err(PushErr::Close)
    }
}

impl Drop for FileSession {
    fn drop(&mut self) {
        // RAII: отпускаем дескриптор — его закроет последний SharedFd.
        // Намеренно не операцией CloseFile через драйвер: падение не должно
        // зависеть от состояния драйвера и не должно уметь возвращать ошибку.
        // Двойное закрытие исключено: fd забирается либо здесь, либо в
        // FileSession::close().
        drop(self.fd.take());
    }
}

// === std::io трейты: файл ведёт себя как std::fs::File ===

impl std::io::Read for FileSession {
    /// Прочитать не больше `buf.len()` байт в позиции курсора, продвинув её
    /// на прочитанное. `Ok(0)` — конец файла.
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if buf.is_empty() {
            return Ok(0);
        }
        let data = self.read_cursor(buf.len()).map_err(io::Error::other)?;
        let n = data.len();
        buf[..n].copy_from_slice(&data);
        Ok(n)
    }
}

impl std::io::Write for FileSession {
    /// Записать `buf` в позиции курсора, продвинув её на записанное.
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.write_cursor(buf).map_err(io::Error::other)
    }

    /// Синхронизации с диском у драйвера нет — всегда успех.
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl std::io::Seek for FileSession {
    /// Переместить курсор (`std::io::SeekFrom`), вернуть новую позицию.
    fn seek(&mut self, pos: SeekFrom) -> io::Result<u64> {
        self.seek_to(pos).map_err(io::Error::other)
    }
}

impl IoDriver {
    /// Прочитать файл целиком (в вызывающем потоке).
    ///
    /// Эквивалент [`read_file_in`](Self::read_file_in) с аллокатором
    /// [`Global`]: буфер результата — обычный `Vec<u8>`.
    ///
    /// # Errors
    /// [`PushErr::Open`], если файл не открылся, [`PushErr::Read`] или
    /// [`PushErr::Driver`] — при ошибке чтения.
    pub fn read_file(&self, path: impl AsRef<Path>) -> Result<Vec<u8>, PushErr> {
        self.read_file_in(Global, path)
    }

    /// Прочитать файл целиком своим аллокатором `alloc` (в вызывающем
    /// потоке, Rust 1.100 [`Allocator`]).
    ///
    /// Буфер результата выделяется `alloc`: так чтение можно вести из своего
    /// пула/арены, не трогая глобальный аллокатор.
    ///
    /// # Errors
    /// Те же, что и у [`IoDriver::read_file`].
    pub fn read_file_in<A: Allocator + Clone + 'static>(
        &self,
        alloc: A,
        path: impl AsRef<Path>,
    ) -> Result<Vec<u8, A>, PushErr> {
        read_file_sync_in(alloc, path.as_ref(), self.chunk_size())
    }

    /// Создать файл и записать в него `data` целиком (обрезая прежнее
    /// содержимое), в вызывающем потоке.
    ///
    /// # Errors
    /// [`PushErr::Open`], [`PushErr::Write`], [`PushErr::Close`] или
    /// [`PushErr::Driver`].
    pub fn write_file(
        &self,
        path: impl AsRef<Path>,
        data: impl Into<Vec<u8>>,
    ) -> Result<usize, PushErr> {
        write_file_sync_in(path.as_ref(), data.into(), OpenMode::Write)
    }

    /// Создать файл и записать в него вектор `data` с кастомным аллокатором
    /// целиком (обрезая прежнее содержимое), в вызывающем потоке (Rust 1.100
    /// [`Allocator`]).
    ///
    /// Аллокатор приходит внутри `data`: драйвер пишет из этой памяти, не
    /// копируя данные в глобальный буфер. Файл при этом открывается,
    /// записывается и закрывается — если нужно держать файл открытым,
    /// возьмите [`FileSession`] и пишите через
    /// [`write_cursor`](FileSession::write_cursor).
    ///
    /// # Errors
    /// Те же, что и у [`IoDriver::write_file`].
    pub fn write_file_in<A: Allocator + 'static>(
        &self,
        path: impl AsRef<Path>,
        data: Vec<u8, A>,
    ) -> Result<usize, PushErr> {
        write_file_sync_in(path.as_ref(), data, OpenMode::Write)
    }

    /// Дописать `data` в конец файла, в вызывающем потоке.
    ///
    /// # Errors
    /// [`PushErr::Open`], [`PushErr::Write`], [`PushErr::Close`] или
    /// [`PushErr::Driver`].
    pub fn append_file(
        &self,
        path: impl AsRef<Path>,
        data: impl Into<Vec<u8>>,
    ) -> Result<usize, PushErr> {
        write_file_sync_in(path.as_ref(), data.into(), OpenMode::Append)
    }

    /// Дописать вектор `data` с кастомным аллокатором в конец файла, в
    /// вызывающем потоке (Rust 1.100 [`Allocator`]).
    ///
    /// # Errors
    /// Те же, что и у [`IoDriver::append_file`].
    pub fn append_file_in<A: Allocator + 'static>(
        &self,
        path: impl AsRef<Path>,
        data: Vec<u8, A>,
    ) -> Result<usize, PushErr> {
        write_file_sync_in(path.as_ref(), data, OpenMode::Append)
    }

    /// Прочитать файл целиком в пуле драйвера.
    ///
    /// # Errors
    /// Те же, что и у [`IoDriver::read_file`].
    pub fn spawn_read_file(
        &self,
        path: PathBuf,
    ) -> impl Future<Output = Result<Vec<u8>, PushErr>> + Send + 'static {
        self.spawn_read_file_in(path, Global)
    }

    /// Прочитать файл целиком в пуле драйвера своим аллокатором `alloc`
    /// (Rust 1.100 [`Allocator`]).
    ///
    /// # Errors
    /// Те же, что и у [`IoDriver::read_file`].
    pub fn spawn_read_file_in<A: Allocator + Clone + Send + 'static>(
        &self,
        path: PathBuf,
        alloc: A,
    ) -> impl Future<Output = Result<Vec<u8, A>, PushErr>> + Send + 'static {
        let chunk_size = self.chunk_size();
        self.pool()
            .spawn(move || read_file_sync_in(alloc, &path, chunk_size))
    }

    /// Создать файл и записать в него `data` целиком в пуле драйвера.
    ///
    /// # Errors
    /// Те же, что и у [`IoDriver::write_file`].
    pub fn spawn_write_file(
        &self,
        path: PathBuf,
        data: impl Into<Vec<u8>>,
    ) -> impl Future<Output = Result<usize, PushErr>> + Send + 'static {
        let data = data.into();
        self.spawn_write_file_in(path, data)
    }

    /// Создать файл и записать в него вектор `data` с кастомным аллокатором
    /// целиком в пуле драйвера (Rust 1.100 [`Allocator`]).
    ///
    /// # Errors
    /// Те же, что и у [`IoDriver::write_file`].
    pub fn spawn_write_file_in<A: Allocator + Send + 'static>(
        &self,
        path: PathBuf,
        data: Vec<u8, A>,
    ) -> impl Future<Output = Result<usize, PushErr>> + Send + 'static {
        self.pool()
            .spawn(move || write_file_sync_in(&path, data, OpenMode::Write))
    }

    /// Дописать `data` в конец файла в пуле драйвера.
    ///
    /// # Errors
    /// Те же, что и у [`IoDriver::append_file`].
    pub fn spawn_append_file(
        &self,
        path: PathBuf,
        data: impl Into<Vec<u8>>,
    ) -> impl Future<Output = Result<usize, PushErr>> + Send + 'static {
        let data = data.into();
        self.spawn_append_file_in(path, data)
    }

    /// Дописать вектор `data` с кастомным аллокатором в конец файла в пуле
    /// драйвера (Rust 1.100 [`Allocator`]).
    ///
    /// # Errors
    /// Те же, что и у [`IoDriver::append_file`].
    pub fn spawn_append_file_in<A: Allocator + Send + 'static>(
        &self,
        path: PathBuf,
        data: Vec<u8, A>,
    ) -> impl Future<Output = Result<usize, PushErr>> + Send + 'static {
        self.pool()
            .spawn(move || write_file_sync_in(&path, data, OpenMode::Append))
    }
}

/// Открыть файл и привязать его дескриптор к драйверу.
fn open_fd(driver: &mut Proactor, path: &Path, mode: OpenMode) -> Result<OwnedFd, PushErr> {
    use compio::driver::op::Asyncify;

    let mut opts = std::fs::OpenOptions::new();
    match mode {
        OpenMode::Read => {
            opts.read(true);
        }
        OpenMode::Write => {
            opts.write(true).create(true).truncate(true);
        }
        OpenMode::Append => {
            opts.write(true).create(true);
        }
        OpenMode::ReadWrite => {
            opts.read(true).write(true).create(true);
        }
    }
    apply_platform_flags(&mut opts);

    let path = path.to_path_buf();
    let op = Asyncify::new(move || BufResult(opts.open(&path).map(file_to_raw), ()));
    let BufResult(res, _) = push_and_wait(driver, op)?;
    let raw = res.map_err(PushErr::Open)?;
    // SAFETY: raw получен из file_to_raw и никуда не передавался
    Ok(unsafe { raw_to_owned(raw) })
}

/// Плагин свойств открытия файла, зависящих от платформы.
#[cfg(windows)]
fn apply_platform_flags(opts: &mut std::fs::OpenOptions) {
    use std::os::windows::fs::OpenOptionsExt;
    use windows_sys::Win32::Storage::FileSystem::FILE_FLAG_OVERLAPPED;

    // IOCP принимает на порт только дескрипторы, открытые с этим флагом
    opts.attributes(FILE_FLAG_OVERLAPPED);
}

/// Плагин свойств открытия файла, зависящих от платформы.
#[cfg(unix)]
fn apply_platform_flags(_opts: &mut std::fs::OpenOptions) {}

/// Прочитать файл целиком в текущем потоке (открыть → прочитать чанками →
/// закрыть).
fn read_file_sync_in<A: Allocator + Clone + 'static>(
    alloc: A,
    path: &Path,
    chunk: usize,
) -> Result<Vec<u8, A>, PushErr> {
    let mut session = FileSession::open(path, OpenMode::Read)?;
    let data = session.read_all_in(alloc, chunk);
    with_close(data, &mut session)
}

/// Записать файл в текущем потоке (открыть → записать → закрыть):
/// создание/дозапись в зависимости от режима.
fn write_file_sync_in<A: Allocator + 'static>(
    path: &Path,
    data: Vec<u8, A>,
    mode: OpenMode,
) -> Result<usize, PushErr> {
    // для дозаписи смещение считаем до открытия: дальше файл не трогаем
    let offset = if mode == OpenMode::Append {
        file_len(path)
    } else {
        0
    };
    let mut session = FileSession::open(path, mode)?;
    let written = session.write_at_in(offset, data);
    with_close(written, &mut session)
}

/// Закрыть файл и вернуть результат основной операции: ошибка закрытия
/// интересна только если основная операция прошла нормально.
fn with_close<T>(res: Result<T, PushErr>, session: &mut FileSession) -> Result<T, PushErr> {
    let closed = session.close();
    res.and_then(|value| closed.map(|()| value))
}

/// Размер файла, 0 если файла нет.
fn file_len(path: &Path) -> u64 {
    std::fs::metadata(path).map_or(0, |meta| meta.len())
}

/// Сдвинуть позицию на `delta` и проверить, что результат не меньше нуля.
fn shift(current: u64, delta: i64) -> Result<u64, PushErr> {
    let position = i128::from(current) + i128::from(delta);
    if position < 0 {
        Err(PushErr::Seek(io::Error::new(
            io::ErrorKind::InvalidInput,
            "позиция в файле не может быть меньше нуля",
        )))
    } else {
        Ok(position as u64)
    }
}

#[cfg(test)]
mod tests {
    use super::super::io::block_on;
    use super::super::testing::{CountingAlloc, cleanup_file, test_path};
    use super::*;

    #[cfg(windows)]
    use super::super::testing::{try_open_exclusive, wait_until_free};

    /// Файл можно держать открытым и писать/читать подряд — как в std.
    #[test]
    fn session_cursor_works_like_std_file() {
        use std::io::{Read, Seek, SeekFrom, Write};

        let path = test_path("file", "cursor");
        cleanup_file(&path);

        // запись в несколько вызовов без переоткрытия
        let mut file = FileSession::open(&path, OpenMode::Write).expect("открытие на запись");
        assert_eq!(file.position(), 0, "курсор свежего файла в начале");
        file.write_all(b"hello ").expect("первая запись");
        assert_eq!(file.position(), 6, "курсор сдвинулся на длину записи");
        file.write_all(b"world").expect("вторая запись");
        assert_eq!(file.position(), 11, "курсор после второй записи");
        assert!(file.is_open(), "файл остаётся открытым между записями");
        file.close().expect("закрытие после записи");

        // чтение: до конца, затем с позиции
        let mut file = FileSession::open(&path, OpenMode::Read).expect("открытие на чтение");
        let mut text = String::new();
        file.read_to_string(&mut text).expect("чтение до конца");
        assert_eq!(text, "hello world", "обе записи подряд на месте");
        let pos = file.seek(SeekFrom::Start(6)).expect("seek в середину");
        assert_eq!(pos, 6, "seek возвращает новую позицию");
        let mut tail = Vec::new();
        file.read_to_end(&mut tail).expect("чтение хвоста");
        assert_eq!(tail, b"world".to_vec(), "чтение продолжается с позиции");

        // свой seek_to: конец файла и ошибка на отрицательную позицию
        let end = file.seek_to(SeekFrom::End(0)).expect("seek_to в конец");
        assert_eq!(end, 11, "конец файла — 11 байт");
        let err = file
            .seek_to(SeekFrom::End(-100))
            .expect_err("позиция меньше нуля должна падать");
        assert!(
            matches!(err, PushErr::Seek(_)),
            "ожидалась ошибка Seek, получено {err:?}"
        );
        assert_eq!(file.position(), 11, "при ошибке позиция не меняется");

        file.close().expect("закрытие");
        cleanup_file(&path);
    }

    /// Курсор: курсорные методы читают/пишут ровно в текущей позиции.
    #[test]
    fn session_cursor_methods_track_position() {
        let path = test_path("file", "cursor_methods");
        cleanup_file(&path);
        let driver = IoDriver::new();
        driver
            .write_file(&path, &b"0123456789"[..])
            .expect("write_file должен записать файл");

        let mut session = FileSession::open(&path, OpenMode::Read)
            .expect("FileSession::open должен открыть файл");
        let head = session
            .read_cursor(4)
            .expect("read_cursor должен прочитать кусок");
        assert_eq!(head, b"0123".to_vec(), "read_cursor(4) от начала");
        assert_eq!(session.position(), 4, "курсор сдвинулся на 4");
        let tail = session
            .read_cursor(100)
            .expect("read_cursor должен читать до конца");
        assert_eq!(tail, b"456789".to_vec(), "остаток файла с позиции");
        assert_eq!(session.position(), 10, "курсор в конце файла");

        // курсорные операции не мешают read_at с явным смещением
        let part = session
            .read_at(0, 3)
            .expect("read_at не должен двигать курсор");
        assert_eq!(part, b"012".to_vec(), "read_at(0, 3) игнорирует курсор");
        assert_eq!(session.position(), 10, "read_at не двигает курсор");

        // запись курсором в открытый на чтение файл невозможна
        let err = session
            .write_cursor(&b"x"[..])
            .expect_err("запись в файл на чтение должна падать");
        assert!(
            matches!(err, PushErr::Write(_)),
            "ожидалась ошибка Write, получено {err:?}"
        );

        session.close().expect("close должен закрыть файл");
        cleanup_file(&path);
    }

    /// Буферы с кастомным аллокатором (allocator API, Rust 1.100): чтение
    /// выделяет память аллокатором, запись идёт из такого буфера, после
    /// drop всех векторов освобождается ровно столько же, сколько выделено.
    #[test]
    fn custom_allocator_buffers_roundtrip() {
        let path = test_path("file", "alloc_api");
        cleanup_file(&path);
        let driver = IoDriver::new();
        let alloc = CountingAlloc::default();

        // запись из вектора кастомного аллокатора
        let mut payload: Vec<u8, CountingAlloc> = Vec::with_capacity_in(13, alloc.clone());
        payload.extend_from_slice(b"allocator api");
        let written = driver
            .write_file_in(&path, payload)
            .expect("write_file_in должен записать файл");
        assert_eq!(written, 13, "write_file_in должен записать все байты");

        // чтение в вектор кастомного аллокатора
        let data = driver
            .read_file_in(alloc.clone(), &path)
            .expect("read_file_in должен прочитать файл");
        assert_eq!(
            data.as_slice(),
            &b"allocator api"[..],
            "read_file_in возвращает содержимое файла"
        );

        // async-вариант прокидывает аллокатор так же
        let fut = driver.spawn_read_file_in(path.clone(), alloc.clone());
        let data2 = block_on(fut).expect("spawn_read_file_in должен прочитать файл");
        assert_eq!(
            data2.as_slice(),
            &b"allocator api"[..],
            "spawn_read_file_in возвращает то же содержимое"
        );

        // сессионные операции
        let mut session =
            FileSession::open(&path, OpenMode::Read).expect("открытие файла на чтение");
        let part = session
            .read_at_in(alloc.clone(), 0, 9)
            .expect("read_at_in должен прочитать кусок");
        assert_eq!(part.as_slice(), &b"allocator"[..], "read_at_in(0, 9)");
        session.set_position(9);
        let cur = session
            .read_cursor_in(alloc.clone(), 100)
            .expect("read_cursor_in должен прочитать остаток");
        assert_eq!(cur.as_slice(), &b" api"[..], "read_cursor_in с позиции 9");
        assert_eq!(session.position(), 13, "курсор должен стать в конец файла");
        let all = session
            .read_all_in(alloc.clone(), 4)
            .expect("read_all_in должен прочитать весь файл");
        assert_eq!(
            all.as_slice(),
            &b"allocator api"[..],
            "read_all_in читает файл целиком"
        );
        session.close().expect("close должен закрыть файл");

        // всё, что выделил аллокатор, должно освободиться после drop
        let allocated = alloc.allocations();
        assert!(allocated > 0, "аллокатор должен был выделять память");
        drop(data);
        drop(data2);
        drop(part);
        drop(cur);
        drop(all);
        assert_eq!(
            alloc.deallocations(),
            allocated,
            "после drop всех буферов освободиться должно ровно столько, \
             сколько выделено"
        );

        cleanup_file(&path);
    }

    #[test]
    fn read_write_append_roundtrip() {
        let path = test_path("file", "roundtrip");
        cleanup_file(&path);
        let driver = IoDriver::new();

        let written = driver
            .write_file(&path, &b"hello driver"[..])
            .expect("write_file должен записать файл");
        assert_eq!(written, 12, "write_file должен вернуть длину данных");

        let data = driver
            .read_file(&path)
            .expect("read_file должен прочитать файл");
        assert_eq!(data, b"hello driver".to_vec(), "содержимое должно совпасть");

        driver
            .append_file(&path, &b"!"[..])
            .expect("append_file должен дописать файл");
        let data = driver
            .read_file(&path)
            .expect("read_file должен прочитать файл после дозаписи");
        assert_eq!(
            data,
            b"hello driver!".to_vec(),
            "дозапись должна идти в конец файла"
        );

        cleanup_file(&path);
    }

    #[test]
    fn async_read_and_session() {
        let path = test_path("file", "async");
        cleanup_file(&path);
        let driver = IoDriver::new();
        driver
            .write_file(&path, &b"0123456789"[..])
            .expect("write_file должен записать файл");

        let fut = driver.spawn_read_file(path.clone());
        let data = block_on(fut).expect("spawn_read_file должен прочитать файл");
        assert_eq!(
            data,
            b"0123456789".to_vec(),
            "async чтение должно вернуть то же содержимое"
        );

        let mut session = FileSession::open(&path, OpenMode::Read)
            .expect("FileSession::open должен открыть файл");
        let part = session
            .read_at(0, 4)
            .expect("read_at должен прочитать кусок");
        assert_eq!(part, b"0123".to_vec(), "read_at(0, 4)");
        let tail = session.read_at(7, 100).expect("read_at за концом файла");
        assert_eq!(
            tail,
            b"789".to_vec(),
            "read_at за концом файла отдаёт остаток"
        );
        let all = session
            .read_all(3)
            .expect("read_all должен прочитать файл целиком");
        assert_eq!(
            all,
            b"0123456789".to_vec(),
            "read_all должен читать до конца файла"
        );
        session.close().expect("close должен закрыть файл");

        cleanup_file(&path);
    }

    #[test]
    fn missing_file_is_open_error() {
        let driver = IoDriver::new();
        let missing = std::env::temp_dir().join("zxc_write_io_no_such_file_zxc");
        let err = driver
            .read_file(&missing)
            .expect_err("чтение несуществующего файла должно падать");
        assert!(
            matches!(err, PushErr::Open(_)),
            "ожидалась ошибка открытия, получено {err:?}"
        );
    }

    /// Работа после закрытия и повторное закрытие не должны трогать
    /// чужой/закрытый дескриптор.
    #[test]
    fn session_use_after_close_is_error() {
        let path = test_path("file", "use_after_close");
        cleanup_file(&path);
        let driver = IoDriver::new();
        driver
            .write_file(&path, &b"data"[..])
            .expect("write_file должен записать файл");

        let mut session = FileSession::open(&path, OpenMode::Read)
            .expect("FileSession::open должен открыть файл");
        assert!(session.is_open(), "после open сессия должна быть открытой");
        let part = session
            .read_at(0, 4)
            .expect("read_at должен работать до закрытия");
        assert_eq!(part, b"data".to_vec(), "read_at(0, 4)");

        session.close().expect("первое close должно пройти");
        assert!(
            !session.is_open(),
            "после close сессия должна быть закрытой"
        );

        let err = session
            .read_at(0, 1)
            .expect_err("чтение после close должно падать");
        assert!(
            matches!(err, PushErr::Closed),
            "ожидалась ошибка Closed, получено {err:?}"
        );

        let err = session
            .write_at(0, &b"x"[..])
            .expect_err("запись после close должна падать");
        assert!(
            matches!(err, PushErr::Closed),
            "ожидалась ошибка Closed, получено {err:?}"
        );

        // повторное закрытие не должно закрывать дескриптор второй раз
        let err = session.close().expect_err("повторное close должно падать");
        assert!(
            matches!(err, PushErr::Closed),
            "ожидалась ошибка Closed, получено {err:?}"
        );

        cleanup_file(&path);
    }

    /// RAII: живая сессия занимает файл, а close() и Drop отпускают его.
    #[cfg(windows)]
    #[test]
    fn session_raii_closes_handle() {
        let path = test_path("file", "raii");
        cleanup_file(&path);
        let driver = IoDriver::new();
        driver
            .write_file(&path, &b"x"[..])
            .expect("write_file должен записать файл");

        // путь 1: явное закрытие
        let mut session = FileSession::open(&path, OpenMode::Read)
            .expect("FileSession::open должен открыть файл");
        assert!(
            !try_open_exclusive(&path, false),
            "файл должен быть занят живой сессией"
        );
        session.close().expect("close должен закрыть файл");
        assert!(
            wait_until_free(&path, false),
            "после close файл должен быть полностью свободен"
        );

        // путь 2: закрытие через Drop
        let session = FileSession::open(&path, OpenMode::Read)
            .expect("FileSession::open должен открыть файл");
        assert!(
            !try_open_exclusive(&path, false),
            "файл должен быть занят живой сессией"
        );
        drop(session);
        assert!(
            wait_until_free(&path, false),
            "после Drop файл должен быть полностью свободен"
        );

        cleanup_file(&path);
    }
}
