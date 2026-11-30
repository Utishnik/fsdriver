//! Общие хелперы для тестов [`crate`]: пути тестовых объектов, уборка за
//! собой, (на Windows) проверка того, что дескриптор действительно закрыт,
//! счётчик-аллокатор для проверки allocator API и арена `bumpalo`.

use std::alloc::{AllocError, Allocator, Global, Layout};
use std::io;
use std::path::{Path, PathBuf};
use std::ptr::NonNull;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use bumpalo::Bump;

/// Тестовый аллокатор: считает выделения/освобождения и делегирует в
/// [`Global`].
///
/// Клоны делят счётчики, поэтому можно клонировать его в каждый буфер и
/// сверить итоги после освобождения всех векторов.
#[derive(Clone, Default)]
pub(crate) struct CountingAlloc {
    allocations: Arc<AtomicUsize>,
    deallocations: Arc<AtomicUsize>,
}

impl CountingAlloc {
    /// Сколько блоков выделено.
    pub(crate) fn allocations(&self) -> usize {
        self.allocations.load(Ordering::Relaxed)
    }

    /// Сколько блоков освобождено.
    pub(crate) fn deallocations(&self) -> usize {
        self.deallocations.load(Ordering::Relaxed)
    }
}

unsafe impl Allocator for CountingAlloc {
    fn allocate(&self, layout: Layout) -> Result<NonNull<[u8]>, AllocError> {
        self.allocations.fetch_add(1, Ordering::Relaxed);
        Global.allocate(layout)
    }

    unsafe fn deallocate(&self, ptr: NonNull<u8>, layout: Layout) {
        self.deallocations.fetch_add(1, Ordering::Relaxed);
        // SAFETY: контракт deallocate выполняется вызывающей стороной
        unsafe { Global.deallocate(ptr, layout) };
    }
}

/// Аллокатор-арена `bumpalo` для тестов: память выделяется куском из арены
/// и не освобождается по отдельным блокам — arena сбрасывается целиком при
/// удалении обёртки (её клоны живут в буферах и задачах воркера).
///
/// Клон получает **свежую арену** (у `Bump` нет клонирования), но счётчик
/// выделенных байт у клонов общий — по нему тест видит, что арена реально
/// работала.
///
/// Обёртка, как и сам `Bump`, намеренно **не `Sync`**: этого достаточно
/// для [`AsyncFile::open_in`](crate::AsyncFile::open_in) — границы аллокатора
/// ослаблены до `Allocator + Clone + Send + 'static`, — а
/// `AsyncFile<BumpAlloc>` остаётся [`Send`].
pub(crate) struct BumpAlloc {
    bump: Bump,
    bytes: Arc<AtomicUsize>,
}

impl BumpAlloc {
    /// Новая пустая арена с нулевым счётчиком.
    pub(crate) fn new() -> Self {
        Self {
            bump: Bump::new(),
            bytes: Arc::new(AtomicUsize::new(0)),
        }
    }

    /// Сколько байт выделено из всех арен этого аллокатора (включая клоны).
    pub(crate) fn bytes(&self) -> usize {
        self.bytes.load(Ordering::Relaxed)
    }
}

impl Default for BumpAlloc {
    fn default() -> Self {
        Self::new()
    }
}

impl Clone for BumpAlloc {
    fn clone(&self) -> Self {
        // свежая арена на каждого клона: память бампа не переносится между
        // аренами, а счётчик остаётся общим
        Self {
            bump: Bump::new(),
            bytes: Arc::clone(&self.bytes),
        }
    }
}

unsafe impl Allocator for BumpAlloc {
    fn allocate(&self, layout: Layout) -> Result<NonNull<[u8]>, AllocError> {
        let ptr = self.bump.try_alloc_layout(layout).map_err(|_| AllocError)?;
        self.bytes.fetch_add(layout.size(), Ordering::Relaxed);
        // `try_alloc_layout` вернул указатель на `layout.size()` байт
        Ok(NonNull::slice_from_raw_parts(ptr, layout.size()))
    }

    unsafe fn deallocate(&self, _ptr: NonNull<u8>, _layout: Layout) {
        // бамп не освобождает по отдельности: арена умрёт вместе с обёрткой
    }
}

/// Путь к тестовому объекту: уникален для процесса и вида теста.
pub(crate) fn test_path(kind: &str, name: &str) -> PathBuf {
    std::env::temp_dir().join(format!("zxc_write_{kind}_{}_{name}", std::process::id()))
}

/// Убрать за собой тестовый файл: файла могло и не быть.
pub(crate) fn cleanup_file(path: &Path) {
    let _: io::Result<()> = std::fs::remove_file(path);
}

/// Убрать за собой тестовую директорию со всем содержимым.
pub(crate) fn cleanup_dir(path: &Path) {
    let _: io::Result<()> = std::fs::remove_dir_all(path);
}

/// Попытка открыть файл (`dir == false`) или директорию (`dir == true`) без
/// прав на совместное использование: удаётся, только если других открытых
/// дескрипторов на объект нет.
#[cfg(windows)]
pub(crate) fn try_open_exclusive(path: &Path, dir: bool) -> bool {
    use std::os::windows::ffi::OsStrExt;
    use windows_sys::Win32::{
        Foundation::{CloseHandle, GENERIC_READ, INVALID_HANDLE_VALUE},
        Storage::FileSystem::{
            CreateFileW, FILE_ATTRIBUTE_NORMAL, FILE_FLAG_BACKUP_SEMANTICS, OPEN_EXISTING,
        },
    };

    let wide: Vec<u16> = path
        .as_os_str()
        .encode_wide()
        .chain(std::iter::once(0))
        .collect();
    let mut flags = FILE_ATTRIBUTE_NORMAL;
    if dir {
        // без этого флага CreateFileW не открывает директорию
        flags |= FILE_FLAG_BACKUP_SEMANTICS;
    }
    // SAFETY: wide — nul-терминированная строка, остальные указатели пустые
    let handle = unsafe {
        CreateFileW(
            wide.as_ptr(),
            GENERIC_READ,
            0, // share mode: никто больше не может держать объект открытым
            std::ptr::null(),
            OPEN_EXISTING,
            flags,
            std::ptr::null_mut(),
        )
    };
    let opened = handle != INVALID_HANDLE_VALUE;
    if opened {
        // SAFETY: handle получен из CreateFileW и никому не передавался
        unsafe { CloseHandle(handle) };
    }
    opened
}

/// То же, что [`try_open_exclusive`], но с повторами: объект могут временно
/// держать посторонние процессы (индексатор, антивирус).
#[cfg(windows)]
pub(crate) fn wait_until_free(path: &Path, dir: bool) -> bool {
    for _ in 0..50 {
        if try_open_exclusive(path, dir) {
            return true;
        }
        std::thread::sleep(std::time::Duration::from_millis(2));
    }
    false
}
