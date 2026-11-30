//! `fsdriver` — IO-драйвер для работы с файлами и директориями.
//!
//! Модули разделены по предмету:
//!
//! * [`io`] — устройство драйвера: [`io::IoDriver`] (пул потоков, настройки,
//!   [`io::block_on`]) и [`io::PushErr`];
//! * [`mod@file`] — файлы: [`file::OpenMode`], [`file::FileSession`] и операции
//!   [`io::IoDriver::read_file`], [`io::IoDriver::write_file`],
//!   [`io::IoDriver::append_file`] (плюс `spawn_*`);
//! * [`dir`] — директории: [`dir::DirEntry`], [`dir::DirSession`] и операции
//!   [`io::IoDriver::open_dir`], [`io::IoDriver::create_dir`],
//!   [`io::IoDriver::remove_dir`], [`io::IoDriver::list_dir`] (плюс
//!   `spawn_*`);
//! * [`find_write`] — сборка диспетчера [`find_write::build_dispatch`];
//! * [`fs`] — асинхронный слой в духе `compio::fs`:
//!   [`fs::AsyncFile`] и [`fs::AsyncDir`] (см. раздел «Асинхронный слой»).
//!
//! У каждой директорной операции есть две версии: синхронная (в вызывающем
//! потоке) и `spawn_*` — задача уходит в пул `affinitypool` и возвращает
//! [`Future`], который ждётся через [`block_on`]. У [`dir::DirSession`] обе
//! версии есть у всего: `list`/`create_dir`/`remove_dir`/`close` и
//! `spawn_list`/`spawn_create_dir`/`spawn_remove_dir`/`spawn_close`,
//! плюс открытие — [`io::IoDriver::open_dir`] и
//! [`io::IoDriver::spawn_open_dir`].
//!
//! # Аллокаторы (Rust 1.100)
//! У буферных операций есть варианты `_in`, которые работают с кастомным
//! аллокатором [`std::alloc::Allocator`]: [`file::FileSession::read_at_in`],
//! [`file::FileSession::read_all_in`], [`file::FileSession::write_at_in`],
//! [`file::FileSession::read_cursor_in`],
//! [`file::FileSession::write_cursor_in`], [`io::IoDriver::read_file_in`],
//! [`io::IoDriver::write_file_in`], [`io::IoDriver::append_file_in`],
//! [`dir::DirSession::list_in`], [`io::IoDriver::list_dir_in`] и
//! `spawn_*_in`. Буфер результата выделяется переданным аллокатором (своя
//! арена, пул, счётчик и т.п.). Обычные методы — тонкие обёртки над
//! `_in`-вариантами с аллокатором [`std::alloc::Global`], поэтому сигнатуры
//! у пар совпадают, различается только аллокатор.
//!
//! # Открытый файл: курсор и std::io
//! [`file::FileSession`] помнит текущую позицию (курсор) и реализует
//! [`std::io::Read`], [`std::io::Write`], [`std::io::Seek`] — файл ведёт
//! себя как [`std::fs::File`]: открывается один раз, читается и пишется
//! подряд без переоткрытия, а закрывается явно
//! ([`file::FileSession::close`]) или по [`Drop`]. Методы `*_at` работают
//! с явным смещением и курсор не трогают.
//!
//! Обе сессии — RAII-структуры с одинаковым контрактом:
//!
//! * [`file::FileSession::close`] / [`dir::DirSession::close`] — явное
//!   закрытие, его можно вызывать повторно;
//! * [`Drop`] — закрывает ресурс, если `close()` не вызывали; дескриптор
//!   забирается ровно в одном из двух мест, поэтому двойного закрытия не
//!   бывает;
//! * после закрытия любая операция возвращает [`io::PushErr::Closed`] вместо
//!   работы с чужим дескриптором.
//!
//! # Асинхронный слой (`fs`)
//! [`fs::AsyncFile`] и [`fs::AsyncDir`] — открытые файл и директория
//! в собственном потоке-воркере: операции возвращают [`Future`] и ждутся
//! через [`block_on`], держатели переносимы между потоками ([`Send`];
//! [`Sync`] у типа — свойство аллокатора и выполняется при `A: Sync`).
//! У файла — позиционные операции ([`fs::AsyncFile::read_at`],
//! [`fs::AsyncFile::write_at`]) и курсорные ([`fs::AsyncFile::read_cursor`],
//! [`fs::AsyncFile::write_cursor`], [`fs::AsyncFile::seek_to`]), у
//! директории — [`fs::AsyncDir::list`], [`fs::AsyncDir::create_dir`] и
//! [`fs::AsyncDir::remove_dir`]; есть варианты `_in` с кастомным
//! аллокатором. Типы параметризованы аллокатором
//! ([`fs::AsyncFile::open_in`], [`fs::AsyncDir::open_in`], по умолчанию
//! [`std::alloc::Global`]): им боксуются задачи воркера и собираются
//! буферы обычных методов; от аллокатора требуются только
//! [`Allocator`](std::alloc::Allocator) + [`Clone`] + [`Send`] + `'static`
//! (`Sync` не нужен — например, арена `bumpalo` подходит). Подробности и
//! пример — в модуле [`fs`].
//!
//! # Пример
//! ```
//! use fsdriver::{IoDriver, block_on};
//!
//! # let path = std::env::temp_dir().join("fsdriver_example_zxc");
//! let driver = IoDriver::new();
//! driver.write_file(&path, &b"hello"[..]).expect("запись файла");
//! let data = driver.read_file(&path).expect("чтение файла");
//! assert_eq!(data, b"hello", "содержимое должно совпасть");
//! # let _ = std::fs::remove_file(&path);
//! ```
//!
//! Открытый файл пишется и читается подряд, без переоткрытия:
//!
//! ```
//! use fsdriver::{FileSession, OpenMode};
//! use std::io::{Read, Seek, SeekFrom, Write};
//!
//! # let path = std::env::temp_dir().join("fsdriver_example_cursor_zxc");
//! # let _ = std::fs::remove_file(&path); // начать с чистого файла
//! let mut file = FileSession::open(&path, OpenMode::ReadWrite).expect("открыть");
//! file.write_all(b"hello ").expect("первая запись");
//! file.write_all(b"world").expect("вторая запись");
//! file.seek(SeekFrom::Start(0)).expect("в начало файла");
//! let mut text = String::new();
//! file.read_to_string(&mut text).expect("прочитать файл");
//! assert_eq!(text, "hello world", "обе записи должны быть на месте");
//! file.close().expect("закрыть файл");
//! # let _ = std::fs::remove_file(&path);
//! ```

#![warn(
    // === RUSTC ВСТРОЕННЫЕ ЛИНТЫ ===
    missing_debug_implementations,
    elided_lifetimes_in_paths,
    explicit_outlives_requirements,
    trivial_casts,
    trivial_numeric_casts,

    // === CLIPPY ЛИНТЫ ===
    // Явные типы и аннотации
    clippy::let_underscore_untyped,
    clippy::implicit_hasher,
    clippy::implicit_saturating_sub,
    clippy::implicit_clone,
    clippy::default_constructed_unit_structs,

    // Документация и паника
    clippy::missing_const_for_fn,
    clippy::missing_assert_message,
    clippy::missing_errors_doc,
    clippy::missing_panics_doc,
    clippy::missing_safety_doc,

    // Упрощение и читаемость
    clippy::let_unit_value,
    clippy::unnecessary_wraps,
    clippy::unnecessary_lazy_evaluations,
    clippy::unseparated_literal_suffix,
    clippy::inconsistent_digit_grouping,
)]
#![allow(
    // Отключаем то, что может раздражать
    clippy::module_name_repetitions,
    clippy::similar_names,
    clippy::too_many_lines,
    clippy::redundant_type_annotations, // не требовать убирать явные типы
)]

mod buf;
pub mod dir;
pub mod file;
pub mod find_write;
pub mod fs;
pub mod io;

#[cfg(test)]
mod testing;

pub use dir::{DirEntry, DirSession};
pub use file::{FileSession, OpenMode};
pub use fs::{AsyncDir, AsyncFile};
pub use io::{DEFAULT_CHUNK, IoDriver, IoDriverConfig, PushErr, block_on};
