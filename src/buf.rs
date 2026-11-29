//! Вектор-буфер с кастомным аллокатором для операций compio.
//!
//! Фича `compio/allocator_api` на стабильном тулчейне не собирается: внутри
//! `compio-buf` стоит `#![feature(allocator_api)]`, а в Rust 1.100 этот флаг
//! лишь частично стабилизирован (остаток вынесен в `allocator_ext`), поэтому
//! на стабе компиляция падает с E0554. Чтобы буфер `Vec<u8, A>` работал
//! всё-таки на стабе, трейты compio реализуются здесь для локальной обёртки
//! — поведение совпадает с реализацией compio для `Vec<u8, A>`.
//!
//! Наружу обёртка не выходит: публичные методы драйвера принимают и возвращают
//! обычный `Vec<u8, A>` (см. [`crate::FileSession::read_at_in`]), а
//! оборачивание происходит внутри вызова.

use std::alloc::Allocator;
use std::fmt;
use std::mem::MaybeUninit;

use compio::buf::{IoBuf, IoBufMut, ReserveError, ReserveExactError, SetLen};

/// Вектор-буфер compio поверх `Vec<u8, A>`.
#[repr(transparent)]
pub(crate) struct AllocBuf<A: Allocator> {
    inner: Vec<u8, A>,
}

impl<A: Allocator> AllocBuf<A> {
    /// Обернуть вектор-буфер.
    pub(crate) const fn new(inner: Vec<u8, A>) -> Self {
        Self { inner }
    }

    /// Развернуть обратно в вектор.
    pub(crate) fn into_vec(self) -> Vec<u8, A> {
        self.inner
    }
}

impl<A: Allocator> fmt::Debug for AllocBuf<A> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // аллокатор намеренно не раскрывается: он может не реализовывать Debug
        f.debug_struct("AllocBuf")
            .field("len", &self.inner.len())
            .finish_non_exhaustive()
    }
}

impl<A: Allocator + 'static> IoBuf for AllocBuf<A> {
    fn as_init(&self) -> &[u8] {
        &self.inner
    }
}

impl<A: Allocator + 'static> SetLen for AllocBuf<A> {
    unsafe fn set_len(&mut self, len: usize) {
        // SAFETY: контракт SetLen — байты 0..len инициализированы, а len не
        // превышает capacity буфера; это гарантирует вызывающая сторона
        unsafe { self.inner.set_len(len) };
    }
}

impl<A: Allocator + 'static> IoBufMut for AllocBuf<A> {
    fn as_uninit(&mut self) -> &mut [MaybeUninit<u8>] {
        let ptr = self.inner.as_mut_ptr() as *mut MaybeUninit<u8>;
        let cap = self.inner.capacity();
        // SAFETY: Vec гарантирует, что указатель валиден для capacity байт
        unsafe { std::slice::from_raw_parts_mut(ptr, cap) }
    }

    fn reserve(&mut self, len: usize) -> Result<(), ReserveError> {
        self.inner
            .try_reserve(len)
            .map_err(|err| ReserveError::ReserveFailed(Box::new(err)))
    }

    fn reserve_exact(&mut self, len: usize) -> Result<(), ReserveExactError> {
        if self.inner.capacity() - self.inner.len() >= len {
            return Ok(());
        }
        self.inner
            .try_reserve_exact(len)
            .map_err(|err| ReserveExactError::ReserveFailed(Box::new(err)))?;
        if self.inner.capacity() - self.inner.len() != len {
            return Err(ReserveExactError::ExactSizeMismatch {
                reserved: self.inner.capacity() - self.inner.len(),
                expected: len,
            });
        }
        Ok(())
    }
}
