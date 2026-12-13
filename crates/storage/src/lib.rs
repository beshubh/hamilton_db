pub fn add(left: u64, right: u64) -> u64 {
    left + right
}

pub mod buffer;
pub mod concurrency;
pub mod disk;
pub mod error;
pub mod index;
pub mod page;
pub mod sweep;
pub mod table;
pub mod wal;

pub use error::{Result, StorageError};
pub use wal::{Storage, open, open_with};

#[cfg(test)]
#[path = "../tests/util/io.rs"]
pub(crate) mod test_util;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn it_works() {
        let result = add(2, 2);
        assert_eq!(result, 4);
    }
}
