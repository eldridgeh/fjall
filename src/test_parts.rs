// Copyright (c) 2024-present, fjall-rs
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

//! Makes several tests of one that has too many cases.
//!
//! Many cases open a journal or a database of their own. All of them together would take longer
//! than one test may, above all on Windows, where everything that opens files takes ten times as
//! long as on Linux.

/// Which cases of a test are in one of its parts
pub struct Part {
    part: usize,
    count: usize,
    case: usize,
}

impl Part {
    pub fn new(part: usize, count: usize) -> Self {
        Self {
            part,
            count,
            case: 0,
        }
    }

    /// Whether the next case is in this part.
    pub fn has_next(&mut self) -> bool {
        self.case += 1;
        (self.case - 1) % self.count == self.part
    }
}

/// Makes a module with 4, 8 or 16 tests, which call `$check` with a [`Part`] of the cases each.
macro_rules! in_parts {
    ($name:ident, $check:ident, 4) => {
        crate::test_parts::in_parts!(@$name, $check, 4, part_0 0, part_1 1, part_2 2, part_3 3);
    };
    ($name:ident, $check:ident, 8) => {
        crate::test_parts::in_parts!(@$name, $check, 8, part_0 0, part_1 1, part_2 2, part_3 3,
            part_4 4, part_5 5, part_6 6, part_7 7);
    };
    ($name:ident, $check:ident, 16) => {
        crate::test_parts::in_parts!(@$name, $check, 16, part_00 0, part_01 1, part_02 2,
            part_03 3, part_04 4, part_05 5, part_06 6, part_07 7, part_08 8, part_09 9,
            part_10 10, part_11 11, part_12 12, part_13 13, part_14 14, part_15 15);
    };
    (@$name:ident, $check:ident, $count:literal, $($test:ident $part:literal),*) => {
        mod $name {
            use super::$check;
            use crate::test_parts::Part;

            $(
                #[test_log::test]
                fn $test() -> crate::Result<()> {
                    $check(Part::new($part, $count))
                }
            )*
        }
    };
}
pub(crate) use in_parts;
