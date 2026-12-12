// Copyright (c) 2024-present, fjall-rs
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

//! Makes several tests of one that has too many cases.
//!
//! Many cases open a journal or a database of their own. All of them together would take longer
//! than one test may, above all on Windows, where everything that opens files takes ten times as
//! long as on Linux.

use std::time::{Duration, Instant};

/// Which cases of a test are in one of its parts
pub struct Part {
    part: usize,
    count: usize,
    case: usize,
    started: Vec<Instant>,
}

/// Temporary: whether the cases go on at the same pace until the end
impl Drop for Part {
    fn drop(&mut self) {
        let end = Instant::now();
        let cases = self.started.len();
        let Some(first) = self.started.first() else {
            return;
        };
        let at = |case: usize| self.started.get(case).copied().unwrap_or(end);
        let quarters = (0..4)
            .map(|i| at(cases * (i + 1) / 4) - at(cases * i / 4))
            .collect::<Vec<_>>();
        let longest = (0..cases)
            .map(|case| at(case + 1) - at(case))
            .max()
            .unwrap_or(Duration::ZERO);
        eprintln!(
            "MEASURE {}: {cases} cases in {:.2?}, by quarters {quarters:.2?}, longest {longest:.2?}",
            std::thread::current().name().unwrap_or_default(),
            end - *first,
        );
    }
}

impl Part {
    pub fn new(part: usize, count: usize) -> Self {
        Self {
            part,
            count,
            case: 0,
            started: vec![],
        }
    }

    /// Whether the next case is in this part.
    pub fn has_next(&mut self) -> bool {
        self.case += 1;
        let is_in_part = (self.case - 1) % self.count == self.part;
        if is_in_part {
            self.started.push(Instant::now());
        }
        is_in_part
    }
}

/// Makes a module with 4 or 8 tests, which call `$check` with a [`Part`] of the cases each.
macro_rules! in_parts {
    ($name:ident, $check:ident, 4) => {
        crate::test_parts::in_parts!(@$name, $check, 4, part_0 0, part_1 1, part_2 2, part_3 3);
    };
    ($name:ident, $check:ident, 8) => {
        crate::test_parts::in_parts!(@$name, $check, 8, part_0 0, part_1 1, part_2 2, part_3 3,
            part_4 4, part_5 5, part_6 6, part_7 7);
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
