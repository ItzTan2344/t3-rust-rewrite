//! `Array.prototype.sort(compare)` as V8 runs it (`third_party/v8/builtins/array-sort.tq`): TimSort
//! with binary insertion, run merging and galloping. With a comparator that returns NaN or
//! contradicts itself, the order is the algorithm's, so it is ported step for step; it never
//! panics, unlike `slice::sort_by` on an inconsistent order.

const MIN_GALLOP: usize = 7;

struct Sorter<'a, T, F> {
    a: &'a mut [T],
    compare: F,
    runs: Vec<(usize, usize)>,
    min_gallop: usize,
}

pub fn sort<T: Clone>(items: &mut [T], mut compare: impl FnMut(&T, &T) -> f64) {
    // V8's comparator wrapper reads a NaN result as 0 (`SortCompareUserFn`).
    let compare = move |a: &T, b: &T| {
        let order = compare(a, b);
        if order.is_nan() { 0.0 } else { order }
    };
    let length = items.len();
    if length < 2 {
        return;
    }
    let mut s = Sorter {
        a: items,
        compare,
        runs: Vec::new(),
        min_gallop: MIN_GALLOP,
    };
    // V8 14 sorts up to 7 elements by binary insertion alone, without looking for a run.
    if length <= 7 {
        s.binary_insertion_sort(0, 0, length);
        return;
    }
    let min_run = min_run_length(length);
    let mut low = 0;
    let mut remaining = length;
    while remaining != 0 {
        let mut run = s.count_and_make_run(low, low + remaining);
        if run < min_run {
            let forced = min_run.min(remaining);
            s.binary_insertion_sort(low, low + run, low + forced);
            run = forced;
        }
        s.runs.push((low, run));
        s.merge_collapse();
        low += run;
        remaining -= run;
    }
    s.merge_force_collapse();
}

fn min_run_length(mut n: usize) -> usize {
    let mut r = 0;
    while n >= 64 {
        r |= n & 1;
        n >>= 1;
    }
    n + r
}

impl<T: Clone, F: FnMut(&T, &T) -> f64> Sorter<'_, T, F> {
    fn cmp(&mut self, left: &T, right: &T) -> f64 {
        (self.compare)(left, right)
    }

    fn count_and_make_run(&mut self, low_arg: usize, high: usize) -> usize {
        let low = low_arg + 1;
        if low == high {
            return 1;
        }
        let mut run = 2;
        let (current, previous) = (self.a[low].clone(), self.a[low - 1].clone());
        let descending = self.cmp(&current, &previous) < 0.0;
        let mut previous = current;
        for index in low + 1..high {
            let current = self.a[index].clone();
            let order = self.cmp(&current, &previous);
            if (descending && order >= 0.0) || (!descending && order < 0.0) {
                break;
            }
            previous = current;
            run += 1;
        }
        if descending {
            self.a[low_arg..low_arg + run].reverse();
        }
        run
    }

    fn binary_insertion_sort(&mut self, low: usize, start_arg: usize, high: usize) {
        let mut start = if low == start_arg {
            start_arg + 1
        } else {
            start_arg
        };
        while start < high {
            let pivot = self.a[start].clone();
            let (mut left, mut right) = (low, start);
            while left < right {
                let mid = left + ((right - left) >> 1);
                let element = self.a[mid].clone();
                if self.cmp(&pivot, &element) < 0.0 {
                    right = mid;
                } else {
                    left = mid + 1;
                }
            }
            self.a[left..=start].rotate_right(1);
            start += 1;
        }
    }

    fn invariant(&self, n: usize) -> bool {
        n < 2 || self.runs[n - 2].1 > self.runs[n - 1].1 + self.runs[n].1
    }

    fn merge_collapse(&mut self) {
        while self.runs.len() > 1 {
            let mut n = self.runs.len() - 2;
            if !self.invariant(n + 1) || !self.invariant(n) {
                if self.runs[n - 1].1 < self.runs[n + 1].1 {
                    n -= 1;
                }
                self.merge_at(n);
            } else if self.runs[n].1 <= self.runs[n + 1].1 {
                self.merge_at(n);
            } else {
                break;
            }
        }
    }

    fn merge_force_collapse(&mut self) {
        while self.runs.len() > 1 {
            let mut n = self.runs.len() - 2;
            if n > 0 && self.runs[n - 1].1 < self.runs[n + 1].1 {
                n -= 1;
            }
            self.merge_at(n);
        }
    }

    fn merge_at(&mut self, i: usize) {
        let (mut base_a, mut length_a) = self.runs[i];
        let (base_b, mut length_b) = self.runs[i + 1];
        self.runs[i].1 = length_a + length_b;
        self.runs.remove(i + 1);
        let key_right = self.a[base_b].clone();
        let k = gallop_right(self.a, &mut self.compare, &key_right, base_a, length_a, 0);
        base_a += k;
        length_a -= k;
        if length_a == 0 {
            return;
        }
        let key_left = self.a[base_a + length_a - 1].clone();
        length_b = gallop_left(
            self.a,
            &mut self.compare,
            &key_left,
            base_b,
            length_b,
            length_b - 1,
        );
        if length_b == 0 {
            return;
        }
        if length_a <= length_b {
            self.merge_low(base_a, length_a, base_b, length_b);
        } else {
            self.merge_high(base_a, length_a, base_b, length_b);
        }
    }

    fn merge_low(
        &mut self,
        base_a: usize,
        mut length_a: usize,
        base_b: usize,
        mut length_b: usize,
    ) {
        let temp: Vec<T> = self.a[base_a..base_a + length_a].to_vec();
        let mut dest = base_a;
        let mut cursor_temp = 0;
        let mut cursor_b = base_b;
        self.a[dest] = self.a[cursor_b].clone();
        dest += 1;
        cursor_b += 1;
        enum End {
            Succeed,
            CopyB,
        }
        let end = 'merge: {
            length_b -= 1;
            if length_b == 0 {
                break 'merge End::Succeed;
            }
            if length_a == 1 {
                break 'merge End::CopyB;
            }
            let mut min_gallop = self.min_gallop;
            loop {
                let mut wins_a = 0;
                let mut wins_b = 0;
                loop {
                    let (b, t) = (self.a[cursor_b].clone(), temp[cursor_temp].clone());
                    if self.cmp(&b, &t) < 0.0 {
                        self.a[dest] = b;
                        dest += 1;
                        cursor_b += 1;
                        wins_b += 1;
                        length_b -= 1;
                        wins_a = 0;
                        if length_b == 0 {
                            break 'merge End::Succeed;
                        }
                        if wins_b >= min_gallop {
                            break;
                        }
                    } else {
                        self.a[dest] = t;
                        dest += 1;
                        cursor_temp += 1;
                        wins_a += 1;
                        length_a -= 1;
                        wins_b = 0;
                        if length_a == 1 {
                            break 'merge End::CopyB;
                        }
                        if wins_a >= min_gallop {
                            break;
                        }
                    }
                }
                min_gallop += 1;
                let mut first = true;
                while wins_a >= MIN_GALLOP || wins_b >= MIN_GALLOP || first {
                    first = false;
                    min_gallop = min_gallop.saturating_sub(1).max(1);
                    self.min_gallop = min_gallop;
                    let key = self.a[cursor_b].clone();
                    wins_a = gallop_right(&temp, &mut self.compare, &key, cursor_temp, length_a, 0);
                    if wins_a > 0 {
                        self.a[dest..dest + wins_a]
                            .clone_from_slice(&temp[cursor_temp..cursor_temp + wins_a]);
                        dest += wins_a;
                        cursor_temp += wins_a;
                        length_a -= wins_a;
                        if length_a == 1 {
                            break 'merge End::CopyB;
                        }
                        // Impossible with a consistent comparator, but it may not be.
                        if length_a == 0 {
                            break 'merge End::Succeed;
                        }
                    }
                    self.a[dest] = self.a[cursor_b].clone();
                    dest += 1;
                    cursor_b += 1;
                    length_b -= 1;
                    if length_b == 0 {
                        break 'merge End::Succeed;
                    }
                    let key = temp[cursor_temp].clone();
                    wins_b = gallop_left(self.a, &mut self.compare, &key, cursor_b, length_b, 0);
                    if wins_b > 0 {
                        self.a.copy_within_clone(cursor_b, dest, wins_b);
                        dest += wins_b;
                        cursor_b += wins_b;
                        length_b -= wins_b;
                        if length_b == 0 {
                            break 'merge End::Succeed;
                        }
                    }
                    self.a[dest] = temp[cursor_temp].clone();
                    dest += 1;
                    cursor_temp += 1;
                    length_a -= 1;
                    if length_a == 1 {
                        break 'merge End::CopyB;
                    }
                }
                min_gallop += 1;
                self.min_gallop = min_gallop;
            }
        };
        match end {
            End::Succeed => {
                if length_a > 0 {
                    self.a[dest..dest + length_a]
                        .clone_from_slice(&temp[cursor_temp..cursor_temp + length_a]);
                }
            }
            End::CopyB => {
                self.a.copy_within_clone(cursor_b, dest, length_b);
                self.a[dest + length_b] = temp[cursor_temp].clone();
            }
        }
    }

    fn merge_high(
        &mut self,
        base_a: usize,
        mut length_a: usize,
        base_b: usize,
        mut length_b: usize,
    ) {
        let temp: Vec<T> = self.a[base_b..base_b + length_b].to_vec();
        // Cursors may step one below their range's start, as V8's signed ones do.
        let mut dest = (base_b + length_b - 1) as isize;
        let mut cursor_temp = length_b as isize - 1;
        let mut cursor_a = (base_a + length_a - 1) as isize;
        let at = |i: isize| i as usize;
        self.a[at(dest)] = self.a[at(cursor_a)].clone();
        dest -= 1;
        cursor_a -= 1;
        enum End {
            Succeed,
            CopyA,
        }
        let end = 'merge: {
            length_a -= 1;
            if length_a == 0 {
                break 'merge End::Succeed;
            }
            if length_b == 1 {
                break 'merge End::CopyA;
            }
            let mut min_gallop = self.min_gallop;
            loop {
                let mut wins_a = 0;
                let mut wins_b = 0;
                loop {
                    let (t, a) = (temp[at(cursor_temp)].clone(), self.a[at(cursor_a)].clone());
                    if self.cmp(&t, &a) < 0.0 {
                        self.a[at(dest)] = a;
                        dest -= 1;
                        cursor_a -= 1;
                        wins_a += 1;
                        length_a -= 1;
                        wins_b = 0;
                        if length_a == 0 {
                            break 'merge End::Succeed;
                        }
                        if wins_a >= min_gallop {
                            break;
                        }
                    } else {
                        self.a[at(dest)] = t;
                        dest -= 1;
                        cursor_temp -= 1;
                        wins_b += 1;
                        length_b -= 1;
                        wins_a = 0;
                        if length_b == 1 {
                            break 'merge End::CopyA;
                        }
                        if wins_b >= min_gallop {
                            break;
                        }
                    }
                }
                min_gallop += 1;
                let mut first = true;
                while wins_a >= MIN_GALLOP || wins_b >= MIN_GALLOP || first {
                    first = false;
                    min_gallop = min_gallop.saturating_sub(1).max(1);
                    self.min_gallop = min_gallop;
                    let key = temp[at(cursor_temp)].clone();
                    let k = gallop_right(
                        self.a,
                        &mut self.compare,
                        &key,
                        base_a,
                        length_a,
                        length_a - 1,
                    );
                    wins_a = length_a - k;
                    if wins_a > 0 {
                        dest -= wins_a as isize;
                        cursor_a -= wins_a as isize;
                        self.a
                            .copy_within_clone(at(cursor_a + 1), at(dest + 1), wins_a);
                        length_a -= wins_a;
                        if length_a == 0 {
                            break 'merge End::Succeed;
                        }
                    }
                    self.a[at(dest)] = temp[at(cursor_temp)].clone();
                    dest -= 1;
                    cursor_temp -= 1;
                    length_b -= 1;
                    if length_b == 1 {
                        break 'merge End::CopyA;
                    }
                    let key = self.a[at(cursor_a)].clone();
                    let k = gallop_left(&temp, &mut self.compare, &key, 0, length_b, length_b - 1);
                    wins_b = length_b - k;
                    if wins_b > 0 {
                        dest -= wins_b as isize;
                        cursor_temp -= wins_b as isize;
                        let from = at(cursor_temp + 1);
                        self.a[at(dest + 1)..at(dest + 1) + wins_b]
                            .clone_from_slice(&temp[from..from + wins_b]);
                        length_b -= wins_b;
                        if length_b == 1 {
                            break 'merge End::CopyA;
                        }
                        // Impossible with a consistent comparator, but it may not be.
                        if length_b == 0 {
                            break 'merge End::Succeed;
                        }
                    }
                    self.a[at(dest)] = self.a[at(cursor_a)].clone();
                    dest -= 1;
                    cursor_a -= 1;
                    length_a -= 1;
                    if length_a == 0 {
                        break 'merge End::Succeed;
                    }
                }
                min_gallop += 1;
                self.min_gallop = min_gallop;
            }
        };
        match end {
            End::Succeed => {
                if length_b > 0 {
                    let to = at(dest - (length_b as isize - 1));
                    self.a[to..to + length_b].clone_from_slice(&temp[..length_b]);
                }
            }
            End::CopyA => {
                dest -= length_a as isize;
                cursor_a -= length_a as isize;
                self.a
                    .copy_within_clone(at(cursor_a + 1), at(dest + 1), length_a);
                self.a[at(dest)] = temp[at(cursor_temp)].clone();
            }
        }
    }
}

trait CopyWithinClone {
    fn copy_within_clone(&mut self, from: usize, to: usize, count: usize);
}

impl<T: Clone> CopyWithinClone for [T] {
    /// `Copy(a, from, a, to, count)`: overlapping ranges copy as `memmove` does.
    fn copy_within_clone(&mut self, from: usize, to: usize, count: usize) {
        if to < from {
            for i in 0..count {
                self[to + i] = self[from + i].clone();
            }
        } else {
            for i in (0..count).rev() {
                self[to + i] = self[from + i].clone();
            }
        }
    }
}

/// `GallopLeft`: where `key` goes in `a[base..base + length]`, before equal elements.
fn gallop_left<T>(
    a: &[T],
    compare: &mut impl FnMut(&T, &T) -> f64,
    key: &T,
    base: usize,
    length: usize,
    hint: usize,
) -> usize {
    let mut last = 0;
    let mut offset = 1;
    let (mut last, mut offset) = if compare(&a[base + hint], key) < 0.0 {
        let max = length - hint;
        while offset < max {
            if compare(&a[base + hint + offset], key) >= 0.0 {
                break;
            }
            last = offset;
            offset = (offset << 1) + 1;
        }
        offset = offset.min(max);
        (last + hint, offset + hint)
    } else {
        let max = hint + 1;
        while offset < max {
            if compare(&a[base + hint - offset], key) < 0.0 {
                break;
            }
            last = offset;
            offset = (offset << 1) + 1;
        }
        offset = offset.min(max);
        // `hint - offset` may be -1: the binary search below starts one higher.
        ((hint as isize - offset as isize) as usize, hint - last)
    };
    last = last.wrapping_add(1);
    while last < offset {
        let m = last + ((offset - last) >> 1);
        if compare(&a[base + m], key) < 0.0 {
            last = m + 1;
        } else {
            offset = m;
        }
    }
    offset
}

/// `GallopRight`: where `key` goes in `a[base..base + length]`, after equal elements.
fn gallop_right<T>(
    a: &[T],
    compare: &mut impl FnMut(&T, &T) -> f64,
    key: &T,
    base: usize,
    length: usize,
    hint: usize,
) -> usize {
    let mut last = 0;
    let mut offset = 1;
    let (mut last, mut offset) = if compare(key, &a[base + hint]) < 0.0 {
        let max = hint + 1;
        while offset < max {
            if compare(key, &a[base + hint - offset]) >= 0.0 {
                break;
            }
            last = offset;
            offset = (offset << 1) + 1;
        }
        offset = offset.min(max);
        ((hint as isize - offset as isize) as usize, hint - last)
    } else {
        let max = length - hint;
        while offset < max {
            if compare(key, &a[base + hint + offset]) < 0.0 {
                break;
            }
            last = offset;
            offset = (offset << 1) + 1;
        }
        offset = offset.min(max);
        (last + hint, offset + hint)
    };
    last = last.wrapping_add(1);
    while last < offset {
        let m = last + ((offset - last) >> 1);
        if compare(key, &a[base + m]) < 0.0 {
            offset = m;
        } else {
            last = m + 1;
        }
    }
    offset
}

#[cfg(test)]
mod tests {
    use super::sort;

    fn sorted(mut items: Vec<i64>, compare: fn(i64, i64) -> f64) -> Vec<i64> {
        sort(&mut items, |&a, &b| compare(a, b));
        items
    }

    fn nan_sometimes(a: i64, b: i64) -> f64 {
        if (a + b) % 11 == 0 {
            f64::NAN
        } else {
            (a - b) as f64
        }
    }

    fn contradicts(a: i64, b: i64) -> f64 {
        (((a * 31 + b * 17) % 7) - 3) as f64
    }

    // Orders V8 14.6 (Node 26.13.1) gives for the same calls.
    #[test]
    fn short_arrays_use_binary_insertion_only() {
        let input = vec![993, 884, 349, 612, 468, 662, 10];
        assert_eq!(
            sorted(input, nan_sometimes),
            [10, 468, 884, 612, 993, 349, 662]
        );
    }

    #[test]
    fn long_arrays_merge_and_gallop_as_v8() {
        let input: Vec<i64> = (0..150).map(|i| (i * 7919) % 1009).collect();
        assert_eq!(
            sorted(input.clone(), contradicts),
            [
                703, 397, 0, 720, 480, 699, 608, 914, 1005, 211, 517, 120, 302, 393, 426, 658, 385,
                294, 87, 327, 943, 815, 13, 993, 207, 571, 46, 972, 443, 137, 625, 319, 542, 174,
                116, 716, 236, 633, 108, 732, 964, 691, 600, 509, 604, 29, 484, 856, 823, 335, 641,
                244, 112, 1001, 968, 567, 794, 976, 178, 575, 666, 724, 550, 418, 21, 145, 852,
                761, 364, 240, 410, 778, 902, 323, 629, 935, 790, 786, 534, 670, 228, 451, 273, 58,
                455, 149, 910, 546, 579, 182, 488, 885, 269, 360, 91, 947, 637, 538, 757, 848, 50,
                141, 232, 505, 331, 881, 25, 877, 54, 819, 728, 447, 356, 261, 939, 17, 422, 513,
                811, 298, 695, 662, 753, 844, 265, 83, 381, 472, 166, 563, 840, 749, 873, 782, 199,
                79, 476, 352, 414, 596, 170, 931, 906, 997, 290, 687, 75, 203, 869, 389
            ]
        );
        assert_eq!(
            sorted(input, nan_sometimes),
            [
                0, 17, 21, 25, 29, 54, 58, 87, 91, 116, 120, 236, 50, 83, 244, 240, 273, 178, 211,
                108, 141, 174, 207, 13, 46, 79, 112, 145, 75, 269, 335, 182, 302, 149, 137, 166,
                170, 199, 203, 228, 232, 261, 265, 364, 393, 422, 426, 484, 451, 488, 513, 290,
                389, 542, 550, 517, 575, 294, 579, 455, 604, 637, 298, 323, 327, 352, 319, 331,
                356, 641, 360, 381, 410, 414, 418, 385, 633, 703, 397, 443, 447, 472, 476, 480,
                505, 509, 534, 546, 571, 658, 720, 567, 724, 596, 629, 662, 625, 563, 608, 670,
                687, 716, 732, 790, 823, 728, 749, 753, 757, 819, 852, 600, 666, 695, 691, 699,
                778, 782, 786, 811, 815, 848, 538, 856, 761, 794, 844, 873, 877, 902, 869, 906,
                931, 964, 840, 881, 885, 910, 914, 968, 935, 939, 943, 947, 972, 976, 993, 1001,
                1005, 997
            ]
        );
    }
}
