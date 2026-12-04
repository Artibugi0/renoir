use itertools::Itertools;

use renoir::operator::source::IteratorSource;
use renoir::operator::window::{CountWindow, EventTimeSessionWindow, EventTimeWindow};

use std::sync::{Arc, Mutex};

use renoir::block::Replication;

use super::utils::{TestHelper, TimestampRecorder};

/// Product over the windows of width `width` (aligned to multiples of it) of the sum of `range`.
fn product_of_sums(range: std::ops::Range<u64>, width: u64) -> u64 {
    range
        .into_group_map_by(|x| x / width)
        .values()
        .map(|g| g.iter().sum::<u64>())
        .product()
}

#[test]
fn test_first_window() {
    TestHelper::local_remote_env(|env| {
        let source = IteratorSource::new(0..10u8);
        let res = env
            .stream(source)
            .window_all(CountWindow::sliding(3, 2))
            .first()
            .drop_key()
            .collect_vec();
        env.execute_blocking();
        if let Some(mut res) = res.get() {
            res.sort_unstable();
            assert_eq!(
                res,
                vec![
                    0, // [0, 1, 2]
                    2, // [2, 3, 4]
                    4, // [4, 5, 6]
                    6, // [6, 7, 8]
                       // 8, // [8, 9]
                ]
            );
        }
    });
}

#[test]
fn test_fold_window() {
    TestHelper::local_remote_env(|env| {
        let source = IteratorSource::new(0..10u8);
        let res = env
            .stream(source)
            .window_all(CountWindow::sliding(3, 2))
            .fold(0, |acc, x| *acc += x)
            .drop_key()
            .collect_vec();
        env.execute_blocking();
        if let Some(mut res) = res.get() {
            res.sort_unstable();
            assert_eq!(
                res,
                vec![
                    3,  // [0, 1, 2]
                    9,  // [2, 3, 4]
                    15, // [4, 5, 6]
                    21, // [6, 7, 8]
                        // 17, // [8, 9]
                ]
                .into_iter()
                .sorted()
                .collect_vec()
            );
        }
    });
}

#[test]
fn test_sum_window() {
    TestHelper::local_remote_env(|env| {
        let source = IteratorSource::new(0..10u8);
        let res = env
            .stream(source)
            .window_all(CountWindow::sliding(3, 2))
            .sum::<u8>()
            .drop_key()
            .collect_vec();
        env.execute_blocking();
        if let Some(mut res) = res.get() {
            res.sort_unstable();
            assert_eq!(
                res,
                vec![
                    3,  // [0, 1, 2]
                    9,  // [2, 3, 4]
                    15, // [4, 5, 6]
                    21, // [6, 7, 8]
                        // 17, // [8, 9]
                ]
                .into_iter()
                .sorted()
                .collect_vec()
            );
        }
    });
}

#[test]
fn test_min_window() {
    TestHelper::local_remote_env(|env| {
        let source = IteratorSource::new(0..10u8);
        let res = env
            .stream(source)
            .window_all(CountWindow::sliding(3, 2))
            .min()
            .drop_key()
            .collect_vec();
        env.execute_blocking();
        if let Some(mut res) = res.get() {
            res.sort_unstable();
            assert_eq!(
                res,
                vec![
                    0, // [0, 1, 2]
                    2, // [2, 3, 4]
                    4, // [4, 5, 6]
                    6, // [6, 7, 8]
                       // 8, // [8, 9]
                ]
            );
        }
    });
}

#[test]
fn test_max_window() {
    TestHelper::local_remote_env(|env| {
        let source = IteratorSource::new(0..10u8);
        let res = env
            .stream(source)
            .window_all(CountWindow::sliding(3, 2))
            .max()
            .drop_key()
            .collect_vec();
        env.execute_blocking();
        if let Some(mut res) = res.get() {
            res.sort_unstable();
            assert_eq!(
                res,
                vec![
                    2, // [0, 1, 2]
                    4, // [2, 3, 4]
                    6, // [4, 5, 6]
                    8, // [6, 7, 8]
                       // 9, // [8, 9]
                ]
            );
        }
    });
}

#[test]
fn test_map_window() {
    TestHelper::local_remote_env(|env| {
        let source = IteratorSource::new(0..10u16);
        let res = env
            .stream(source)
            .window_all(CountWindow::sliding(3, 2))
            .map(|items| {
                let mut res = 1;
                for x in items {
                    res *= x;
                }
                res
            })
            .drop_key()
            .collect_vec();
        env.execute_blocking();
        if let Some(mut res) = res.get() {
            res.sort_unstable();
            assert_eq!(
                res,
                vec![
                    0,         // [0, 1, 2]
                    2 * 3 * 4, // [2, 3, 4]
                    4 * 5 * 6, // [4, 5, 6]
                    6 * 7 * 8, // [6, 7, 8]
                               // 8 * 9,     // [8, 9]
                ]
                .into_iter()
                .sorted()
                .collect_vec()
            );
        }
    });
}

#[test]
fn test_distinct_count_tumbling() {
    TestHelper::local_remote_env(|env| {
        let s = [0, 1, 1, 2, 3, 4, 5, 6, 7, 8, 9, 9, 9]; //count should be 10
        let source = IteratorSource::new(s.into_iter());
        let res = env
            .stream(source)
            .window_all(CountWindow::tumbling(13))
            .count_distinct()
            .drop_key()
            .collect_vec();
        env.execute_blocking();
        if let Some(res) = res.get() {
            assert_eq!(res, vec![10]);
        }
    });
}
#[test]
fn test_distinct_count_sliding() {
    TestHelper::local_remote_env(|env| {
        let s = [0, 1, 1, 2, 3, 4, 5, 6, 7, 8, 9, 9, 9, 0, 10];
        let source = IteratorSource::new(s.into_iter());
        let res = env
            .stream(source)
            .window_all(CountWindow::sliding(3, 1))
            .count_distinct()
            .drop_key()
            .collect_vec();
        env.execute_blocking();
        if let Some(res) = res.get() {
            assert_eq!(res, vec![2, 2, 3, 3, 3, 3, 3, 3, 3, 2, 1, 2, 3]);
        }
    });
}

#[test]
fn test_sum_if() {
    TestHelper::local_remote_env(|env| {
        let s = [0, 1, 2, 3, 4, 5, 6, 7, 8, 9];
        let source = IteratorSource::new(s.into_iter());
        let res = env
            .stream(source)
            .window_all(CountWindow::tumbling(10))
            .sum_if::<_, i32>(|x| *x > 5)
            .drop_key()
            .collect_vec();
        env.execute_blocking();
        if let Some(res) = res.get() {
            assert_eq!(res, vec![30])
        }
    });
}

#[test]
fn streaming_window_test() {
    TestHelper::local_remote_env(|env| {
        let s = [0, 1, 2, 3, 4, 5, 6, 7, 8, 9];
        let source = IteratorSource::new(s.into_iter());
        let res = env
            .stream(source)
            .window_all(CountWindow::tumbling(5))
            .to_streaming_window()
            .filter(|n| n % 2 == 0)
            .fold(0, |acc, x| *acc += x)
            .drop_key()
            .collect_vec();

        env.execute_blocking();

        if let Some(mut res) = res.get() {
            res.sort();
            assert_eq!(res, vec![6, 14]);
        }
    });
}

#[test]
fn streaming_window_group_test() {
    TestHelper::local_remote_env(|env| {
        let source = IteratorSource::new(0..100);
        let res = env
            .stream(source)
            .group_by(|x| x / 10)
            .window(CountWindow::new(3, 3, false))
            .to_streaming_window()
            .filter(|n| n % 2 == 1)
            .fold(0, |acc, x| *acc += x)
            .collect_vec();

        let h = env.config().host_id().unwrap();
        env.execute_blocking();

        let mut reference = Vec::new();

        for i in 0..10 {
            let mut wins = [0i32; 4];
            for j in 0..10 {
                if j % 2 == 1 {
                    let n = j + i * 10;
                    wins[j as usize / 3] += n;
                }
            }
            reference.extend(wins.into_iter().filter(|&x| x != 0).map(|x| (i, x)));
        }

        if h == 0 {
            let mut res = res.get().unwrap();
            res.sort();
            reference.sort();
            assert_eq!(reference, res,);
        }
    });
}

#[test]
fn streaming_window_map_test() {
    TestHelper::local_remote_env(|env| {
        let s = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10];
        let source = IteratorSource::new(s.into_iter());
        let res = env
            .stream(source)
            .window_all(CountWindow::tumbling(5))
            .to_streaming_window()
            .map(|x| x * 2)
            .fold(0, |acc, x| *acc += x)
            .drop_key()
            .collect_vec();
        env.execute_blocking();

        if let Some(mut res) = res.get() {
            res.sort();
            assert_eq!(res, vec![30, 80]);
        }
    });
}

#[test]
fn streaming_window_test_multiple() {
    TestHelper::local_remote_env(|env| {
        let s = [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11];
        let source = IteratorSource::new(s.into_iter());
        let res = env
            .stream(source)
            .window_all(CountWindow::tumbling(4))
            .to_streaming_window()
            .filter(|n| n % 2 == 0)
            .window(CountWindow::tumbling(2))
            .to_streaming_window()
            .fold(0, |acc, x| *acc += x)
            .fold(0, |acc, x| *acc += x)
            .drop_key()
            .collect_vec();

        env.execute_blocking();

        if let Some(mut res) = res.get() {
            res.sort();
            assert_eq!(res, vec![2, 10, 18]);
        }
    });
}

#[test]
fn streaming_window_test_nested() {
    TestHelper::local_remote_env(|env| {
        let source = IteratorSource::new(0..30);
        let res = env
            .stream(source)
            .window_all(CountWindow::tumbling(10))
            .to_streaming_window()
            .window(CountWindow::tumbling(2))
            .to_streaming_window()
            .fold(0, |acc, x| *acc += x)
            .fold(1, |acc, x| *acc *= x)
            .drop_key()
            .collect_vec();

        env.execute_blocking();

        if let Some(mut res) = res.get() {
            res.sort();
            assert_eq!(
                res,
                vec![
                    (0 + 1) * (2 + 3) * (4 + 5) * (6 + 7) * (8 + 9),
                    (10 + 11) * (12 + 13) * (14 + 15) * (16 + 17) * (18 + 19),
                    (20 + 21) * (22 + 23) * (24 + 25) * (26 + 27) * (28 + 29),
                ]
            );
        }
    });
}

/// The outer fold must emit each outer window when that window closes, not all at the end of the
/// stream. Results are checked in order: flushing at the end would emit them in arbitrary order.
#[test]
fn streaming_window_test_nested_emits_on_close() {
    TestHelper::local_remote_env(|env| {
        let source = IteratorSource::new(0..300u64);
        let res = env
            .stream(source)
            .window_all(CountWindow::tumbling(10))
            .to_streaming_window()
            .window(CountWindow::tumbling(2))
            .to_streaming_window()
            .fold(0, |acc, x| *acc += x)
            .fold(1, |acc, x| *acc *= x)
            .drop_key()
            .collect_vec();

        env.execute_blocking();

        if let Some(res) = res.get() {
            let expected = (0..30u64)
                .map(|w| (0..5).map(|p| (10 * w + 2 * p) * 2 + 1).product::<u64>())
                .collect::<Vec<_>>();
            assert_eq!(res, expected);
        }
    });
}

#[test]
fn streaming_window_test_nested_event_time() {
    TestHelper::local_remote_env(|env| {
        let source = IteratorSource::new(0..40u64);
        let seen = Arc::new(Mutex::new(Vec::new()));
        let res = env
            .stream(source)
            .add_timestamps(|&x| x as i64, |_, &ts| Some(ts))
            .window_all(EventTimeWindow::tumbling(10))
            .to_streaming_window()
            // inner windows are aligned to multiples of 4, so they are cut by the outer window: [8, 12) -> [10, 12)
            .window(EventTimeWindow::tumbling(4))
            .to_streaming_window()
            .fold(0, |acc, x| *acc += x)
            .fold(1, |acc, x| *acc *= x)
            .drop_key()
            .replication(Replication::One)
            .add_operator(|prev| TimestampRecorder::new(prev, seen.clone()))
            .collect_vec();

        env.execute_blocking();

        if let Some(res) = res.get() {
            // outer windows of 10 items, split in inner windows aligned to multiples of 4
            let expected = (0..4u64)
                .map(|w| product_of_sums(w * 10..w * 10 + 10, 4))
                .collect::<Vec<_>>();
            assert_eq!(res, expected);

            // results are stamped with the end of their outer window, not of the last inner one
            let seen = seen.lock().unwrap();
            let results: Vec<_> = seen.iter().filter(|(w, _)| !w).map(|(_, ts)| *ts).collect();
            assert_eq!(results, vec![10, 20, 30, 40]);
            // watermarks are not held back until the end of the stream
            let first_watermark = seen.iter().position(|(w, _)| *w).unwrap();
            let last_result = seen.iter().rposition(|(w, _)| !w).unwrap();
            assert!(first_watermark < last_result);
        }
    });
}

/// Outer event time windows of 10 items, split in count windows of 3 items. The last count window
/// of each outer window is incomplete (1 item) and is flushed when the outer window closes.
#[test]
fn streaming_window_test_event_time_then_count() {
    TestHelper::local_remote_env(|env| {
        let res = env
            .stream(IteratorSource::new(0..40u64))
            .add_timestamps(|&x| x as i64, |_, &ts| Some(ts))
            .window_all(EventTimeWindow::tumbling(10))
            .to_streaming_window()
            .window(CountWindow::new(3, 3, false))
            .to_streaming_window()
            .fold(0, |acc, x| *acc += x)
            .fold(1, |acc, x| *acc *= x)
            .drop_key()
            .collect_vec();

        env.execute_blocking();

        if let Some(res) = res.get() {
            let expected = (0..4u64)
                .map(|w| {
                    let s = w * 10;
                    (s..s + 3).sum::<u64>()
                        * (s + 3..s + 6).sum::<u64>()
                        * (s + 6..s + 9).sum::<u64>()
                        * (s + 9..s + 10).sum::<u64>()
                })
                .collect::<Vec<_>>();
            assert_eq!(res, expected);
        }
    });
}

/// Same as above with exact count windows: the incomplete window must be dropped.
#[test]
fn streaming_window_test_event_time_then_exact_count() {
    TestHelper::local_remote_env(|env| {
        let res = env
            .stream(IteratorSource::new(0..40u64))
            .add_timestamps(|&x| x as i64, |_, &ts| Some(ts))
            .window_all(EventTimeWindow::tumbling(10))
            .to_streaming_window()
            .window(CountWindow::tumbling(3))
            .to_streaming_window()
            .fold(0, |acc, x| *acc += x)
            .fold(1, |acc, x| *acc *= x)
            .drop_key()
            .collect_vec();

        env.execute_blocking();

        if let Some(res) = res.get() {
            let expected = (0..4u64)
                .map(|w| {
                    let s = w * 10;
                    (s..s + 3).sum::<u64>()
                        * (s + 3..s + 6).sum::<u64>()
                        * (s + 6..s + 9).sum::<u64>()
                })
                .collect::<Vec<_>>();
            assert_eq!(res, expected);
        }
    });
}

/// Outer count windows of 10 items, split in event time windows of 4 timestamps.
#[test]
fn streaming_window_test_count_then_event_time() {
    TestHelper::local_remote_env(|env| {
        let res = env
            .stream(IteratorSource::new(0..40u64))
            .add_timestamps(|&x| x as i64, |_, &ts| Some(ts))
            .window_all(CountWindow::tumbling(10))
            .to_streaming_window()
            .window(EventTimeWindow::tumbling(4))
            .to_streaming_window()
            .fold(0, |acc, x| *acc += x)
            .fold(1, |acc, x| *acc *= x)
            .drop_key()
            .collect_vec();

        env.execute_blocking();

        if let Some(res) = res.get() {
            let expected = (0..4u64)
                .map(|w| product_of_sums(w * 10..w * 10 + 10, 4))
                .collect::<Vec<_>>();
            assert_eq!(res, expected);
        }
    });
}
#[test]
fn streaming_window_flatten_test() {
    TestHelper::local_remote_env(|env| {
        let s = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10];
        let source = IteratorSource::new(s.into_iter());
        let res = env
            .stream(source)
            .window_all(CountWindow::tumbling(5))
            .to_streaming_window()
            .map(|x| vec![x, x * 10])
            .flatten()
            .fold(0, |acc, x| *acc += x)
            .drop_key()
            .collect_vec();
        env.execute_blocking();

        if let Some(mut res) = res.get() {
            res.sort();
            // finestra 1: 11 * (1+..+5) = 165, finestra 2: 11 * (6+..+10) = 440
            assert_eq!(res, vec![165, 440]);
        }
    });
}
#[test]
fn streaming_window_flatten_count_test() {
    TestHelper::local_remote_env(|env| {
        let s = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10];
        let source = IteratorSource::new(s.into_iter());
        let res = env
            .stream(source)
            .window_all(CountWindow::tumbling(5))
            .to_streaming_window()
            .map(|x| vec![x, x])
            .flatten()
            .count()
            .drop_key()
            .collect_vec();
        env.execute_blocking();

        if let Some(res) = res.get() {
            // ogni finestra ha 5 elementi, ciascuno srotolato in 2:
            // verifica anche che WindowClosed arrivi dopo tutti gli item
            assert_eq!(res, vec![10, 10]);
        }
    });
}
#[test]
fn streaming_window_flat_map_test() {
    TestHelper::local_remote_env(|env| {
        let s = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10];
        let source = IteratorSource::new(s.into_iter());
        let res = env
            .stream(source)
            .window_all(CountWindow::tumbling(5))
            .to_streaming_window()
            .flat_map(|x| vec![x, x + 100])
            .fold(0, |acc, x| *acc += x)
            .drop_key()
            .collect_vec();
        env.execute_blocking();

        if let Some(mut res) = res.get() {
            res.sort();
            // finestra 1: 15 + (15 + 500) = 530, finestra 2: 40 + (40 + 500) = 580
            assert_eq!(res, vec![530, 580]);
        }
    });
}

#[test]
fn streaming_window_flat_map_empty_test() {
    TestHelper::local_remote_env(|env| {
        let s = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10];
        let source = IteratorSource::new(s.into_iter());
        let res = env
            .stream(source)
            .window_all(CountWindow::tumbling(5))
            .to_streaming_window()
            .flat_map(|x| if x % 2 == 0 { vec![x] } else { vec![] })
            .fold(0, |acc, x| *acc += x)
            .drop_key()
            .collect_vec();
        env.execute_blocking();

        if let Some(mut res) = res.get() {
            res.sort();
            // finestra 1: 2+4 = 6, finestra 2: 6+8+10 = 24
            assert_eq!(res, vec![6, 24]);
        }
    });
}

/// Event time windows are aligned to multiples of their size, whatever the first timestamp is.
#[test]
fn streaming_window_test_event_time_aligned() {
    TestHelper::local_remote_env(|env| {
        let res = env
            .stream(IteratorSource::new(3..23i64))
            .add_timestamps(|&x| x, |_, &ts| Some(ts))
            .window_all(EventTimeWindow::tumbling(10))
            .to_streaming_window()
            .sum()
            .drop_key()
            .collect_vec();

        env.execute_blocking();

        if let Some(res) = res.get() {
            assert_eq!(
                res,
                vec![(3..10).sum::<i64>(), (10..20).sum(), (20..23).sum()]
            );
        }
    });
}

/// The state of `rich_map` restarts with every window.
#[test]
fn streaming_window_rich_map_test() {
    TestHelper::local_remote_env(|env| {
        let res = env
            .stream(IteratorSource::new(0..9u64))
            .window_all(CountWindow::tumbling(3))
            .to_streaming_window()
            .rich_map(0, |sum, x| {
                *sum += x;
                *sum
            })
            .close()
            .drop_key()
            .collect_vec();

        env.execute_blocking();

        if let Some(res) = res.get() {
            assert_eq!(res, vec![0, 1, 3, 3, 7, 12, 6, 13, 21]);
        }
    });
}

#[test]
fn streaming_window_avg_test() {
    TestHelper::local_remote_env(|env| {
        let res = env
            .stream(IteratorSource::new(0..8u32))
            .window_all(CountWindow::tumbling(4))
            .to_streaming_window()
            .avg()
            .drop_key()
            .collect_vec();

        env.execute_blocking();

        if let Some(res) = res.get() {
            assert_eq!(res, vec![1.5, 5.5]);
        }
    });
}

/// Sessions (gap 30) inside days (1440): the session across midnight is cut in two.
/// Timestamps in minutes: day 0 has 1400..1425, day 1 has 1445..1460 and 1600..1610.
#[test]
fn streaming_window_test_sessions_in_days() {
    TestHelper::local_remote_env(|env| {
        let res = env
            .stream(IteratorSource::new(
                vec![1400i64, 1410, 1425, 1445, 1460, 1600, 1610].into_iter(),
            ))
            .add_timestamps(|&x| x, |_, &ts| Some(ts))
            .window_all(EventTimeWindow::tumbling(1440))
            .to_streaming_window()
            .window(EventTimeSessionWindow::new(30))
            .to_streaming_window()
            .fold((i64::MAX, i64::MIN), |(first, last), ts| {
                *first = (*first).min(ts);
                *last = (*last).max(ts);
            })
            .map(|(first, last)| last - first)
            .fold((0u64, 0i64), |(sessions, active), span| {
                *sessions += 1;
                *active += span;
            })
            .drop_key()
            .collect_vec();

        env.execute_blocking();

        if let Some(res) = res.get() {
            // (sessions, active minutes) of each day
            assert_eq!(res, vec![(1, 25), (2, 25)]);
        }
    });
}

/*
        //#[test]
fn streaming_window_key_per_window() {
    TestHelper::local_remote_env(|env| {
        let source = IteratorSource::new((0u32..10).into_iter());

        let res = env
            .stream(source)
            .window_all(CountWindow::tumbling(5))
            .to_streaming_window()
            .close()
            .collect_vec();             // (id_finestra, elem)

        env.execute_blocking();

        if let Some(res) = res.get() {
            let mut groups: std::collections::BTreeMap<u64, Vec<u32>> = Default::default();
            for (id, v) in res {
                groups.entry(id).or_default().push(v);
            }
            let mut contents: Vec<Vec<u32>> = groups
                .into_values()
                .map(|mut v| { v.sort(); v })
                .collect();
            contents.sort();

            // due finestre, ognuna con la propria chiave
            assert_eq!(contents, vec![vec![0, 1, 2, 3, 4], vec![5, 6, 7, 8, 9]]);
        }
    });
}*/
