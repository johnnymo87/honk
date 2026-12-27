//! Local-time parsing and resolution for `_honk/quote`'s `Pick::Time`.
//!
//! Uses `libc::localtime_r` / `libc::mktime` (matching `pick::local_time`, which prints quote
//! headers) behind a [`TimeZone`] trait so year rollover, bare-time wraparound, leap years,
//! DST spring-forward gaps, and DST fall-back ambiguous hours are unit-tested deterministically
//! without mutating `TZ`.

use honk_wire::quote::{TimeSpec, parse_time_spec};

/// Future grace window for explicit `MM-DD HH:MM` before rolling back to the previous year.
/// A timestamp up to 7 days ahead stays in the current year (so a near-future typo reports
/// "no replies at or after ..." instead of quoting a whole year); further ahead rolls back
/// to the previous year (e.g. `12-31 23:55` quoted in January).
const ROLLOVER_GRACE_SECS: i64 = 7 * 86_400;

/// A civil minute in local time.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LocalMinute {
    pub year: i32,
    pub month: u8,
    pub day: u8,
    pub hour: u8,
    pub minute: u8,
}

impl LocalMinute {
    /// `MM-DD HH:MM`, matching `# MM-DD HH:MM (trigger)` quote headers.
    pub fn format_header(self) -> String {
        format!(
            "{:02}-{:02} {:02}:{:02}",
            self.month, self.day, self.hour, self.minute
        )
    }

    /// `HH:MM`.
    pub fn format_hhmm(self) -> String {
        format!("{:02}:{:02}", self.hour, self.minute)
    }

    pub fn same_date(self, other: Self) -> bool {
        self.year == other.year && self.month == other.month && self.day == other.day
    }
}

/// A resolved `Pick::Time { from }` cutoff.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedTime {
    /// Start of the resolved local minute (`:00`), in unix seconds.
    /// For a DST fall-back ambiguous minute, this is the earlier occurrence so no reply
    /// stamped with that header minute is missed.
    pub secs: i64,
    /// The resolved local civil minute.
    pub local: LocalMinute,
    /// True when the input included a date (`MM-DD HH:MM`); false for bare `HH:MM`.
    pub had_date: bool,
    /// Canonical display string (`HH:MM` or `MM-DD HH:MM`).
    pub display: String,
}

/// Local timezone operations needed by `Pick::Time`.
pub trait TimeZone {
    fn local_minute(&self, secs: i64) -> Option<LocalMinute>;

    /// Resolves a local civil minute (`:00` seconds) to unix seconds.
    /// Returns `None` if the minute does not exist (DST spring-forward gap).
    /// Returns the earlier unix timestamp if the minute occurs twice (DST fall-back).
    fn resolve_local(&self, m: LocalMinute) -> Option<i64>;
}

/// The host's local timezone via `libc::localtime_r` and `libc::mktime`.
#[derive(Debug, Clone, Copy, Default)]
pub struct SystemTz;

fn localtime_tm(secs: i64) -> Option<libc::tm> {
    let t: libc::time_t = secs;
    // SAFETY: localtime_r writes only into `tm`, which we own; honkd never calls setenv.
    let mut tm: libc::tm = unsafe { std::mem::zeroed() };
    let r = unsafe { libc::localtime_r(&t, &mut tm) };
    if r.is_null() { None } else { Some(tm) }
}

fn tm_to_local_minute(tm: &libc::tm) -> LocalMinute {
    LocalMinute {
        year: tm.tm_year + 1900,
        month: (tm.tm_mon + 1) as u8,
        day: tm.tm_mday as u8,
        hour: tm.tm_hour as u8,
        minute: tm.tm_min as u8,
    }
}

impl TimeZone for SystemTz {
    fn local_minute(&self, secs: i64) -> Option<LocalMinute> {
        localtime_tm(secs).map(|tm| tm_to_local_minute(&tm))
    }

    fn resolve_local(&self, m: LocalMinute) -> Option<i64> {
        // Probe both DST states (`tm_isdst = 1` and `0`) and keep every candidate that
        // round-trips through `localtime_r` to the exact requested civil minute (`:00`).
        // - Normal minute: one candidate round-trips.
        // - DST spring-forward gap: neither round-trips -> `None`.
        // - DST fall-back ambiguous minute: both round-trip -> `min` picks the earlier one.
        let mut best: Option<i64> = None;
        for isdst in [1, 0] {
            let mut tm: libc::tm = unsafe { std::mem::zeroed() };
            tm.tm_year = m.year - 1900;
            tm.tm_mon = i32::from(m.month) - 1;
            tm.tm_mday = i32::from(m.day);
            tm.tm_hour = i32::from(m.hour);
            tm.tm_min = i32::from(m.minute);
            tm.tm_sec = 0;
            tm.tm_isdst = isdst;
            // SAFETY: mktime reads/writes only `tm`, which we own; honkd never calls setenv.
            let t = unsafe { libc::mktime(&mut tm) };
            if t == -1 {
                // Could be genuine error or 1969-12-31 23:59:59; verify via localtime_r.
                let Some(rt) = localtime_tm(t) else {
                    continue;
                };
                if tm_to_local_minute(&rt) == m && rt.tm_sec == 0 {
                    best = Some(best.map_or(t, |b| b.min(t)));
                }
                continue;
            }
            if let Some(rt) = localtime_tm(t)
                && tm_to_local_minute(&rt) == m
                && rt.tm_sec == 0
            {
                best = Some(best.map_or(t, |b| b.min(t)));
            }
        }
        best
    }
}

pub fn now_unix_secs() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

fn is_leap_year(year: i32) -> bool {
    (year % 4 == 0 && year % 100 != 0) || year % 400 == 0
}

fn days_in_month(year: i32, month: u8) -> u8 {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 => {
            if is_leap_year(year) {
                29
            } else {
                28
            }
        }
        _ => 0,
    }
}

fn prev_day(year: i32, month: u8, day: u8) -> (i32, u8, u8) {
    if day > 1 {
        (year, month, day - 1)
    } else if month > 1 {
        let pm = month - 1;
        (year, pm, days_in_month(year, pm))
    } else {
        (year - 1, 12, 31)
    }
}

/// Parses and resolves `raw` (`HH:MM` or `MM-DD HH:MM`) against `now_secs` in `tz`.
pub fn resolve_time_spec(
    raw: &str,
    now_secs: i64,
    tz: &impl TimeZone,
) -> Result<ResolvedTime, String> {
    let spec = parse_time_spec(raw)?;
    let now = tz
        .local_minute(now_secs)
        .ok_or_else(|| "cannot read local clock".to_string())?;
    let trimmed = raw.trim();
    match spec {
        TimeSpec::Time { hour, minute } => {
            let today = LocalMinute {
                year: now.year,
                month: now.month,
                day: now.day,
                hour,
                minute,
            };
            if let Some(t) = tz.resolve_local(today)
                && t <= now_secs
            {
                return Ok(ResolvedTime {
                    secs: t,
                    local: today,
                    had_date: false,
                    display: spec.display(),
                });
            }
            let (py, pm, pd) = prev_day(now.year, now.month, now.day);
            let yesterday = LocalMinute {
                year: py,
                month: pm,
                day: pd,
                hour,
                minute,
            };
            let secs = tz.resolve_local(yesterday).ok_or_else(|| {
                format!(
                    "invalid time {trimmed:?}: does not exist in local time (DST spring-forward)"
                )
            })?;
            Ok(ResolvedTime {
                secs,
                local: yesterday,
                had_date: false,
                display: spec.display(),
            })
        }
        TimeSpec::DateTime {
            month,
            day,
            hour,
            minute,
        } => {
            let try_year = |year: i32| -> Result<ResolvedTime, String> {
                let m = LocalMinute {
                    year,
                    month,
                    day,
                    hour,
                    minute,
                };
                let secs = tz.resolve_local(m).ok_or_else(|| {
                    format!(
                        "invalid time {trimmed:?}: does not exist in local time (DST spring-forward)"
                    )
                })?;
                Ok(ResolvedTime {
                    secs,
                    local: m,
                    had_date: true,
                    display: spec.display(),
                })
            };

            if day <= days_in_month(now.year, month) {
                let cand = LocalMinute {
                    year: now.year,
                    month,
                    day,
                    hour,
                    minute,
                };
                if let Some(t) = tz.resolve_local(cand) {
                    if t <= now_secs + ROLLOVER_GRACE_SECS {
                        return Ok(ResolvedTime {
                            secs: t,
                            local: cand,
                            had_date: true,
                            display: spec.display(),
                        });
                    }
                    // More than 7 days ahead in `now.year`: roll back to previous valid year
                    // (for Feb 29, the previous leap year).
                    let prev_year = if month == 2 && day == 29 {
                        (1..=8)
                            .map(|d| now.year - d)
                            .find(|&y| is_leap_year(y))
                            .unwrap_or(now.year - 4)
                    } else {
                        now.year - 1
                    };
                    return try_year(prev_year);
                }
                // `cand` fell in a DST spring-forward gap in `now.year`. Check whether the date
                // itself is far enough in the future that the user meant `now.year - 1`.
                let noon = LocalMinute {
                    year: now.year,
                    month,
                    day,
                    hour: 12,
                    minute: 0,
                };
                if tz
                    .resolve_local(noon)
                    .is_some_and(|t| t > now_secs + ROLLOVER_GRACE_SECS)
                    && day <= days_in_month(now.year - 1, month)
                {
                    return try_year(now.year - 1);
                }
                return Err(format!(
                    "invalid time {trimmed:?}: does not exist in local time (DST spring-forward)"
                ));
            }

            // Only reachable for `02-29` when `now.year` is not a leap year.
            if day <= days_in_month(now.year - 1, month) {
                return try_year(now.year - 1);
            }
            Err(format!(
                "invalid time {trimmed:?}: {month:02}-{day:02} does not exist in {} or {}",
                now.year,
                now.year - 1
            ))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Deterministic fake timezone with fixed UTC offset and optional DST transitions:
    /// - `spring_gap`: `(year, month, day, hour)` where that local hour does not exist (jumps +1h)
    /// - `fall_back`: `(year, month, day, hour)` where that local hour occurs twice (repeats -1h)
    ///
    /// Simplified US-Eastern-like model: standard offset `std_offset` (e.g. -5h), DST offset
    /// `std_offset + 3600` (e.g. -4h) between `spring_utc` and `fall_utc`.
    struct FakeTz {
        std_offset: i64,
        /// `(spring_utc, fall_utc)` pairs where DST (+1h) is active for `spring_utc <= utc < fall_utc`.
        dst_spans: Vec<(i64, i64)>,
    }

    impl FakeTz {
        fn utc() -> Self {
            Self {
                std_offset: 0,
                dst_spans: vec![],
            }
        }

        fn us_eastern_2026() -> Self {
            // 2026 US Eastern:
            // Spring forward: 2026-03-08 02:00 EST (07:00 UTC) -> 03:00 EDT
            // Fall back:      2026-11-01 02:00 EDT (06:00 UTC) -> 01:00 EST
            let spring = civil_to_utc(2026, 3, 8, 7, 0);
            let fall = civil_to_utc(2026, 11, 1, 6, 0);
            Self {
                std_offset: -5 * 3600,
                dst_spans: vec![(spring, fall)],
            }
        }

        fn offset_at(&self, utc: i64) -> i64 {
            if self
                .dst_spans
                .iter()
                .any(|&(start, end)| utc >= start && utc < end)
            {
                self.std_offset + 3600
            } else {
                self.std_offset
            }
        }
    }

    fn civil_to_days(y: i32, m: u8, d: u8) -> i64 {
        // Howard Hinnant's algorithm.
        let y = i64::from(y) - i64::from(m <= 2);
        let era = y.div_euclid(400);
        let yoe = y.rem_euclid(400);
        let mp = i64::from(m) + if m > 2 { -3 } else { 9 };
        let doy = (153 * mp + 2) / 5 + i64::from(d) - 1;
        let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
        era * 146_097 + doe - 719_468
    }

    fn days_to_civil(z: i64) -> (i32, u8, u8) {
        let z = z + 719_468;
        let era = z.div_euclid(146_097);
        let doe = z.rem_euclid(146_097);
        let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
        let y = yoe + era * 400;
        let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
        let mp = (5 * doy + 2) / 153;
        let d = doy - (153 * mp + 2) / 5 + 1;
        let m = mp + if mp < 10 { 3 } else { -9 };
        let y = y + i64::from(m <= 2);
        (y as i32, m as u8, d as u8)
    }

    fn civil_to_utc(y: i32, m: u8, d: u8, h: u8, min: u8) -> i64 {
        civil_to_days(y, m, d) * 86_400 + i64::from(h) * 3600 + i64::from(min) * 60
    }

    fn utc_to_local_minute(local_secs: i64) -> LocalMinute {
        let days = local_secs.div_euclid(86_400);
        let sod = local_secs.rem_euclid(86_400);
        let (year, month, day) = days_to_civil(days);
        let hour = (sod / 3600) as u8;
        let minute = ((sod % 3600) / 60) as u8;
        LocalMinute {
            year,
            month,
            day,
            hour,
            minute,
        }
    }

    impl TimeZone for FakeTz {
        fn local_minute(&self, secs: i64) -> Option<LocalMinute> {
            let off = self.offset_at(secs);
            Some(utc_to_local_minute(secs + off))
        }

        fn resolve_local(&self, m: LocalMinute) -> Option<i64> {
            let wall = civil_to_utc(m.year, m.month, m.day, m.hour, m.minute);
            let mut best: Option<i64> = None;
            for off in [self.std_offset + 3600, self.std_offset] {
                let utc = wall - off;
                if self.offset_at(utc) == off && self.local_minute(utc) == Some(m) {
                    best = Some(best.map_or(utc, |b| b.min(utc)));
                }
            }
            best
        }
    }

    #[test]
    fn bare_time_earlier_than_now_is_today_and_later_is_yesterday() {
        let tz = FakeTz::utc();
        // now = 2026-12-27 08:15:30 UTC
        let now = civil_to_utc(2026, 12, 27, 8, 15) + 30;

        let r = resolve_time_spec("00:07", now, &tz).unwrap();
        assert_eq!(r.secs, civil_to_utc(2026, 12, 27, 0, 7));
        assert_eq!(r.local.day, 27);
        assert!(!r.had_date);
        assert_eq!(r.display, "00:07");

        // Same minute as now (08:15:00 <= 08:15:30) is today.
        let r_same = resolve_time_spec("08:15", now, &tz).unwrap();
        assert_eq!(r_same.secs, civil_to_utc(2026, 12, 27, 8, 15));

        // 1 minute later than now (08:16 > 08:15:30) wraps to yesterday.
        let r_yest = resolve_time_spec("08:16", now, &tz).unwrap();
        assert_eq!(r_yest.secs, civil_to_utc(2026, 12, 26, 8, 16));
        assert_eq!(r_yest.local.day, 26);
        assert!(!r_yest.had_date);

        // Bare time wraparound across year boundary: now = 2027-01-01 00:05 -> 23:55 is 2026-12-31.
        let jan1 = civil_to_utc(2027, 1, 1, 0, 5);
        let r_ny = resolve_time_spec("23:55", jan1, &tz).unwrap();
        assert_eq!(r_ny.secs, civil_to_utc(2026, 12, 31, 23, 55));
        assert_eq!(
            (r_ny.local.year, r_ny.local.month, r_ny.local.day),
            (2026, 12, 31)
        );
    }

    #[test]
    fn explicit_date_handles_year_rollover_and_near_future_typos() {
        let tz = FakeTz::utc();
        // Quoted in January: `12-31 23:55` rolls back to previous year.
        let jan2 = civil_to_utc(2027, 1, 2, 10, 0);
        let r = resolve_time_spec("12-31 23:55", jan2, &tz).unwrap();
        assert_eq!(r.secs, civil_to_utc(2026, 12, 31, 23, 55));
        assert_eq!(r.local.year, 2026);
        assert!(r.had_date);
        assert_eq!(r.display, "12-31 23:55");

        // Near-future typo on the same day stays in current year (so caller gets
        // "no replies at or after ..." instead of quoting a year of history).
        let dec27 = civil_to_utc(2026, 12, 27, 8, 15);
        let r_future = resolve_time_spec("12-27 09:00", dec27, &tz).unwrap();
        assert_eq!(r_future.secs, civil_to_utc(2026, 12, 27, 9, 0));
        assert_eq!(r_future.local.year, 2026);
    }

    #[test]
    fn dst_spring_forward_and_fall_back() {
        let tz = FakeTz::us_eastern_2026();

        // Spring forward: 2026-03-08 02:30 does not exist in US Eastern.
        let mar8_noon = civil_to_utc(2026, 3, 8, 16, 0); // 12:00 EDT
        // Explicit date in spring-forward gap is rejected.
        let err = resolve_time_spec("03-08 02:30", mar8_noon, &tz).unwrap_err();
        assert!(err.contains("DST spring-forward"), "{err}");

        // Bare time `02:30` on spring-forward day falls back to yesterday's 02:30 (most recent occurrence).
        let r_bare = resolve_time_spec("02:30", mar8_noon, &tz).unwrap();
        assert_eq!(
            (
                r_bare.local.year,
                r_bare.local.month,
                r_bare.local.day,
                r_bare.local.hour,
                r_bare.local.minute
            ),
            (2026, 3, 7, 2, 30)
        );

        // Fall back: 2026-11-01 01:30 occurs twice — 05:30 UTC (EDT) and 06:30 UTC (EST).
        let nov1_noon = civil_to_utc(2026, 11, 1, 17, 0); // 12:00 EST
        let r_fb = resolve_time_spec("11-01 01:30", nov1_noon, &tz).unwrap();
        // Must pick the earlier occurrence (05:30 UTC = 01:30 EDT) so no reply stamped 01:30 is missed.
        assert_eq!(r_fb.secs, civil_to_utc(2026, 11, 1, 5, 30));

        // Same for bare `01:30` during or after the fall-back hour.
        let r_fb_bare = resolve_time_spec("01:30", nov1_noon, &tz).unwrap();
        assert_eq!(r_fb_bare.secs, civil_to_utc(2026, 11, 1, 5, 30));
    }

    #[test]
    fn leap_day_feb_29_resolution() {
        let tz = FakeTz::utc();
        // In a leap year (2028), `02-29 12:00` on March 1 resolves to 2028-02-29.
        let mar1_2028 = civil_to_utc(2028, 3, 1, 10, 0);
        let r = resolve_time_spec("02-29 12:00", mar1_2028, &tz).unwrap();
        assert_eq!(r.secs, civil_to_utc(2028, 2, 29, 12, 0));

        // In 2025 (year after leap year 2024), `02-29 12:00` resolves to 2024-02-29.
        let jan5_2025 = civil_to_utc(2025, 1, 5, 10, 0);
        let r = resolve_time_spec("02-29 12:00", jan5_2025, &tz).unwrap();
        assert_eq!(r.secs, civil_to_utc(2024, 2, 29, 12, 0));

        // In 2026 (neither 2026 nor 2025 is a leap year), `02-29 12:00` is rejected.
        let dec27_2026 = civil_to_utc(2026, 12, 27, 10, 0);
        let err = resolve_time_spec("02-29 12:00", dec27_2026, &tz).unwrap_err();
        assert!(err.contains("02-29 does not exist"), "{err}");
    }

    #[test]
    fn system_tz_round_trips_now() {
        let now = now_unix_secs();
        let m = SystemTz.local_minute(now).unwrap();
        let resolved = SystemTz.resolve_local(m).unwrap();
        // Start of the current minute must be within 0..=60s of now (or up to 3660s during fall-back).
        assert!(
            now - resolved >= 0 && now - resolved <= 3660,
            "now={now} resolved={resolved}"
        );
        assert_eq!(SystemTz.local_minute(resolved), Some(m));
    }
}
