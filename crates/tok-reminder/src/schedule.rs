//! 调度规则（一次性 `Once` 与标准 5 字段 UTC `Cron`）及多 schedule 复合游标计算。

use crate::{Error, Result};
use serde::{Deserialize, Serialize};

/// 单个触发点的调度规则。
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Schedule {
    /// 在指定 Unix 毫秒时刻触发一次。
    Once {
        /// 触发时刻（Unix 毫秒）。
        at_ms: i64,
    },
    /// 标准 5 字段 UTC Cron 表达式：`分 时 日 月 周`（周日为 0 或 7）。
    Cron {
        /// Cron 表达式文本。
        expr: String,
    },
}

/// 多 schedule 任务的复合游标：同一时刻命中多个条目时按 `index` 递增依次触发。
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Tick {
    /// 计划触发的 Unix 毫秒时刻。
    pub at_ms: i64,
    /// 命中条目在 `Job.schedules` 中的下标。
    pub index: usize,
}

/// 解析后的单条调度规则。
#[derive(Clone, Debug)]
pub(crate) enum CompiledSchedule {
    Once(i64),
    Cron(CronExpr),
}

impl CompiledSchedule {
    pub(crate) fn compile(schedule: &Schedule) -> Result<Self> {
        match schedule {
            Schedule::Once { at_ms } => {
                if *at_ms <= 0 {
                    return Err(Error::InvalidInput("Once 触发时刻必须为正整数毫秒"));
                }
                Ok(Self::Once(*at_ms))
            }
            Schedule::Cron { expr } => Ok(Self::Cron(CronExpr::parse(expr)?)),
        }
    }

    /// 计算严格晚于 `after_ms` 的下一次触发时刻。
    pub(crate) fn next_after(&self, after_ms: i64) -> Option<i64> {
        match self {
            Self::Once(at_ms) => (*at_ms > after_ms).then_some(*at_ms),
            Self::Cron(cron) => cron.next_after_ms(after_ms),
        }
    }

    /// 计算不早于 `from_ms` 的首次触发时刻（含边界）。
    pub(crate) fn next_from(&self, from_ms: i64) -> Option<i64> {
        match self {
            Self::Once(at_ms) => (*at_ms >= from_ms).then_some(*at_ms),
            Self::Cron(cron) => cron.next_after_ms(from_ms.saturating_sub(1)),
        }
    }
}

/// 多条调度规则的组合计算器。
#[derive(Clone, Debug)]
pub(crate) struct ScheduleGroup {
    entries: Vec<CompiledSchedule>,
}

impl ScheduleGroup {
    pub(crate) fn compile<'a>(schedules: impl IntoIterator<Item = &'a Schedule>) -> Result<Self> {
        let mut entries = Vec::new();
        for schedule in schedules {
            entries.push(CompiledSchedule::compile(schedule)?);
        }
        if entries.is_empty() {
            return Err(Error::InvalidInput("至少需要一条调度规则"));
        }
        Ok(Self { entries })
    }

    /// 计算不早于 `from_ms` 的最早触发游标（首次注册或定义变更时使用）。
    pub(crate) fn next_from(&self, from_ms: i64) -> Option<Tick> {
        let mut best: Option<Tick> = None;
        for (index, entry) in self.entries.iter().enumerate() {
            if let Some(at_ms) = entry.next_from(from_ms) {
                let candidate = Tick { at_ms, index };
                if best.is_none_or(|current| candidate < current) {
                    best = Some(candidate);
                }
            }
        }
        best
    }

    /// 计算严格晚于 `cursor` 的下一个复合游标（同一时刻优先推进更大的 `index`）。
    pub(crate) fn next_after(&self, cursor: Tick) -> Option<Tick> {
        let mut best: Option<Tick> = None;
        for (index, entry) in self.entries.iter().enumerate() {
            let at_ms = if index > cursor.index {
                entry.next_from(cursor.at_ms)
            } else {
                entry.next_after(cursor.at_ms)
            };
            if let Some(at_ms) = at_ms {
                let candidate = Tick { at_ms, index };
                if best.is_none_or(|current| candidate < current) {
                    best = Some(candidate);
                }
            }
        }
        best
    }
}

/// 标准 5 字段 UTC Cron 表达式（位掩码表示）。
#[derive(Clone, Debug)]
pub(crate) struct CronExpr {
    minutes: u64,   // 0..=59
    hours: u32,     // 0..=23
    days: u32,      // 1..=31
    months: u16,    // 1..=12
    weekdays: u8,   // 0..=6 (0 = Sunday)
    dom_wild: bool, // 日字段是否为 *
    dow_wild: bool, // 周字段是否为 *
}

impl CronExpr {
    pub(crate) fn parse(input: &str) -> Result<Self> {
        let parts: Vec<&str> = input.split_whitespace().collect();
        if parts.len() != 5 {
            return Err(Error::InvalidCron("必须为 5 字段（分 时 日 月 周）"));
        }
        let minutes = parse_field_u64(parts[0], 0, 59, false)?;
        let hours = parse_field_u64(parts[1], 0, 23, false)? as u32;
        let days = parse_field_u64(parts[2], 1, 31, false)? as u32;
        let months = parse_field_u64(parts[3], 1, 12, false)? as u16;
        let weekdays = parse_field_u64(parts[4], 0, 7, true)? as u8;
        let dom_wild = parts[2] == "*";
        let dow_wild = parts[4] == "*";
        Ok(Self {
            minutes,
            hours,
            days,
            months,
            weekdays,
            dom_wild,
            dow_wild,
        })
    }

    pub(crate) fn next_after_ms(&self, after_ms: i64) -> Option<i64> {
        // 对齐到严格大于 after_ms 的下一整分钟（UTC）。
        let next_min_total = after_ms.div_euclid(60_000).checked_add(1)?;
        let (mut year, mut month, mut day, mut hour, mut minute) =
            unix_minutes_to_ymdhms(next_min_total);
        let max_year = year.saturating_add(8);

        while year <= max_year {
            if (self.months & (1u16 << month)) == 0 {
                month += 1;
                if month > 12 {
                    month = 1;
                    year += 1;
                }
                day = 1;
                hour = 0;
                minute = 0;
                continue;
            }
            let dim = days_in_month(year, month);
            if day > dim {
                day = 1;
                month += 1;
                if month > 12 {
                    month = 1;
                    year += 1;
                }
                hour = 0;
                minute = 0;
                continue;
            }
            let dow = weekday(year, month, day);
            if !self.matches_day(day, dow) {
                day += 1;
                hour = 0;
                minute = 0;
                continue;
            }
            if (self.hours & (1u32 << hour)) == 0 {
                hour += 1;
                minute = 0;
                if hour >= 24 {
                    hour = 0;
                    day += 1;
                }
                continue;
            }
            if (self.minutes & (1u64 << minute)) == 0 {
                minute += 1;
                if minute >= 60 {
                    minute = 0;
                    hour += 1;
                    if hour >= 24 {
                        hour = 0;
                        day += 1;
                    }
                }
                continue;
            }
            let total_min = ymdhm_to_unix_minutes(year, month, day, hour, minute);
            return total_min.checked_mul(60_000);
        }
        None
    }

    fn matches_day(&self, day: u32, dow: u8) -> bool {
        let dom_match = (self.days & (1u32 << day)) != 0;
        let dow_match = (self.weekdays & (1u8 << dow)) != 0;
        match (self.dom_wild, self.dow_wild) {
            (true, true) => true,
            (false, true) => dom_match,
            (true, false) => dow_match,
            // 标准 Vixie cron 语义：日与周均非 * 时取并集。
            (false, false) => dom_match || dow_match,
        }
    }
}

fn parse_field_u64(field: &str, min: u32, max: u32, is_dow: bool) -> Result<u64> {
    if field.is_empty() {
        return Err(Error::InvalidCron("字段不能为空"));
    }
    let mut mask = 0u64;
    for part in field.split(',') {
        if part.is_empty() {
            return Err(Error::InvalidCron("列表项不能为空"));
        }
        let (range_part, step) = match part.split_once('/') {
            Some((left, step_str)) => {
                let step = step_str
                    .parse::<u32>()
                    .map_err(|_| Error::InvalidCron("步长必须为正整数"))?;
                if step == 0 || step > max.saturating_sub(min) + 1 {
                    return Err(Error::InvalidCron("步长超出范围"));
                }
                (left, step)
            }
            None => (part, 1),
        };
        let (start, end) = if range_part == "*" {
            (min, max)
        } else if let Some((a, b)) = range_part.split_once('-') {
            let start = a
                .parse::<u32>()
                .map_err(|_| Error::InvalidCron("范围起点无效"))?;
            let end = b
                .parse::<u32>()
                .map_err(|_| Error::InvalidCron("范围终点无效"))?;
            if start < min || end > max || start > end {
                return Err(Error::InvalidCron("范围越界或逆序"));
            }
            (start, end)
        } else {
            let val = range_part
                .parse::<u32>()
                .map_err(|_| Error::InvalidCron("数值无效"))?;
            if val < min || val > max {
                return Err(Error::InvalidCron("数值越界"));
            }
            if part.contains('/') {
                (val, max)
            } else {
                (val, val)
            }
        };
        let mut current = start;
        while current <= end {
            let bit = if is_dow && current == 7 { 0 } else { current };
            mask |= 1u64 << bit;
            match current.checked_add(step) {
                Some(next) => current = next,
                None => break,
            }
        }
    }
    if mask == 0 {
        return Err(Error::InvalidCron("字段未匹配任何有效值"));
    }
    Ok(mask)
}

fn is_leap_year(year: i32) -> bool {
    (year % 4 == 0 && year % 100 != 0) || (year % 400 == 0)
}

fn days_in_month(year: i32, month: u32) -> u32 {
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
        _ => 30,
    }
}

// Howard Hinnant civil-from-days / days-from-civil 算法（UTC）。
fn days_from_civil(year: i32, month: u32, day: u32) -> i64 {
    let y = i64::from(year) - if month <= 2 { 1 } else { 0 };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let m = i64::from(month);
    let doy = (153 * (m + if m > 2 { -3 } else { 9 }) + 2) / 5 + i64::from(day) - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

fn civil_from_days(z: i64) -> (i32, u32, u32) {
    let z = z + 719_468;
    let era = z.div_euclid(146_097);
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = (yoe as i64) + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = (y + if m <= 2 { 1 } else { 0 }) as i32;
    (year, m as u32, d as u32)
}

fn weekday(year: i32, month: u32, day: u32) -> u8 {
    // 1970-01-01 为星期四（4）。
    let days = days_from_civil(year, month, day);
    (days + 4).rem_euclid(7) as u8
}

fn unix_minutes_to_ymdhms(total_min: i64) -> (i32, u32, u32, u32, u32) {
    let days = total_min.div_euclid(1440);
    let rem = total_min.rem_euclid(1440) as u32;
    let (y, m, d) = civil_from_days(days);
    (y, m, d, rem / 60, rem % 60)
}

fn ymdhm_to_unix_minutes(year: i32, month: u32, day: u32, hour: u32, minute: u32) -> i64 {
    days_from_civil(year, month, day) * 1440 + i64::from(hour) * 60 + i64::from(minute)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cron_computes_daily_weekly_and_multi_schedule_ticks() {
        // 2026-11-27 00:00:00 UTC
        let base = ymdhm_to_unix_minutes(2026, 11, 27, 0, 0) * 60_000;
        let group = ScheduleGroup::compile(&[
            Schedule::Cron {
                expr: "0 5 * * *".into(),
            },
            Schedule::Cron {
                expr: "0 5 * * *".into(),
            },
        ])
        .unwrap();
        let first = group.next_from(base).unwrap();
        let expected_5am = ymdhm_to_unix_minutes(2026, 11, 27, 5, 0) * 60_000;
        assert_eq!(
            first,
            Tick {
                at_ms: expected_5am,
                index: 0
            }
        );
        // 同刻第二个 schedule 按 index 依次触发。
        let second = group.next_after(first).unwrap();
        assert_eq!(
            second,
            Tick {
                at_ms: expected_5am,
                index: 1
            }
        );
        // 之后推进到次日 05:00 index 0。
        let third = group.next_after(second).unwrap();
        assert_eq!(
            third,
            Tick {
                at_ms: ymdhm_to_unix_minutes(2026, 11, 28, 5, 0) * 60_000,
                index: 0
            }
        );
    }

    #[test]
    fn once_schedule_fires_once_and_terminates() {
        let group = ScheduleGroup::compile(&[Schedule::Once { at_ms: 5000 }]).unwrap();
        let first = group.next_from(1000).unwrap();
        assert_eq!(
            first,
            Tick {
                at_ms: 5000,
                index: 0
            }
        );
        assert_eq!(group.next_after(first), None);
    }

    #[test]
    fn invalid_cron_is_rejected() {
        for expr in ["", "* * *", "60 * * * *", "*/0 * * * *", "5-2 * * * *"] {
            assert!(matches!(CronExpr::parse(expr), Err(Error::InvalidCron(_))));
        }
    }
}
