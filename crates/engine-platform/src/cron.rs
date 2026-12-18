//! Cron schedules: 5-field Unix cron (`m h dom mon dow`) and Quartz
//! (`s m h dom mon dow [year]`, with `?`), evaluated in a time zone.

use chrono::{DateTime, Datelike, Duration, TimeZone, Timelike, Utc};
use chrono_tz::Tz;

#[derive(Clone, Debug, PartialEq)]
pub struct Cron {
    seconds: Vec<u32>,
    minutes: Vec<u32>,
    hours: Vec<u32>,
    days: Vec<u32>,
    months: Vec<u32>,
    weekdays: Vec<u32>,
    any_day: bool,
    any_weekday: bool,
    tz: Tz,
}

const MONTHS: &[&str] = &[
    "JAN", "FEB", "MAR", "APR", "MAY", "JUN", "JUL", "AUG", "SEP", "OCT", "NOV", "DEC",
];
const DAYS: &[&str] = &["SUN", "MON", "TUE", "WED", "THU", "FRI", "SAT"];

impl Cron {
    /// Parse a 5-field cron or 6/7-field Quartz expression.
    pub fn parse(expression: &str, timezone: &str) -> Result<Self, String> {
        let tz: Tz = timezone
            .parse()
            .map_err(|_| format!("unknown timezone '{timezone}'"))?;
        let fields: Vec<&str> = expression.split_whitespace().collect();
        let (seconds, rest) = match fields.len() {
            5 => ("0", &fields[..]),
            6 | 7 => (fields[0], &fields[1..6]),
            n => return Err(format!("cron needs 5, 6 or 7 fields, got {n}")),
        };
        // Quartz numbers weekdays 1-7 from Sunday; Unix cron 0-6 (7 = Sunday).
        let quartz = fields.len() > 5;
        let weekday_offset = if quartz { 1 } else { 0 };
        let any = |f: &str| f == "*" || f == "?";
        Ok(Self {
            seconds: field(seconds, 0, 59, &[], 0)?,
            minutes: field(rest[0], 0, 59, &[], 0)?,
            hours: field(rest[1], 0, 23, &[], 0)?,
            days: field(rest[2], 1, 31, &[], 0)?,
            months: field(rest[3], 1, 12, MONTHS, 1)?,
            weekdays: field(rest[4], 0, 7, DAYS, weekday_offset)?
                .into_iter()
                .map(|d| if quartz { (d + 6) % 7 } else { d % 7 })
                .collect(),
            any_day: any(rest[2]),
            any_weekday: any(rest[4]),
            tz,
        })
    }

    /// First fire time strictly after `after`.
    pub fn next_after(&self, after: DateTime<Utc>) -> Option<DateTime<Utc>> {
        let local = after.with_timezone(&self.tz);
        let mut t = local.naive_local().with_nanosecond(0)? + Duration::seconds(1);
        // ponytail: steps day/hour/minute until a match; fine for schedules,
        // bounded to 5 years.
        let limit = t + Duration::days(366 * 5);
        while t < limit {
            if !self.months.contains(&t.month()) {
                t = (t.date().with_day(1)? + chrono::Months::new(1)).and_hms_opt(0, 0, 0)?;
                continue;
            }
            if !self.day_matches(t.date()) {
                t = (t.date() + Duration::days(1)).and_hms_opt(0, 0, 0)?;
                continue;
            }
            if !self.hours.contains(&t.hour()) {
                t = t.with_minute(0)?.with_second(0)? + Duration::hours(1);
                continue;
            }
            if !self.minutes.contains(&t.minute()) {
                t = t.with_second(0)? + Duration::minutes(1);
                continue;
            }
            if !self.seconds.contains(&t.second()) {
                t += Duration::seconds(1);
                continue;
            }
            // Skip local times that do not exist (DST gaps).
            if let Some(fire) = self.tz.from_local_datetime(&t).earliest() {
                return Some(fire.with_timezone(&Utc));
            }
            t += Duration::seconds(1);
        }
        None
    }

    fn day_matches(&self, date: chrono::NaiveDate) -> bool {
        let day = self.days.contains(&date.day());
        let weekday = self
            .weekdays
            .contains(&date.weekday().num_days_from_sunday());
        // Cron: when both are restricted, either may match.
        match (self.any_day, self.any_weekday) {
            (true, true) => true,
            (true, false) => weekday,
            (false, true) => day,
            (false, false) => day || weekday,
        }
    }
}

fn field(
    text: &str,
    min: u32,
    max: u32,
    names: &[&str],
    name_base: u32,
) -> Result<Vec<u32>, String> {
    let mut values = Vec::new();
    for part in text.split(',') {
        let (range, step) = match part.split_once('/') {
            Some((range, step)) => (
                range,
                step.parse::<u32>()
                    .ok()
                    .filter(|s| *s > 0)
                    .ok_or_else(|| format!("bad step in '{part}'"))?,
            ),
            None => (part, 1),
        };
        let value = |v: &str| -> Result<u32, String> {
            if let Some(index) = names.iter().position(|n| n.eq_ignore_ascii_case(v)) {
                return Ok(index as u32 + name_base);
            }
            v.parse::<u32>()
                .map_err(|_| format!("bad value '{v}' in '{text}'"))
        };
        let (start, end) = if range == "*" || range == "?" {
            (min, max)
        } else if let Some((a, b)) = range.split_once('-') {
            (value(a)?, value(b)?)
        } else {
            let v = value(range)?;
            (v, if part.contains('/') { max } else { v })
        };
        if start < min || end > max || start > end {
            return Err(format!("'{part}' is out of range {min}-{max}"));
        }
        values.extend((start..=end).step_by(step as usize));
    }
    values.sort_unstable();
    values.dedup();
    Ok(values)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(text: &str) -> DateTime<Utc> {
        DateTime::parse_from_rfc3339(text)
            .unwrap()
            .with_timezone(&Utc)
    }

    #[test]
    fn unix_and_quartz() {
        let every_minute = Cron::parse("* * * * *", "UTC").unwrap();
        assert_eq!(
            every_minute.next_after(at("2026-01-01T10:00:30Z")),
            Some(at("2026-01-01T10:01:00Z"))
        );
        let weekdays_9 = Cron::parse("0 9 * * MON-FRI", "UTC").unwrap();
        // 2026-01-03 is a Saturday.
        assert_eq!(
            weekdays_9.next_after(at("2026-01-03T00:00:00Z")),
            Some(at("2026-01-05T09:00:00Z"))
        );
        let quartz = Cron::parse("30 15 10 ? * 2", "America/Sao_Paulo").unwrap();
        // Quartz 2 = Monday, 10:15:30 at UTC-3.
        assert_eq!(
            quartz.next_after(at("2026-01-03T00:00:00Z")),
            Some(at("2026-01-05T13:15:30Z"))
        );
        let every_15 = Cron::parse("*/15 * * * *", "UTC").unwrap();
        assert_eq!(
            every_15.next_after(at("2026-01-01T10:16:00Z")),
            Some(at("2026-01-01T10:30:00Z"))
        );
        assert!(Cron::parse("* * *", "UTC").is_err());
        assert!(Cron::parse("61 * * * *", "UTC").is_err());
    }
}
