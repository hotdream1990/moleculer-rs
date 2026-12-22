// A jiff time zone as a `chrono::TimeZone`, which is what croner takes.

use chrono::{Datelike, FixedOffset, MappedLocalTime, NaiveDate, NaiveDateTime, Offset, Timelike};
use jiff::tz::{AmbiguousOffset, TimeZone};

#[derive(Clone, Debug)]
pub(crate) struct Zone(TimeZone);

/// The offset of [`Zone`] at one instant.
#[derive(Clone, Debug)]
pub(crate) struct ZoneOffset {
    zone: Zone,
    fixed: FixedOffset,
}

impl Zone {
    pub(crate) fn utc() -> Self {
        Self(TimeZone::UTC)
    }

    /// The zone of an IANA name, `None` when it is not known.
    pub(crate) fn get(name: &str) -> Option<Self> {
        TimeZone::get(name).ok().map(Self)
    }

    fn at(&self, offset: jiff::tz::Offset) -> ZoneOffset {
        ZoneOffset {
            zone: self.clone(),
            // jiff keeps offsets within a day, which is what chrono takes.
            fixed: FixedOffset::east_opt(offset.seconds()).expect("offset within a day"),
        }
    }
}

impl Offset for ZoneOffset {
    fn fix(&self) -> FixedOffset {
        self.fixed
    }
}

impl chrono::TimeZone for Zone {
    type Offset = ZoneOffset;

    fn from_offset(offset: &ZoneOffset) -> Self {
        offset.zone.clone()
    }

    fn offset_from_local_date(&self, local: &NaiveDate) -> MappedLocalTime<ZoneOffset> {
        self.offset_from_local_datetime(&local.and_time(Default::default()))
    }

    fn offset_from_local_datetime(&self, local: &NaiveDateTime) -> MappedLocalTime<ZoneOffset> {
        // Years jiff does not know (beyond 9999) have no local time.
        let Ok(civil) = i16::try_from(local.year()).map_err(drop).and_then(|year| {
            jiff::civil::DateTime::new(
                year,
                local.month() as i8,
                local.day() as i8,
                local.hour() as i8,
                local.minute() as i8,
                local.second() as i8,
                0,
            )
            .map_err(drop)
        }) else {
            return MappedLocalTime::None;
        };
        match self.0.to_ambiguous_timestamp(civil).offset() {
            AmbiguousOffset::Unambiguous { offset } => MappedLocalTime::Single(self.at(offset)),
            AmbiguousOffset::Fold { before, after } => {
                MappedLocalTime::Ambiguous(self.at(before), self.at(after))
            }
            AmbiguousOffset::Gap { .. } => MappedLocalTime::None,
        }
    }

    fn offset_from_utc_date(&self, utc: &NaiveDate) -> ZoneOffset {
        self.offset_from_utc_datetime(&utc.and_time(Default::default()))
    }

    fn offset_from_utc_datetime(&self, utc: &NaiveDateTime) -> ZoneOffset {
        let at = jiff::Timestamp::from_second(utc.and_utc().timestamp());
        self.at(at.map_or(jiff::tz::Offset::UTC, |at| self.0.to_offset(at)))
    }
}
