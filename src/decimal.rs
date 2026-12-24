use serde::de::{self, MapAccess, Visitor};
use serde::ser::SerializeStruct;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::fmt;
use std::str::FromStr;
use thiserror::Error;

pub const NANOS_PER_UNIT: i128 = 1_000_000_000;
pub const NANOS_PER_UNIT_I32: i32 = 1_000_000_000;
pub const MAX_NANOS_ABS: i32 = 999_999_999;

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum DecimalError {
    #[error("decimal overflow")]
    Overflow,
    #[error("division by zero")]
    DivisionByZero,
    #[error("non-finite floating point value")]
    NonFiniteFloat,
    #[error("invalid decimal format: {0}")]
    InvalidFormat(String),
    #[error("nanos out of range [-999999999, 999999999]: {0}")]
    NanosOutOfRange(i32),
    #[error("inconsistent sign between units ({units}) and nanos ({nanos})")]
    SignMismatch { units: i64, nanos: i32 },
    #[error("value exceeds DecimalValue i64 units range")]
    UnitsOutOfRange,
}

/// Exact fixed-point decimal backed by signed 128-bit nanos (`value = raw * 10^-9`).
/// Eliminates IEEE-754 floating-point drift in pre-trade risk and accounting calculations.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct FixedDecimal(i128);

impl FixedDecimal {
    pub const ZERO: Self = Self(0);
    pub const ONE: Self = Self(NANOS_PER_UNIT);
    pub const HUNDRED: Self = Self(100 * NANOS_PER_UNIT);
    pub const MAX: Self = Self(i128::MAX);
    pub const MIN: Self = Self(i128::MIN);

    #[inline]
    pub const fn from_scaled_nanos(nanos: i128) -> Self {
        Self(nanos)
    }

    #[inline]
    pub const fn scaled_nanos(self) -> i128 {
        self.0
    }

    pub fn from_i64(units: i64) -> Result<Self, DecimalError> {
        (units as i128)
            .checked_mul(NANOS_PER_UNIT)
            .map(Self)
            .ok_or(DecimalError::Overflow)
    }

    pub fn from_decimal_value(v: DecimalValue) -> Result<Self, DecimalError> {
        v.validate()?;
        let scaled_units = (v.units as i128)
            .checked_mul(NANOS_PER_UNIT)
            .ok_or(DecimalError::Overflow)?;
        let total = scaled_units
            .checked_add(v.nanos as i128)
            .ok_or(DecimalError::Overflow)?;
        Ok(Self(total))
    }

    pub fn to_decimal_value(self) -> Result<DecimalValue, DecimalError> {
        let units_i128 = self.0 / NANOS_PER_UNIT;
        let nanos_i128 = self.0 % NANOS_PER_UNIT;
        let units = i64::try_from(units_i128).map_err(|_| DecimalError::UnitsOutOfRange)?;
        let nanos = nanos_i128 as i32;
        DecimalValue::new(units, nanos)
    }

    /// Parses an exact decimal string with up to 9 fractional digits.
    /// Rejects non-zero digits beyond the 9th fractional place.
    pub fn from_str_exact(s: &str) -> Result<Self, DecimalError> {
        parse_decimal_str(s, false)
    }

    /// Parses a decimal string, rounding half away from zero if more than 9 fractional digits exist.
    pub fn from_str_rounded(s: &str) -> Result<Self, DecimalError> {
        parse_decimal_str(s, true)
    }

    pub fn from_f64_checked(v: f64) -> Result<Self, DecimalError> {
        if !v.is_finite() {
            return Err(DecimalError::NonFiniteFloat);
        }
        if v == 0.0 {
            return Ok(Self::ZERO);
        }
        // Keep safely within i64 units range so conversions to wire DecimalValue succeed.
        const MAX_ABS: f64 = 9_000_000_000_000_000_000.0;
        if v.abs() > MAX_ABS {
            return Err(DecimalError::Overflow);
        }
        if v.abs() <= 4_500_000.0 {
            let scaled = (v * (NANOS_PER_UNIT as f64)).round();
            return Ok(Self(scaled as i128));
        }
        let int_part = v.trunc();
        let frac_part = v.fract();
        let int_nanos = (int_part as i128)
            .checked_mul(NANOS_PER_UNIT)
            .ok_or(DecimalError::Overflow)?;
        let frac_nanos = (frac_part * (NANOS_PER_UNIT as f64)).round() as i128;
        int_nanos
            .checked_add(frac_nanos)
            .map(Self)
            .ok_or(DecimalError::Overflow)
    }

    pub fn to_f64(self) -> f64 {
        let units = (self.0 / NANOS_PER_UNIT) as f64;
        let nanos = (self.0 % NANOS_PER_UNIT) as f64;
        units + nanos * 1e-9
    }

    #[inline]
    pub const fn is_zero(self) -> bool {
        self.0 == 0
    }

    #[inline]
    pub const fn is_positive(self) -> bool {
        self.0 > 0
    }

    #[inline]
    pub const fn is_negative(self) -> bool {
        self.0 < 0
    }

    pub fn checked_add(self, rhs: Self) -> Result<Self, DecimalError> {
        self.0
            .checked_add(rhs.0)
            .map(Self)
            .ok_or(DecimalError::Overflow)
    }

    pub fn checked_sub(self, rhs: Self) -> Result<Self, DecimalError> {
        self.0
            .checked_sub(rhs.0)
            .map(Self)
            .ok_or(DecimalError::Overflow)
    }

    /// Exact fixed-point multiplication with half-away-from-zero rounding and overflow protection.
    pub fn checked_mul(self, rhs: Self) -> Result<Self, DecimalError> {
        let a_hi = self.0 / NANOS_PER_UNIT;
        let a_lo = self.0 % NANOS_PER_UNIT;
        let b_hi = rhs.0 / NANOS_PER_UNIT;
        let b_lo = rhs.0 % NANOS_PER_UNIT;

        let term1 = a_hi
            .checked_mul(b_hi)
            .and_then(|v| v.checked_mul(NANOS_PER_UNIT))
            .ok_or(DecimalError::Overflow)?;
        let term2 = a_hi.checked_mul(b_lo).ok_or(DecimalError::Overflow)?;
        let term3 = a_lo.checked_mul(b_hi).ok_or(DecimalError::Overflow)?;

        // |a_lo| < 10^9 and |b_lo| < 10^9 => |prod_lo| < 10^18, never overflows i128.
        let prod_lo = a_lo * b_lo;
        let mut term4 = prod_lo / NANOS_PER_UNIT;
        let rem_lo = prod_lo % NANOS_PER_UNIT;
        if rem_lo.abs() * 2 >= NANOS_PER_UNIT {
            term4 += prod_lo.signum();
        }

        term1
            .checked_add(term2)
            .and_then(|v| v.checked_add(term3))
            .and_then(|v| v.checked_add(term4))
            .map(Self)
            .ok_or(DecimalError::Overflow)
    }

    /// Exact fixed-point division with half-away-from-zero rounding.
    pub fn checked_div(self, rhs: Self) -> Result<Self, DecimalError> {
        if rhs.0 == 0 {
            return Err(DecimalError::DivisionByZero);
        }
        let q = self.0.checked_div(rhs.0).ok_or(DecimalError::Overflow)?;
        let r = self.0.checked_rem(rhs.0).ok_or(DecimalError::Overflow)?;

        let hi = q
            .checked_mul(NANOS_PER_UNIT)
            .ok_or(DecimalError::Overflow)?;
        let num = r
            .checked_mul(NANOS_PER_UNIT)
            .ok_or(DecimalError::Overflow)?;

        let mut lo = num.checked_div(rhs.0).ok_or(DecimalError::Overflow)?;
        let rem = num.checked_rem(rhs.0).ok_or(DecimalError::Overflow)?;
        let rem_abs = rem.unsigned_abs();
        let rhs_abs = rhs.0.unsigned_abs();
        if rem_abs >= rhs_abs - rem_abs && rem_abs > 0 {
            let sign = if (num < 0) ^ (rhs.0 < 0) { -1 } else { 1 };
            lo = lo.checked_add(sign).ok_or(DecimalError::Overflow)?;
        }

        hi.checked_add(lo).map(Self).ok_or(DecimalError::Overflow)
    }

    pub fn abs(self) -> Result<Self, DecimalError> {
        self.0
            .checked_abs()
            .map(Self)
            .ok_or(DecimalError::Overflow)
    }

    pub fn checked_neg(self) -> Result<Self, DecimalError> {
        self.0
            .checked_neg()
            .map(Self)
            .ok_or(DecimalError::Overflow)
    }

    #[allow(clippy::should_implement_trait)]
    pub fn neg(self) -> Result<Self, DecimalError> {
        self.checked_neg()
    }

    #[inline]
    pub const fn saturating_add(self, rhs: Self) -> Self {
        Self(self.0.saturating_add(rhs.0))
    }

    #[inline]
    pub const fn saturating_sub(self, rhs: Self) -> Self {
        Self(self.0.saturating_sub(rhs.0))
    }

    /// Fractional ratio `numerator / denominator` (e.g., `0.05` for 5%).
    pub fn pct_ratio(numerator: Self, denominator: Self) -> Result<Self, DecimalError> {
        numerator.checked_div(denominator)
    }

    /// Percentage points `(numerator * 100) / denominator` (e.g., `5.0` for 5%),
    /// scaled before dividing with a single half-away-from-zero round to avoid
    /// double-rounding and precision loss.
    pub fn pct_points(numerator: Self, denominator: Self) -> Result<Self, DecimalError> {
        const PCT_SCALE: u64 = 100 * (NANOS_PER_UNIT as u64); // 10^11
        const PCT_SCALE_I128: i128 = PCT_SCALE as i128;
        const PCT_SCALE_U128: u128 = PCT_SCALE as u128;

        if denominator.0 == 0 {
            return Err(DecimalError::DivisionByZero);
        }
        let q = numerator
            .0
            .checked_div(denominator.0)
            .ok_or(DecimalError::Overflow)?;
        let r = numerator
            .0
            .checked_rem(denominator.0)
            .ok_or(DecimalError::Overflow)?;
        let hi = q
            .checked_mul(PCT_SCALE_I128)
            .ok_or(DecimalError::Overflow)?;
        if r == 0 {
            return Ok(Self(hi));
        }

        let r_abs = r.unsigned_abs();
        let d_abs = denominator.0.unsigned_abs();
        let (mut lo_abs, rem_abs) = if let Some(scaled_r) = r_abs.checked_mul(PCT_SCALE_U128) {
            (scaled_r / d_abs, scaled_r % d_abs)
        } else {
            // Exact overflow-free (r_abs * PCT_SCALE) / d_abs via binary doubling
            // (holds for all 0 < r_abs < d_abs <= 2^127).
            let mut acc_q: u128 = 0;
            let mut acc_r: u128 = 0;
            let mut base_q: u128 = 0;
            let mut base_r: u128 = r_abs;
            let mut s = PCT_SCALE;
            while s > 0 {
                if s & 1 == 1 {
                    acc_q += base_q;
                    let gap = d_abs - base_r;
                    if acc_r >= gap {
                        acc_r -= gap;
                        acc_q += 1;
                    } else {
                        acc_r += base_r;
                    }
                }
                s >>= 1;
                if s > 0 {
                    base_q <<= 1;
                    let gap = d_abs - base_r;
                    if base_r >= gap {
                        base_r -= gap;
                        base_q += 1;
                    } else {
                        base_r <<= 1;
                    }
                }
            }
            (acc_q, acc_r)
        };

        if rem_abs > 0 && rem_abs >= d_abs - rem_abs {
            lo_abs += 1;
        }
        let negative = (numerator.0 < 0) ^ (denominator.0 < 0);
        let lo = if negative {
            -(lo_abs as i128)
        } else {
            lo_abs as i128
        };
        hi.checked_add(lo).map(Self).ok_or(DecimalError::Overflow)
    }

    /// Truncates toward zero to whole units (useful for whole-share quantity sizing).
    pub fn floor_units_non_negative(self) -> Result<Self, DecimalError> {
        if self.0 <= 0 {
            return Ok(Self::ZERO);
        }
        let whole = self.0 / NANOS_PER_UNIT;
        whole
            .checked_mul(NANOS_PER_UNIT)
            .map(Self)
            .ok_or(DecimalError::Overflow)
    }

    /// Returns `true` iff this decimal has zero fractional component (`nanos % 10^9 == 0`).
    #[inline]
    pub const fn is_whole_integer(self) -> bool {
        self.0 % NANOS_PER_UNIT == 0
    }

    /// Returns `true` iff this decimal is an exact integer multiple of `tick` (with `tick > 0`).
    #[inline]
    pub const fn is_tick_aligned(self, tick: Self) -> bool {
        tick.0 > 0 && self.0 % tick.0 == 0
    }

    /// Rounds DOWN (toward negative infinity) to the nearest multiple of `tick` (`tick > 0`).
    pub fn floor_to_tick(self, tick: Self) -> Result<Self, DecimalError> {
        if tick.0 <= 0 {
            return Err(DecimalError::DivisionByZero);
        }
        let r = self.0.rem_euclid(tick.0);
        self.0.checked_sub(r).map(Self).ok_or(DecimalError::Overflow)
    }

    /// Rounds UP (toward positive infinity) to the nearest multiple of `tick` (`tick > 0`).
    pub fn ceil_to_tick(self, tick: Self) -> Result<Self, DecimalError> {
        if tick.0 <= 0 {
            return Err(DecimalError::DivisionByZero);
        }
        let r = self.0.rem_euclid(tick.0);
        if r == 0 {
            return Ok(self);
        }
        self.0
            .checked_add(tick.0 - r)
            .map(Self)
            .ok_or(DecimalError::Overflow)
    }

    #[allow(clippy::should_implement_trait)]
    pub fn add(self, rhs: Self) -> Result<Self, DecimalError> {
        self.checked_add(rhs)
    }

    #[allow(clippy::should_implement_trait)]
    pub fn sub(self, rhs: Self) -> Result<Self, DecimalError> {
        self.checked_sub(rhs)
    }

    #[allow(clippy::should_implement_trait)]
    pub fn mul(self, rhs: Self) -> Result<Self, DecimalError> {
        self.checked_mul(rhs)
    }

    #[allow(clippy::should_implement_trait)]
    pub fn div(self, rhs: Self) -> Result<Self, DecimalError> {
        self.checked_div(rhs)
    }
}

impl FromStr for FixedDecimal {
    type Err = DecimalError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::from_str_exact(s)
    }
}

impl fmt::Display for FixedDecimal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let negative = self.0 < 0;
        let abs = self.0.unsigned_abs();
        let units = abs / (NANOS_PER_UNIT as u128);
        let nanos = abs % (NANOS_PER_UNIT as u128);
        if negative {
            write!(f, "-")?;
        }
        if nanos == 0 {
            write!(f, "{units}")
        } else {
            let frac = format!("{nanos:09}");
            let trimmed = frac.trim_end_matches('0');
            write!(f, "{units}.{trimmed}")
        }
    }
}

impl Serialize for FixedDecimal {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str(&self.to_string())
    }
}

impl<'de> Deserialize<'de> for FixedDecimal {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let dv = DecimalValue::deserialize(deserializer)?;
        dv.to_fixed().map_err(de::Error::custom)
    }
}

const MAX_DECIMAL_INPUT_LEN: usize = 1024;

fn parse_decimal_str(raw: &str, allow_rounding: bool) -> Result<FixedDecimal, DecimalError> {
    let s = raw.trim();
    if s.is_empty() {
        return Err(DecimalError::InvalidFormat(raw.to_string()));
    }
    if s.len() > MAX_DECIMAL_INPUT_LEN {
        return Err(DecimalError::InvalidFormat(format!(
            "decimal string exceeds maximum length of {MAX_DECIMAL_INPUT_LEN} bytes"
        )));
    }
    let (negative, rest) = if let Some(stripped) = s.strip_prefix('-') {
        (true, stripped)
    } else if let Some(stripped) = s.strip_prefix('+') {
        (false, stripped)
    } else {
        (false, s)
    };
    if rest.is_empty() {
        return Err(DecimalError::InvalidFormat(raw.to_string()));
    }

    // Optional scientific notation suffix (`e` or `E` with signed integer exponent).
    // Validate syntax here; defer overflow/underflow checks until we inspect whether the
    // mantissa is identically zero (e.g. `0e31` -> 0) and whether rounding is permitted
    // (e.g. `1e-31` -> 0 in rounded mode).
    let (mantissa, exp10): (&str, i64) = if let Some(e_idx) = rest.find(['e', 'E']) {
        let mant = &rest[..e_idx];
        let exp_str = &rest[e_idx + 1..];
        if mant.is_empty() || exp_str.is_empty() {
            return Err(DecimalError::InvalidFormat(raw.to_string()));
        }
        let (exp_neg, exp_digits) = if let Some(stripped) = exp_str.strip_prefix('-') {
            (true, stripped)
        } else if let Some(stripped) = exp_str.strip_prefix('+') {
            (false, stripped)
        } else {
            (false, exp_str)
        };
        if exp_digits.is_empty() || !exp_digits.bytes().all(|b| b.is_ascii_digit()) {
            return Err(DecimalError::InvalidFormat(raw.to_string()));
        }
        let exp = match exp_str.parse::<i64>() {
            Ok(v) => v,
            Err(_) => {
                if exp_neg {
                    i64::MIN / 2
                } else {
                    i64::MAX / 2
                }
            }
        };
        (mant, exp)
    } else {
        (rest, 0)
    };

    let mut parts = mantissa.split('.');
    let int_part = parts.next().unwrap_or("");
    let frac_part = parts.next();
    if parts.next().is_some() {
        return Err(DecimalError::InvalidFormat(raw.to_string()));
    }
    if int_part.is_empty() && frac_part.is_none_or(str::is_empty) {
        return Err(DecimalError::InvalidFormat(raw.to_string()));
    }
    if !int_part.bytes().all(|b| b.is_ascii_digit()) {
        return Err(DecimalError::InvalidFormat(raw.to_string()));
    }
    let frac = frac_part.unwrap_or("");
    if !frac.bytes().all(|b| b.is_ascii_digit()) {
        return Err(DecimalError::InvalidFormat(raw.to_string()));
    }

    // Trim leading zeros before allocating any buffer so long zero-padded inputs never
    // trigger large allocations.
    let int_trimmed = int_part.trim_start_matches('0');
    let frac_no_trail = frac.trim_end_matches('0');
    let (sig_int, sig_frac): (&str, &str) = if int_trimmed.is_empty() {
        ("", frac_no_trail.trim_start_matches('0'))
    } else {
        (int_trimmed, frac_no_trail)
    };
    let sig_len = sig_int.len() + sig_frac.len();
    if sig_len == 0 {
        return Ok(FixedDecimal::ZERO);
    }

    let mut digits_buf = String::with_capacity(sig_len);
    digits_buf.push_str(sig_int);
    digits_buf.push_str(sig_frac);
    let bytes = digits_buf.as_bytes();

    // `value = digits * 10^(exp10 - frac_no_trail.len())`
    // `scaled_nanos = digits * 10^(exp10 - frac_no_trail.len() + 9)`
    let frac_len = frac_no_trail.len() as i64;
    let shift = exp10.saturating_sub(frac_len).saturating_add(9);
    // `i128::MAX` is ~1.701e38 (39 digits -> max leading digit index 38).
    let lead_pos = shift.saturating_add((sig_len as i64) - 1);
    if lead_pos > 38 {
        return Err(DecimalError::Overflow);
    }

    let scaled: i128 = if shift >= 0 {
        let mut acc: i128 = 0;
        for &b in bytes {
            acc = acc
                .checked_mul(10)
                .and_then(|v| v.checked_add(i128::from(b - b'0')))
                .ok_or(DecimalError::Overflow)?;
        }
        for _ in 0..shift {
            acc = acc.checked_mul(10).ok_or(DecimalError::Overflow)?;
        }
        acc
    } else {
        let drop_count = shift.unsigned_abs();
        if drop_count > bytes.len() as u64 {
            // All significant digits fall strictly below 0.1 nano -> rounds to 0.
            if !allow_rounding {
                return Err(DecimalError::InvalidFormat(format!(
                    "exceeds 9 fractional digits: {raw}"
                )));
            }
            0
        } else {
            let keep_len = bytes.len() - (drop_count as usize);
            let keep = &bytes[..keep_len];
            let tail = &bytes[keep_len..];
            let mut acc: i128 = 0;
            for &b in keep {
                acc = acc
                    .checked_mul(10)
                    .and_then(|v| v.checked_add(i128::from(b - b'0')))
                    .ok_or(DecimalError::Overflow)?;
            }
            if !tail.is_empty() {
                if !allow_rounding {
                    if tail.iter().any(|&b| b != b'0') {
                        return Err(DecimalError::InvalidFormat(format!(
                            "exceeds 9 fractional digits: {raw}"
                        )));
                    }
                } else if tail[0] >= b'5' {
                    acc = acc.checked_add(1).ok_or(DecimalError::Overflow)?;
                }
            }
            acc
        }
    };

    let signed = if negative {
        scaled.checked_neg().ok_or(DecimalError::Overflow)?
    } else {
        scaled
    };
    Ok(FixedDecimal(signed))
}

/// Wire representation matching `quantvibe.v1.DecimalValue`.
/// Exact value is `units + nanos * 10^-9`, with sign consistency enforced:
/// - if `units > 0` then `nanos >= 0`
/// - if `units < 0` then `nanos <= 0`
/// - `-999_999_999 <= nanos <= 999_999_999`
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct DecimalValue {
    pub units: i64,
    pub nanos: i32,
}

impl DecimalValue {
    pub const ZERO: Self = Self { units: 0, nanos: 0 };

    pub fn new(units: i64, nanos: i32) -> Result<Self, DecimalError> {
        let v = Self { units, nanos };
        v.validate()?;
        Ok(v)
    }

    pub fn validate(&self) -> Result<(), DecimalError> {
        if self.nanos < -MAX_NANOS_ABS || self.nanos > MAX_NANOS_ABS {
            return Err(DecimalError::NanosOutOfRange(self.nanos));
        }
        if (self.units > 0 && self.nanos < 0) || (self.units < 0 && self.nanos > 0) {
            return Err(DecimalError::SignMismatch {
                units: self.units,
                nanos: self.nanos,
            });
        }
        Ok(())
    }

    pub fn from_fixed(d: FixedDecimal) -> Result<Self, DecimalError> {
        d.to_decimal_value()
    }

    pub fn to_fixed(self) -> Result<FixedDecimal, DecimalError> {
        FixedDecimal::from_decimal_value(self)
    }

    pub fn from_str_exact(s: &str) -> Result<Self, DecimalError> {
        FixedDecimal::from_str_exact(s)?.to_decimal_value()
    }

    pub fn from_f64_checked(v: f64) -> Result<Self, DecimalError> {
        FixedDecimal::from_f64_checked(v)?.to_decimal_value()
    }

    pub fn to_f64(self) -> f64 {
        (self.units as f64) + (self.nanos as f64) * 1e-9
    }
}

impl fmt::Display for DecimalValue {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.to_fixed() {
            Ok(fixed) => fmt::Display::fmt(&fixed, f),
            Err(_) => write!(f, "{}({}e-9)", self.units, self.nanos),
        }
    }
}

impl Serialize for DecimalValue {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        self.validate().map_err(serde::ser::Error::custom)?;
        let mut state = serializer.serialize_struct("DecimalValue", 2)?;
        state.serialize_field("units", &self.units)?;
        state.serialize_field("nanos", &self.nanos)?;
        state.end()
    }
}

#[derive(Deserialize)]
#[serde(untagged)]
enum IntOrStringI64 {
    Int(i64),
    Str(String),
}

impl IntOrStringI64 {
    fn into_i64(self) -> Result<i64, String> {
        match self {
            Self::Int(v) => Ok(v),
            Self::Str(s) => s
                .trim()
                .parse::<i64>()
                .map_err(|e| format!("invalid units string '{s}': {e}")),
        }
    }
}

impl<'de> Deserialize<'de> for DecimalValue {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        struct DecimalValueVisitor;

        impl<'de> Visitor<'de> for DecimalValueVisitor {
            type Value = DecimalValue;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("a DecimalValue object {units, nanos}, number, or decimal string")
            }

            fn visit_i64<E>(self, value: i64) -> Result<Self::Value, E>
            where
                E: de::Error,
            {
                DecimalValue::new(value, 0).map_err(E::custom)
            }

            fn visit_u64<E>(self, value: u64) -> Result<Self::Value, E>
            where
                E: de::Error,
            {
                let units = i64::try_from(value).map_err(|_| E::custom("units exceeds i64"))?;
                DecimalValue::new(units, 0).map_err(E::custom)
            }

            fn visit_f64<E>(self, value: f64) -> Result<Self::Value, E>
            where
                E: de::Error,
            {
                DecimalValue::from_f64_checked(value).map_err(E::custom)
            }

            fn visit_str<E>(self, value: &str) -> Result<Self::Value, E>
            where
                E: de::Error,
            {
                FixedDecimal::from_str_rounded(value)
                    .and_then(DecimalValue::from_fixed)
                    .map_err(E::custom)
            }

            fn visit_map<A>(self, mut map: A) -> Result<Self::Value, A::Error>
            where
                A: MapAccess<'de>,
            {
                let mut units: Option<i64> = None;
                let mut nanos: Option<i32> = None;
                let mut saw_units = false;
                let mut saw_nanos = false;

                while let Some(key) = map.next_key::<String>()? {
                    match key.as_str() {
                        "units" => {
                            if saw_units {
                                return Err(de::Error::duplicate_field("units"));
                            }
                            saw_units = true;
                            if let Some(parsed) = map.next_value::<Option<IntOrStringI64>>()? {
                                units = Some(parsed.into_i64().map_err(de::Error::custom)?);
                            }
                        }
                        "nanos" => {
                            if saw_nanos {
                                return Err(de::Error::duplicate_field("nanos"));
                            }
                            saw_nanos = true;
                            if let Some(n) = map.next_value::<Option<i32>>()? {
                                nanos = Some(n);
                            }
                        }
                        other => {
                            return Err(de::Error::unknown_field(other, &["units", "nanos"]));
                        }
                    }
                }

                if !saw_units && !saw_nanos {
                    return Err(de::Error::custom(
                        "empty DecimalValue object `{}`; expected `units` and/or `nanos`",
                    ));
                }

                DecimalValue::new(units.unwrap_or(0), nanos.unwrap_or(0))
                    .map_err(de::Error::custom)
            }
        }

        deserializer.deserialize_any(DecimalValueVisitor)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn negative_values_preserve_sign_consistency() {
        let half_neg = FixedDecimal::from_str_exact("-0.5").unwrap();
        let dv_half = half_neg.to_decimal_value().unwrap();
        assert_eq!(
            dv_half,
            DecimalValue {
                units: 0,
                nanos: -500_000_000
            }
        );

        let neg_val = FixedDecimal::from_str_exact("-12.345").unwrap();
        let dv = neg_val.to_decimal_value().unwrap();
        assert_eq!(
            dv,
            DecimalValue {
                units: -12,
                nanos: -345_000_000
            }
        );
        assert_eq!(dv.to_fixed().unwrap(), neg_val);
        assert_eq!(neg_val.to_string(), "-12.345");
        assert_eq!(half_neg.to_string(), "-0.5");
    }

    #[test]
    fn rejects_invalid_decimal_value_signs_and_nanos() {
        assert!(DecimalValue::new(1, -1).is_err());
        assert!(DecimalValue::new(-1, 1).is_err());
        assert!(DecimalValue::new(0, 1_000_000_000).is_err());
        assert!(DecimalValue::new(0, -1_000_000_000).is_err());
        assert!(DecimalValue::new(0, -999_999_999).is_ok());
        assert!(DecimalValue::new(0, 999_999_999).is_ok());
    }

    #[test]
    fn wire_json_serialization_and_flexible_deserialization() {
        let dv = DecimalValue::from_str_exact("-12.345").unwrap();
        let json = serde_json::to_string(&dv).unwrap();
        assert_eq!(json, r#"{"units":-12,"nanos":-345000000}"#);

        // Object with integer units
        let from_obj: DecimalValue = serde_json::from_str(&json).unwrap();
        assert_eq!(from_obj, dv);

        // Object with proto3 string-encoded i64 units
        let from_proto_str: DecimalValue =
            serde_json::from_str(r#"{"units":"-12","nanos":-345000000}"#).unwrap();
        assert_eq!(from_proto_str, dv);

        // JSON float
        let from_num: DecimalValue = serde_json::from_str("-12.345").unwrap();
        assert_eq!(from_num, dv);

        // JSON string
        let from_str: DecimalValue = serde_json::from_str(r#""-12.345""#).unwrap();
        assert_eq!(from_str, dv);

        // JSON integer
        let from_int: DecimalValue = serde_json::from_str("42").unwrap();
        assert_eq!(from_int, DecimalValue { units: 42, nanos: 0 });

        // Empty, unknown-key, and duplicate-key objects are rejected fail-closed;
        // explicit single-field / null-complement objects remain accepted.
        assert!(serde_json::from_str::<DecimalValue>("{}").is_err());
        assert!(serde_json::from_str::<DecimalValue>(r#"{"foo":1}"#).is_err());
        assert!(serde_json::from_str::<DecimalValue>(r#"{"units":1,"extra":2}"#).is_err());
        assert!(serde_json::from_str::<DecimalValue>(r#"{"units":1,"units":2}"#).is_err());
        assert_eq!(
            serde_json::from_str::<DecimalValue>(r#"{"units":0}"#).unwrap(),
            DecimalValue::ZERO
        );
        let from_null_nanos: DecimalValue =
            serde_json::from_str(r#"{"units":10,"nanos":null}"#).unwrap();
        assert_eq!(from_null_nanos, DecimalValue { units: 10, nanos: 0 });
        let from_null_units: DecimalValue =
            serde_json::from_str(r#"{"units":null,"nanos":-500000000}"#).unwrap();
        assert_eq!(
            from_null_units,
            DecimalValue {
                units: 0,
                nanos: -500_000_000
            }
        );
    }

    #[test]
    fn checked_div_and_mul_return_overflow_instead_of_panicking() {
        let min = FixedDecimal::from_scaled_nanos(i128::MIN);
        let neg_one_nano = FixedDecimal::from_scaled_nanos(-1);
        assert_eq!(min.checked_div(neg_one_nano), Err(DecimalError::Overflow));
        assert_eq!(min.abs(), Err(DecimalError::Overflow));
        assert_eq!(min.checked_neg(), Err(DecimalError::Overflow));

        let huge = FixedDecimal::from_i64(i64::MAX).unwrap();
        assert_eq!(huge.checked_mul(huge), Err(DecimalError::Overflow));
    }

    #[test]
    fn exact_checked_arithmetic_has_zero_float_drift() {
        let a = FixedDecimal::from_str_exact("0.1").unwrap();
        let b = FixedDecimal::from_str_exact("0.2").unwrap();
        let c = FixedDecimal::from_str_exact("0.3").unwrap();
        assert_eq!(a.add(b).unwrap(), c);

        let price = FixedDecimal::from_str_exact("123.45").unwrap();
        let qty = FixedDecimal::from_str_exact("17").unwrap();
        assert_eq!(
            price.mul(qty).unwrap(),
            FixedDecimal::from_str_exact("2098.65").unwrap()
        );

        let ratio = FixedDecimal::pct_ratio(
            FixedDecimal::from_str_exact("500").unwrap(),
            FixedDecimal::from_str_exact("10000").unwrap(),
        )
        .unwrap();
        assert_eq!(ratio, FixedDecimal::from_str_exact("0.05").unwrap());

        let neg_a = FixedDecimal::from_str_exact("-3.5").unwrap();
        let neg_b = FixedDecimal::from_str_exact("-2.0").unwrap();
        assert_eq!(
            neg_a.mul(neg_b).unwrap(),
            FixedDecimal::from_str_exact("7").unwrap()
        );
        assert_eq!(
            neg_a.div(neg_b).unwrap(),
            FixedDecimal::from_str_exact("1.75").unwrap()
        );
        assert_eq!(
            neg_a.abs().unwrap(),
            FixedDecimal::from_str_exact("3.5").unwrap()
        );

        assert_eq!(a.div(FixedDecimal::ZERO), Err(DecimalError::DivisionByZero));
        assert_eq!(
            FixedDecimal::from_f64_checked(f64::NAN),
            Err(DecimalError::NonFiniteFloat)
        );
        assert_eq!(
            FixedDecimal::from_f64_checked(f64::INFINITY),
            Err(DecimalError::NonFiniteFloat)
        );
    }

    #[test]
    fn parses_scientific_notation_and_checks_integers_and_ticks() {
        assert_eq!(
            FixedDecimal::from_str_exact("1.5e-5").unwrap(),
            FixedDecimal::from_str_exact("0.000015").unwrap()
        );
        assert_eq!(
            FixedDecimal::from_str_exact("-2.5E+3").unwrap(),
            FixedDecimal::from_str_exact("-2500").unwrap()
        );
        assert_eq!(
            FixedDecimal::from_str_exact("1e-9").unwrap(),
            FixedDecimal::from_scaled_nanos(1)
        );
        assert!(FixedDecimal::from_str_exact("5e-10").is_err());
        assert_eq!(
            FixedDecimal::from_str_rounded("5e-10").unwrap(),
            FixedDecimal::from_scaled_nanos(1)
        );
        assert_eq!(
            FixedDecimal::from_str_rounded("4e-10").unwrap(),
            FixedDecimal::ZERO
        );
        assert!(FixedDecimal::from_str_rounded("NaN").is_err());
        assert!(FixedDecimal::from_str_rounded("Infinity").is_err());
        assert!(FixedDecimal::from_str_rounded("1e999").is_err());

        assert!(FixedDecimal::from_str_exact("5").unwrap().is_whole_integer());
        assert!(!FixedDecimal::from_str_exact("5.5").unwrap().is_whole_integer());

        let penny = FixedDecimal::from_str_exact("0.01").unwrap();
        let nickel = FixedDecimal::from_str_exact("0.05").unwrap();
        assert!(FixedDecimal::from_str_exact("125.45").unwrap().is_tick_aligned(penny));
        assert!(!FixedDecimal::from_str_exact("125.455").unwrap().is_tick_aligned(penny));
        assert!(FixedDecimal::from_str_exact("12.50").unwrap().is_tick_aligned(nickel));
        assert!(!FixedDecimal::from_str_exact("12.53").unwrap().is_tick_aligned(nickel));
    }

    #[test]
    fn p1_9_floor_and_ceil_to_tick_align_arbitrarily_precise_decimals() {
        let penny = FixedDecimal::from_str_exact("0.01").unwrap();
        let sub_penny = FixedDecimal::from_str_exact("0.0001").unwrap();
        assert_eq!(
            FixedDecimal::from_str_exact("125.456789")
                .unwrap()
                .floor_to_tick(penny)
                .unwrap(),
            FixedDecimal::from_str_exact("125.45").unwrap()
        );
        assert_eq!(
            FixedDecimal::from_str_exact("125.451")
                .unwrap()
                .ceil_to_tick(penny)
                .unwrap(),
            FixedDecimal::from_str_exact("125.46").unwrap()
        );
        assert_eq!(
            FixedDecimal::from_str_exact("0.876543")
                .unwrap()
                .floor_to_tick(sub_penny)
                .unwrap(),
            FixedDecimal::from_str_exact("0.8765").unwrap()
        );
        assert_eq!(
            FixedDecimal::from_str_exact("0.876501")
                .unwrap()
                .ceil_to_tick(sub_penny)
                .unwrap(),
            FixedDecimal::from_str_exact("0.8766").unwrap()
        );
    }
}
