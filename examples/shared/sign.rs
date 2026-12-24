// P[Binomial(n, 1/2) >= wins]. Sum the smaller tail in log space. No random
// resampling, normal approximation or factorials. A tie is not a win.
pub(crate) fn sign_tail(n: usize, wins: usize) -> f64 {
    if wins == 0 {
        return 1.0;
    }
    if wins > n {
        return 0.0;
    }
    let complement = wins <= n / 2;
    let last = if complement { wins - 1 } else { n - wins };
    let mut log_mass = -(n as f64) * std::f64::consts::LN_2;
    let mut tail = log_mass.exp();
    for k in 1..=last {
        log_mass += ((n - k + 1) as f64 / k as f64).ln();
        tail += log_mass.exp();
    }
    if complement { 1.0 - tail } else { tail }.clamp(0.0, 1.0)
}
