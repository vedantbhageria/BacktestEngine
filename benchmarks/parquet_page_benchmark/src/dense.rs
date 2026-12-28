//! SIMD acceleration for synchronized batches with exactly one price per
//! instrument. Sparse and state-dependent events can use the incremental kernels.

use std::num::NonZeroUsize;

#[repr(C, align(32))]
#[derive(Clone, Copy)]
pub struct AlignedPrices<const N: usize>(pub [f64; N]);

/// EMA pair and Wilder RSI across independent instruments that advance together.
/// Initialization, crossover semantics and warm-up match the individual kernels.
pub struct DensePriceIndicators<const N: usize> {
    previous: AlignedPrices<N>,
    fast: AlignedPrices<N>,
    slow: AlignedPrices<N>,
    gain: AlignedPrices<N>,
    loss: AlignedPrices<N>,
    rsi: AlignedPrices<N>,
    crossed: [bool; N],
    fast_alpha: f64,
    slow_alpha: f64,
    rsi_alpha: f64,
    rsi_period: usize,
    seen: usize,
    avx2: bool,
}

impl<const N: usize> DensePriceIndicators<N> {
    pub fn new(fast: NonZeroUsize, slow: NonZeroUsize, rsi: NonZeroUsize) -> Self {
        #[cfg(target_arch = "x86_64")]
        let avx2 = N % 4 == 0 && std::is_x86_feature_detected!("avx2");
        #[cfg(not(target_arch = "x86_64"))]
        let avx2 = false;
        Self { previous: AlignedPrices([0.0; N]), fast: AlignedPrices([0.0; N]), slow: AlignedPrices([0.0; N]),
               gain: AlignedPrices([0.0; N]), loss: AlignedPrices([0.0; N]), rsi: AlignedPrices([0.0; N]),
               crossed: [false; N], fast_alpha: 2.0 / (fast.get() as f64 + 1.0),
               slow_alpha: 2.0 / (slow.get() as f64 + 1.0), rsi_alpha: 1.0 / rsi.get() as f64,
               rsi_period: rsi.get(), seen: 0, avx2 }
    }

    #[inline]
    pub fn update(&mut self, prices: &AlignedPrices<N>) {
        #[cfg(target_arch = "x86_64")]
        if self.avx2 && self.seen > self.rsi_period {
            // SAFETY: runtime detection verifies AVX2; all arrays are aligned
            // and N is divisible by the four f64 lanes in each AVX2 vector.
            unsafe { self.update_avx2(prices) };
            return;
        }
        self.update_scalar(prices);
    }

    fn update_scalar(&mut self, prices: &AlignedPrices<N>) {
        if self.seen == 0 {
            self.previous = *prices;
            self.fast = *prices;
            self.slow = *prices;
            self.seen = 1;
            return;
        }
        for i in 0..N {
            let price = prices.0[i];
            let was_below = self.fast.0[i] <= self.slow.0[i];
            self.fast.0[i] += (price - self.fast.0[i]) * self.fast_alpha;
            self.slow.0[i] += (price - self.slow.0[i]) * self.slow_alpha;
            self.crossed[i] = was_below && self.fast.0[i] > self.slow.0[i];
            let delta = price - self.previous.0[i];
            let gain = delta.max(0.0);
            let loss = (-delta).max(0.0);
            self.previous.0[i] = price;
            if self.seen <= self.rsi_period {
                self.gain.0[i] += gain * self.rsi_alpha;
                self.loss.0[i] += loss * self.rsi_alpha;
            } else {
                self.gain.0[i] += (gain - self.gain.0[i]) * self.rsi_alpha;
                self.loss.0[i] += (loss - self.loss.0[i]) * self.rsi_alpha;
            }
            let total = self.gain.0[i] + self.loss.0[i];
            self.rsi.0[i] = if total == 0.0 { 50.0 } else { 100.0 * self.gain.0[i] / total };
        }
        if self.seen <= self.rsi_period { self.seen += 1; }
    }

    #[inline]
    pub fn values(&self, instrument: usize) -> (f64, f64, Option<f64>, Option<bool>) {
        (self.fast.0[instrument], self.slow.0[instrument],
         (self.seen > self.rsi_period).then_some(self.rsi.0[instrument]),
         (self.seen > 1).then_some(self.crossed[instrument]))
    }

    #[cfg(target_arch = "x86_64")]
    #[target_feature(enable = "avx2")]
    unsafe fn update_avx2(&mut self, prices: &AlignedPrices<N>) {
        use std::arch::x86_64::*;
        let zero = _mm256_setzero_pd();
        let one = _mm256_set1_pd(1.0);
        let fifty = _mm256_set1_pd(50.0);
        let hundred = _mm256_set1_pd(100.0);
        let fast_alpha = _mm256_set1_pd(self.fast_alpha);
        let slow_alpha = _mm256_set1_pd(self.slow_alpha);
        let rsi_alpha = _mm256_set1_pd(self.rsi_alpha);
        for i in (0..N).step_by(4) {
            unsafe {
                let price = _mm256_load_pd(prices.0.as_ptr().add(i));
                let previous = _mm256_load_pd(self.previous.0.as_ptr().add(i));
                let fast = _mm256_load_pd(self.fast.0.as_ptr().add(i));
                let slow = _mm256_load_pd(self.slow.0.as_ptr().add(i));
                let gain = _mm256_load_pd(self.gain.0.as_ptr().add(i));
                let loss = _mm256_load_pd(self.loss.0.as_ptr().add(i));
                let was_below = _mm256_cmp_pd::<_CMP_LE_OQ>(fast, slow);
                let fast = _mm256_add_pd(fast, _mm256_mul_pd(_mm256_sub_pd(price, fast), fast_alpha));
                let slow = _mm256_add_pd(slow, _mm256_mul_pd(_mm256_sub_pd(price, slow), slow_alpha));
                let crossed = _mm256_and_pd(was_below, _mm256_cmp_pd::<_CMP_GT_OQ>(fast, slow));
                let mask = _mm256_movemask_pd(crossed);
                for lane in 0..4 { self.crossed[i + lane] = mask & (1 << lane) != 0; }
                let delta = _mm256_sub_pd(price, previous);
                let gain = _mm256_add_pd(gain, _mm256_mul_pd(_mm256_sub_pd(_mm256_max_pd(delta, zero), gain), rsi_alpha));
                let loss = _mm256_add_pd(loss, _mm256_mul_pd(_mm256_sub_pd(_mm256_max_pd(_mm256_sub_pd(zero, delta), zero), loss), rsi_alpha));
                let total = _mm256_add_pd(gain, loss);
                let is_zero = _mm256_cmp_pd::<_CMP_EQ_OQ>(total, zero);
                let safe_total = _mm256_blendv_pd(total, one, is_zero);
                let rsi = _mm256_blendv_pd(_mm256_div_pd(_mm256_mul_pd(hundred, gain), safe_total), fifty, is_zero);
                _mm256_store_pd(self.previous.0.as_mut_ptr().add(i), price);
                _mm256_store_pd(self.fast.0.as_mut_ptr().add(i), fast);
                _mm256_store_pd(self.slow.0.as_mut_ptr().add(i), slow);
                _mm256_store_pd(self.gain.0.as_mut_ptr().add(i), gain);
                _mm256_store_pd(self.loss.0.as_mut_ptr().add(i), loss);
                _mm256_store_pd(self.rsi.0.as_mut_ptr().add(i), rsi);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use backtest_engine::indicators::{Ema, Rsi};

    #[test]
    fn synchronized_kernel_matches_individual_indicators() {
        let n = |value| NonZeroUsize::new(value).unwrap();
        let mut dense = DensePriceIndicators::<4>::new(n(20), n(50), n(14));
        let mut reference: [(Ema, Ema, Rsi); 4] = std::array::from_fn(|_| (Ema::new(n(20)), Ema::new(n(50)), Rsi::new(n(14))));
        for row in 0..200 {
            let prices = AlignedPrices(std::array::from_fn(|i| 100.0 + (row % (7 + i)) as f64 - i as f64));
            dense.update(&prices);
            for (i, (fast, slow, rsi)) in reference.iter_mut().enumerate() {
                let crossing = fast.value().zip(slow.value());
                let a = fast.update(prices.0[i]);
                let b = slow.update(prices.0[i]);
                let c = rsi.update(prices.0[i]);
                let d = crossing.map(|(old_a, old_b)| old_a <= old_b && a > b);
                assert_eq!(dense.values(i), (a, b, c, d));
            }
        }
    }
}
