//! 单连接入站帧速率限制器（基于单调时钟的轻量令牌桶）。

use std::time::Instant;

/// 零依赖单连接入站帧令牌桶限流器。
pub(crate) struct FrameRateLimiter {
    capacity: f64,
    tokens: f64,
    refill_per_sec: f64,
    last_refill: Instant,
}

impl FrameRateLimiter {
    /// 创建每秒允许 `max_frames_per_sec` 帧的令牌桶（突发容量等于 1 秒配额）。
    pub(crate) fn new(max_frames_per_sec: u32) -> Self {
        let rate = f64::from(max_frames_per_sec.max(1));
        Self {
            capacity: rate,
            tokens: rate,
            refill_per_sec: rate,
            last_refill: Instant::now(),
        }
    }

    /// 尝试消费 1 个帧令牌；返回 `false` 表示超出速率限制。
    pub(crate) fn allow(&mut self) -> bool {
        let now = Instant::now();
        let elapsed = now.saturating_duration_since(self.last_refill);
        self.last_refill = now;
        self.tokens =
            (self.tokens + elapsed.as_secs_f64() * self.refill_per_sec).min(self.capacity);
        if self.tokens >= 1.0 {
            self.tokens -= 1.0;
            true
        } else {
            false
        }
    }
}
