// Metric port traits and no-op implementations.

impl NoopCounter {
    pub fn inc(&mut self) {}
    pub fn inc_by(&mut self, _v: f64) {}
}

impl NoopHistogram {
    pub fn observe(&mut self, _v: f64) {}
}

impl CounterMetric for NoopCounter {
    fn inc(&mut self) {
        NoopCounter::inc(self);
    }
    fn inc_by(&mut self, v: f64) {
        NoopCounter::inc_by(self, v);
    }
}

impl HistogramMetric for NoopHistogram {
    fn observe(&mut self, v: f64) {
        NoopHistogram::observe(self, v);
    }
}

pub trait CounterMetric {
    fn inc(&mut self);
    fn inc_by(&mut self, v: f64);
}

pub trait HistogramMetric {
    fn observe(&mut self, v: f64);
}

pub struct NoopCounter {}

pub fn new_noop_counter() -> Box<NoopCounter> {
    Box::new(NoopCounter {})
}

pub struct NoopHistogram {}

pub fn new_noop_histogram() -> Box<NoopHistogram> {
    Box::new(NoopHistogram {})
}
