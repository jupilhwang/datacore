// DataCore Rust implementation.

impl NoopCounter {
    pub fn inc(&mut self) {
        todo!()
    }
    pub fn inc_by(&mut self, v: f64) {
        todo!()
    }
}

impl NoopHistogram {
    pub fn observe(&mut self, v: f64) {
        todo!()
    }
}

pub trait CounterMetric {
    fn inc(&mut self)
    where
        Self: Sized;
    fn inc_by(&mut self, v: f64)
    where
        Self: Sized;
}

pub trait HistogramMetric {
    fn observe(&mut self, v: f64)
    where
        Self: Sized;
}

pub struct NoopCounter {}

pub fn new_noop_counter() -> Box<NoopCounter> {
    todo!()
}

pub struct NoopHistogram {}

pub fn new_noop_histogram() -> Box<NoopHistogram> {
    todo!()
}
