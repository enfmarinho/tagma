use crate::history::History;
use crate::model::Model;

pub enum Verdict<K> {
    Linearisable,
    Violation { key: K, operations: Vec<usize> },
    Unknown, // Search exceeded its budget
}

pub fn check<M: Model>(model: &M, history: &History<M::Input, M::Output>) -> Verdict<M::Key> {
    todo!("implement WGL algorithm")
}
