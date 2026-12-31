pub struct Operation<I, O> {
    pub client: u64,
    pub input: I,
    pub output: Option<O>,
    pub call: u64,
    pub ret: Option<u64>, // short for return
}

pub struct History<I, O> {
    pub operations: Vec<Operation<I, O>>,
}

impl<I, O> Default for History<I, O> {
    fn default() -> Self {
        Self {
            operations: Vec::new(),
        }
    }
}
