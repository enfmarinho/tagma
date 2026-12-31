use std::hash::Hash;

pub trait Model {
    type State: Eq + Clone + Hash;
    type Input;
    type Output;
    type Key: Ord + Clone;

    fn init(&self) -> Self::State;

    fn key(&self, input: &Self::Input) -> Self::Key;

    /// Next state if `output` is a legal result of applying `input` in `state`.
    fn step(
        &self,
        state: &Self::State,
        input: &Self::Input,
        output: &Self::Output,
    ) -> Option<Self::State>;

    /// Next state for an operation whose output in unknown.
    fn step_unkown_out(&self, state: &Self::State, input: &Self::Input) -> Self::State;
}
