pub trait Model {
    type Input;
    type Output;
    type Key: Ord + Clone;
}
