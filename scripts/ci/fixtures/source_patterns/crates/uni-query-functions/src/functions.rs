static FUNCTIONS: &[Function] = &[
    row!("abs", &["abs"], (1, 1)),
    row!("lower", &["tolower", "lower"], (1, 1)),
    row!(
        "size",
        &["size"],
        (1, 1),
    ),
    interval!("btic_lo", "btic.lo", 1),
];

fn find(name: &str) -> i64 {
    match name {
        "abs" => 1,
        "lower" => 2,
        "size" => 3,
        "btic_lo" => 4,
        _ => 0,
    }
}
