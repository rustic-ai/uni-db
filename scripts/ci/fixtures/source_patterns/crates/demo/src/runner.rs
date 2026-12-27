// Fixture of the statement-runner rule.

fn runs_a_statement_its_own_way(db: &Db) {
    let executor = db.statement_executor(config, &env);
}

// `db.statement_executor(config, &env)` in prose passes.
fn uses_the_runner(db: &Db) {
    db.run_text(StatementRun::new(text, params));
}

#[cfg(test)]
mod tests {
    fn a_unit_test_may() {
        let executor = db.statement_executor(config, &env);
    }
}
