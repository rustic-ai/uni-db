// Fixture for the plugin-scope rule.

async fn hand_rolled(fut: impl std::future::Future) {
    uni_query::scoped_with_session_context(session, principal, fut).await;
}

fn reads_itself() {
    let _ = uni_query::current_session_plugin_registry();
}

// A mention in prose: uni_query::scoped_with_locy_context(a, b, c, d) is exempt.

#[cfg(test)]
mod tests {
    fn in_unit_test() {
        let _ = uni_query::current_instance_plugin_registry();
    }
}
