// Negative-control fixture for the consumed-inputs rule. Not built.

pub struct DemoBuilder {
    a: u32,
    b: u32,
}

fn build_rest(builder: DemoBuilder) -> u32 {
    let DemoBuilder { a, .. } = builder;
    a
}

fn build_hidden(builder: DemoBuilder) -> u32 {
    let DemoBuilder { a, b: _ } = builder;
    a
}

fn build_ok(builder: DemoBuilder) -> u32 {
    let DemoBuilder { a, b } = builder;
    a + b
}

fn build_ignored(builder: DemoBuilder) -> u32 {
    let DemoBuilder { a, b: _ } = builder;
    a
}

fn build_missing(builder: DemoBuilder) -> u32 {
    // A literal is not a pattern: DemoBuilder { a: 1, b: 2 } in prose either.
    let copy = DemoBuilder { a: builder.a, b: builder.b };
    copy.a
}

enum Command {
    Make(DemoBuilder),
}

fn plan(cmd: Command) -> u32 {
    match cmd {
        Command::Make(DemoBuilder { a, b }) => a + b,
    }
}

impl Parser {
    fn parse_ok(value: &Value) -> Result<Opts, OptionError> {
        let mut map = OptionMap::from_value("demo", value)?;
        // A raw read in a comment does not count: map.get("x")
        let k = map.take::<u32>("k")?;
        let note = "map.get(\"literal\") inside a string does not count";
        map.finish()?;
        Ok(Opts { k })
    }
}

fn parse_ok(value: &Value) -> Result<Opts, OptionError> {
    // Same name outside `impl Parser`: the `Parser::parse_ok` entry ignores it.
    let k = value.get("k");
    Ok(Opts { k })
}

fn parse_raw(map: &HashMap<String, Value>) -> Result<Opts, String> {
    let k = map.get("k").and_then(|v| v.as_u64());
    Ok(Opts { k })
}

fn parse_no_finish(value: &Value) -> Result<Opts, OptionError> {
    let mut map = OptionMap::from_value("demo", value)?;
    let k = map.take::<u32>("k")?;
    Ok(Opts { k })
}

fn parse_early(value: &Value, quick: bool) -> Result<Opts, OptionError> {
    let mut map = OptionMap::from_value("demo", value)?;
    if quick {
        return Ok(Opts { k: None });
    }
    let k = map.take::<u32>("k")?;
    map.finish()?;
    Ok(Opts { k })
}

fn parse_get(value: &Value) -> Result<Opts, OptionError> {
    let raw = value.as_object().unwrap();
    let mut map = OptionMap::from_value("demo", value)?;
    let k = map.take::<u32>("k")?;
    let extra = raw.get("extra");
    map.finish()?;
    Ok(Opts { k })
}

pub struct DemoConfig {
    pub used: u32,
    pub dead: u32,
    pub owned_dead: u32,
    pub revived: u32,
    pub echoed: u32,
    pub cloned: u32,
    pub unowned: u32,
    #[deprecated(note = "no effect")]
    pub retired: u32,
}

impl Default for DemoConfig {
    fn default() -> Self {
        Self { used: 1, dead: 2, owned_dead: 3, revived: 4, echoed: 5, cloned: 6, unowned: 8, retired: 7 }
    }
}

impl Clone for DemoConfig {
    fn clone(&self) -> Self {
        let _ = self.cloned;
        Self::default()
    }
}

impl DemoConfig {
    /// Nothing calls this, so its read of `echoed` is not a use.
    pub fn summary_nobody_calls(&self) -> u32 {
        self.echoed
    }

    /// Called from `run`, so its read of `revived` is a use.
    pub fn revived_value(&self) -> u32 {
        self.revived
    }
}

fn run(config: &DemoConfig) -> u32 {
    // config.dead in a comment is not a read.
    let s = "config.dead";
    config.used + config.revived_value()
}

fn configure(config: &mut DemoConfig) {
    config.dead = 9;
}

#[cfg(test)]
mod tests {
    fn reads_in_tests_do_not_count(config: &DemoConfig) -> u32 {
        config.dead + config.echoed
    }
}
