// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Functions and arithmetic at the edges of their domains, in every place an
//! expression is evaluated.

// Rust guideline compliant

use std::sync::Arc;

use anyhow::Result;
use arrow_array::RecordBatch;
use arrow_schema::{DataType, Field, Schema};
use datafusion::execution::SendableRecordBatchStream;
use datafusion::logical_expr::ColumnarValue;
use uni_common::TemporalValue;
use uni_db::locy::CommandResult;
use uni_db::{Uni, Value};
use uni_plugin::adapter_common::batch_builder::batch_into_stream;
use uni_plugin::traits::procedure::{
    NamedArgType, ProcedureContext, ProcedureMode, ProcedurePlugin, ProcedureSignature,
};
use uni_plugin::traits::scalar::ArgType;
use uni_plugin::{Capability, CapabilitySet, FnError, PluginId, PluginRegistrar, QName};

use super::*;

/// What an expression answers.
enum Want {
    /// Null, from a function of the named type.
    Null(&'static str),
    Bool(bool),
    Int(i64),
    Float(f64),
    Text(&'static str),
    Days(i64),
    Fails,
    Unknown,
}
use Want::{Bool, Days, Fails, Float, Int, Null, Text, Unknown};

impl Want {
    fn expect(&self) -> Expect {
        Expect::Is(match self {
            Null(_) => Value::Null,
            Bool(b) => Value::Bool(*b),
            Int(i) => Value::Int(*i),
            Float(f) => Value::Float(*f),
            Text(s) => Value::String((*s).to_string()),
            Days(days) => Value::Temporal(TemporalValue::Duration {
                months: 0,
                days: *days,
                nanos: 0,
            }),
            Fails => return Expect::Error,
            Unknown => return Expect::UnknownFunction,
        })
    }

    /// The type a declared function or a procedure passes it as.
    fn type_name(&self) -> &'static str {
        match self {
            Bool(_) => "bool",
            Int(_) => "int",
            Float(_) => "float",
            Null(name) => name,
            Text(_) | Days(_) | Fails | Unknown => "string",
        }
    }
}

const KERNEL: Owner = Owner("B4a", "R4 kernel");
const CONTROL: Owner = Owner("B4b", "R4 evaluators");
const CONVERT: Owner = Owner("B4b", "R4 conversion functions");
const TEXT: Owner = Owner("issue 378", "R6 text shaped like a date");

/// The smallest integer parses alone (Literals2 \[8\]), and not in parentheses.
const PARENTHESES: Owner = Owner("unplanned", "the smallest integer in parentheses");

const MIN: &str = "-9223372036854775808";

/// `(expression over @, value of @, answer, owner)`. Pages are OC9's.
const CASES: &[(&str, &str, Want, Owner)] = &[
    // p. 175: null for a negative number.
    ("sqrt(@)", "-1", Null("float"), KERNEL),
    ("sqrt(@)", "256", Float(16.0), KERNEL),
    // pp. 174-175.
    ("log(@)", "0", Null("float"), KERNEL),
    ("log(@)", "1", Float(0.0), KERNEL),
    ("log10(@)", "0", Null("float"), KERNEL),
    ("log10(@)", "100", Float(2.0), KERNEL),
    // An alias of `log` that is documented.
    ("ln(@)", "1", Float(0.0), KERNEL),
    // p. 177.
    ("asin(@)", "2", Null("float"), KERNEL),
    ("acos(@)", "-2", Null("float"), KERNEL),
    ("asin(@)", "0", Float(0.0), KERNEL),
    // pp. 185, 188, 192: whitespace, not only spaces.
    ("trim(@)", "'\u{2003}a\t'", Text("a"), KERNEL),
    ("lTrim(@)", "'\u{2003}a '", Text("a "), KERNEL),
    ("rTrim(@)", "' a\u{2003}'", Text(" a"), KERNEL),
    // p. 185: the length must be a positive integer.
    ("left(@, 2)", "'abc'", Text("ab"), KERNEL),
    ("left(@, 5)", "'abc'", Text("abc"), KERNEL),
    ("left(@, -1)", "'abc'", Fails, KERNEL),
    ("left(@, null)", "'abc'", Fails, KERNEL),
    ("left(@, 1)", "null", Null("string"), KERNEL),
    // p. 187.
    ("right(@, 2)", "'abc'", Text("bc"), KERNEL),
    ("right(@, -1)", "'abc'", Fails, KERNEL),
    ("right(@, null)", "'abc'", Fails, KERNEL),
    ("right(@, 1)", "null", Null("string"), KERNEL),
    // p. 186.
    ("replace(@, null, 'x')", "'abc'", Null("string"), KERNEL),
    ("replace(@, 'b', null)", "'abc'", Null("string"), KERNEL),
    ("replace(@, 'b', 'x')", "'abc'", Text("axc"), KERNEL),
    // An extension: null when its arguments are equal, and `1 = 1.0`.
    ("nullIf(@, 1.0)", "1", Null("int"), KERNEL),
    ("nullIf(@, 2)", "1", Int(1), KERNEL),
    // p. 168: a numeric expression.
    ("abs(@)", "-1", Int(1), KERNEL),
    ("abs(@)", "'abc'", Fails, KERNEL),
    // An integer the type cannot hold is an error (Literals2 [9], [10]).
    ("abs(@)", MIN, Fails, KERNEL),
    ("@ / -1", MIN, Fails, KERNEL),
    ("-(@)", MIN, Fails, KERNEL),
    ("@ % -1", MIN, Int(0), KERNEL),
    ("@ + 1", "9223372036854775807", Fails, KERNEL),
    ("@ * 2", "9223372036854775807", Fails, KERNEL),
    // Temporal8 [6]: a duration has a product with -1.
    ("-(@)", "duration('P1D')", Days(-1), KERNEL),
    ("-(@)", "null", Null("int"), KERNEL),
    // p. 190.
    ("substring(@, 1, 1)", "'abc'", Text("b"), KERNEL),
    ("substring(@, -1)", "'abc'", Fails, KERNEL),
    ("substring(@, 0, -1)", "'abc'", Fails, KERNEL),
    // p. 142: `length` is defined for paths.
    ("length(@)", "{a: 1}", Fails, KERNEL),
    // p. 191: one argument.
    ("toUpper(@)", "'a'", Text("A"), CONTROL),
    ("toUpper(@, 'b')", "'a'", Fails, CONTROL),
    ("size(@)", "'abc'", Int(3), CONTROL),
    ("reverse(@)", "'abc'", Text("cba"), CONTROL),
    // A name openCypher and the documentation do not have.
    ("md5(@)", "'a'", Unknown, CONTROL),
    // TypeConversion4 [8]-[10], p. 191.
    ("toString(@)", "1.0", Text("1.0"), CONVERT),
    ("toString(@)", "null", Null("string"), CONVERT),
    ("toString(@)", "true", Text("true"), CONVERT),
    ("toString(@)", "[1]", Fails, CONVERT),
    ("toString(@)", "{a: 1}", Fails, CONVERT),
    // TypeConversion2 [1], [2], [8]; TypeConversion3 [2], [6]; p. 148.
    ("toInteger(@)", "1.9", Int(1), CONVERT),
    ("toInteger(@)", "'foo'", Null("int"), CONVERT),
    ("toInteger(@)", "' 12 '", Null("int"), CONVERT),
    ("toInteger(@)", "[1]", Fails, CONVERT),
    ("toFloat(@)", "' 1.5 '", Null("float"), CONVERT),
    ("toFloat(@)", "[1]", Fails, CONVERT),
    // TypeConversion1 [4], [5].
    ("toBoolean(@)", "'t'", Null("bool"), CONVERT),
    ("toBoolean(@)", "1.5", Fails, CONVERT),
    // p. 51: exponentiation gives a float.
    ("@ ^ 3", "2", Float(8.0), CONTROL),
    ("@ / 2", "7", Int(3), CONTROL),
    // Comparison1 [9], [11]; Comparison2 [3], [5].
    (
        "@ = 9007199254740992.0",
        "9007199254740993",
        Bool(false),
        CONTROL,
    ),
    ("@ = 'a'", "1", Bool(false), CONTROL),
    ("@ < 'a'", "1", Null("bool"), CONTROL),
    ("@ = 0.0 / 0.0", "1", Bool(false), CONTROL),
    // String8 [8].
    ("@ STARTS WITH 'a'", "1", Null("bool"), CONTROL),
    // Conditional2 [1] with `=`.
    (
        "CASE @ WHEN 1.0 THEN 'y' ELSE 'n' END",
        "1",
        Text("y"),
        CONTROL,
    ),
    (
        "CASE @ WHEN null THEN 'y' ELSE 'n' END",
        "null",
        Text("n"),
        CONTROL,
    ),
    // `+` over two strings appends (p. 51), whatever they look like.
    ("@ + 'P1D'", "'2020-01-01'", Text("2020-01-01P1D"), TEXT),
    ("@ * 2", "'P1D'", Fails, TEXT),
];

/// `vs.<type>(v)`: yields its argument, which it takes in that type.
struct Echo(ProcedureSignature);

impl Echo {
    fn signature_of(data_type: &DataType) -> ProcedureSignature {
        ProcedureSignature {
            args: vec![NamedArgType {
                name: "v".into(),
                names: uni_plugin::traits::procedure::ArgNames::Nothing,
                ty: ArgType::Primitive(data_type.clone()),
                default: None,
                doc: String::new(),
            }],
            yields: vec![Field::new("v", data_type.clone(), true)],
            reads: uni_plugin::traits::procedure::GraphReads::Nothing,
            mode: ProcedureMode::Read,
            side_effects: uni_plugin::SideEffects::ReadOnly,
            null_handling: uni_plugin::traits::scalar::NullHandling::UserHandled,
            docs: "Yields its argument.".to_owned(),
        }
    }
}

impl ProcedurePlugin for Echo {
    fn signature(&self) -> &ProcedureSignature {
        &self.0
    }

    fn invoke(
        &self,
        _ctx: ProcedureContext<'_>,
        args: &[ColumnarValue],
    ) -> std::result::Result<SendableRecordBatchStream, FnError> {
        let error = |e: String| FnError::new(0x600, e);
        let array = args[0].to_array(1).map_err(|e| error(e.to_string()))?;
        let field = Field::new("v", array.data_type().clone(), true);
        let batch = RecordBatch::try_new(Arc::new(Schema::new(vec![field])), vec![array])
            .map_err(|e| error(e.to_string()))?;
        Ok(batch_into_stream(batch))
    }
}

fn register_echoes(db: &Uni) -> Result<()> {
    let caps = CapabilitySet::from_iter_of([Capability::Procedure]);
    let mut r = PluginRegistrar::new(PluginId::new("vs"), &caps, db.plugin_registry());
    for (name, data_type) in [
        ("bool", DataType::Boolean),
        ("int", DataType::Int64),
        ("float", DataType::Float64),
        ("string", DataType::Utf8),
    ] {
        let signature = Echo::signature_of(&data_type);
        r.procedure(
            QName::new("vs", name),
            signature.clone(),
            Arc::new(Echo(signature)),
        )?;
    }
    r.commit_to_registry()?;
    Ok(())
}

/// The package for a cell outside the engines that share the kernel.
fn apart(owner: Owner) -> Owner {
    if owner.0 == TEXT.0 {
        owner
    } else {
        Owner("B4b", "R4 evaluators")
    }
}

async fn check(
    sheet: &mut Sheet,
    db: &Uni,
    i: usize,
    case: &(&str, &str, Want, Owner),
) -> Result<()> {
    let (template, argument, want, owner) = case;
    let s = &db.session();
    let none = Params::new();
    let expect = want.expect();
    let name = format!("{template} of {argument}");
    let value = eval(db, argument).await?;
    let mut carriers = vec![("literal", format!("({argument})"))];
    if !needs_declaration(&value) {
        commit(
            db,
            "MATCH (n:One) SET n.x = $x",
            &Params::from([("x".into(), value)]),
        )
        .await?;
        carriers.push(("property", "n.x".to_string()));
    }
    let read = "MATCH (n:One) RETURN n.r AS v";
    for (carrier, operand) in carriers {
        if skips(carrier) {
            continue;
        }
        let e = template.replace('@', &operand);
        let mut put = |owner: Owner, route: &str, got: Answer| {
            let owner = if (carrier, *argument) == ("literal", MIN) {
                PARENTHESES
            } else {
                owner
            };
            sheet.cell(owner, &name, route, carrier, &expect, &got);
        };
        put(
            *owner,
            "RETURN",
            ask(s, &format!("MATCH (n:One) RETURN {e} AS v"), &none).await,
        );
        // The predicate that holds exactly for the expected value.
        let (predicate, params) = match &expect {
            Expect::Is(Value::Null) => (format!("({e}) IS NULL"), none.clone()),
            Expect::Is(v) => (
                format!("({e}) = $want"),
                Params::from([("want".into(), v.clone())]),
            ),
            Expect::Error | Expect::UnknownFunction => (format!("({e}) IS NOT NULL"), none.clone()),
        };
        let kept = ask(
            s,
            &format!("MATCH (n:One) WHERE {predicate} RETURN count(*) AS v"),
            &params,
        )
        .await;
        put(
            *owner,
            "WHERE",
            match (kept, &expect) {
                (Ok(Value::Int(1)), Expect::Is(v)) => Ok(v.clone()),
                (Ok(rows), _) => Err(format!("unsupported: kept {rows:?} rows")),
                (Err(e), _) => Err(e),
            },
        );
        put(
            *owner,
            "SET",
            ask_after(s, &format!("MATCH (n:One) SET n.r = {e}"), read, &none).await,
        );
        put(
            *owner,
            "FOREACH",
            ask_after(
                s,
                &format!("MATCH (n:One) FOREACH (z IN [1] | SET n.r = {e})"),
                read,
                &none,
            )
            .await,
        );
        put(
            apart(*owner),
            "window",
            ask(
                s,
                &format!("MATCH (n:One) RETURN max({e}) OVER (PARTITION BY n.i) AS v"),
                &none,
            )
            .await,
        );
        put(
            *owner,
            "Locy body",
            locy_ask(
                s,
                &format!(
                    "CREATE RULE one AS MATCH (n:One) YIELD KEY n, {e} AS v\nQUERY one RETURN v"
                ),
                &none,
            )
            .await,
        );
        put(
            apart(*owner),
            "Locy QUERY",
            locy_ask(
                s,
                &format!("CREATE RULE one AS MATCH (n:One) YIELD KEY n\nQUERY one RETURN {e} AS v"),
                &none,
            )
            .await,
        );
        // A duration cannot pass through a primitive argument.
        if !matches!(want, Days(_)) {
            put(
                apart(*owner),
                "CALL argument",
                ask(
                    s,
                    &format!(
                        "MATCH (n:One) CALL vs.{}({e}) YIELD v RETURN v",
                        want.type_name()
                    ),
                    &none,
                )
                .await,
            );
        }
    }
    // A declared function takes the operand as its parameter.
    if !matches!(want, Days(_)) {
        let body = template.replace('@', "$x").replace('\'', "\\'");
        let got = guarded(async {
            let error = |e: anyhow::Error| format!("{e:#}");
            commit(
                db,
                &format!(
                    "CALL uni.plugin.declareFunction('vsd.f{i}', '{body}', '{}', '[\"x\"]')",
                    want.type_name()
                ),
                &none,
            )
            .await
            .map_err(error)?;
            ask(s, &format!("RETURN vsd.f{i}({argument}) AS v"), &none).await
        })
        .await;
        sheet.cell(
            apart(*owner),
            &name,
            "declared function",
            "parameter",
            &expect,
            &got,
        );
    }
    Ok(())
}

/// Statements that are not an expression over one value.
async fn check_statements(sheet: &mut Sheet, db: &Uni) {
    let s = &db.session();
    let none = Params::new();
    // A statement has one clock: Temporal10 [12] measures no time between two
    // of its readings.
    const CLOCK: Owner = Owner("B4b", "R4 statement clock");
    for (route, query) in [
        ("RETURN", "RETURN datetime() = datetime() AS v"),
        (
            "subquery",
            "WITH datetime() AS a CALL { RETURN datetime() AS b } RETURN a = b AS v",
        ),
        (
            "rows",
            "UNWIND range(1, 5000) AS i WITH DISTINCT datetime() AS t RETURN count(*) = 1 AS v",
        ),
    ] {
        let got = ask(s, query, &none).await;
        sheet.cell(
            CLOCK,
            "one instant",
            route,
            "literal",
            &Bool(true).expect(),
            &got,
        );
    }
    let got = ask_after(
        s,
        "UNWIND range(1, 200) AS i CREATE (:Clock {t: datetime()})",
        "MATCH (c:Clock) RETURN count(DISTINCT c.t) = 1 AS v",
        &none,
    )
    .await;
    sheet.cell(
        CLOCK,
        "one instant",
        "CREATE",
        "literal",
        &Bool(true).expect(),
        &got,
    );
    // The argument of a window function is any expression (R4, q15).
    const WINDOW: Owner = Owner("B4b", "R4 window arguments");
    for (case, expr, want) in [
        ("sum over arithmetic", "sum(n.i + 1)", Int(2)),
        ("max over size", "max(size('abc'))", Int(3)),
    ] {
        let got = ask(
            s,
            &format!("MATCH (n:One) RETURN {expr} OVER (PARTITION BY n.i) AS v"),
            &none,
        )
        .await;
        sheet.cell(WINDOW, case, "window", "property", &want.expect(), &got);
    }
    for (case, argument, want) in [
        ("a property", "n.i", Int(1)),
        ("an element", "[4, 5][0]", Int(4)),
        ("an element of a property", "n.l[0]", Int(4)),
    ] {
        let got = ask(
            s,
            &format!("MATCH (n:One) CALL vs.int({argument}) YIELD v RETURN v"),
            &none,
        )
        .await;
        let owner = Owner("B4b", "R4 procedure arguments");
        sheet.cell(
            owner,
            case,
            "CALL argument",
            "property",
            &want.expect(),
            &got,
        );
    }
    // A node is no string, so it is in no list of strings (List5, R1).
    let id_in = "n IN [toString(id(n))]";
    let owner = |package| Owner(package, "R1 a node against a string id");
    let want = Bool(false).expect();
    let got = ask(s, &format!("MATCH (n:One) RETURN {id_in} AS v"), &none).await;
    sheet.cell(
        owner("B2"),
        "node IN strings",
        "RETURN",
        "node",
        &want,
        &got,
    );
    let got = ask_after(
        s,
        &format!("MATCH (n:One) SET n.r = {id_in}"),
        "MATCH (n:One) RETURN n.r AS v",
        &none,
    )
    .await;
    sheet.cell(owner("B2"), "node IN strings", "SET", "node", &want, &got);
    let program =
        format!("CREATE RULE one AS MATCH (n:One) YIELD KEY n\nQUERY one RETURN {id_in} AS v");
    let got = locy_ask(s, &program, &none).await;
    sheet.cell(
        owner("B3"),
        "node IN strings",
        "Locy QUERY",
        "node",
        &want,
        &got,
    );
    // The integer 7 is not the node 7, so VALIDATE joins no row.
    let program = "CREATE RULE p AS MATCH (n:One) YIELD KEY id(n) AS n, 0.9 AS risk PROB\n\
                   VALIDATE p ON MATCH (n:One) TARGET n.b METRICS accuracy";
    let got = guarded(async {
        match s.locy(program).await {
            Ok(result) => match result.command_results.first() {
                Some(CommandResult::Validate(v)) => Ok(Value::Int(v.n_samples as i64)),
                other => Err(format!("a VALIDATE result expected, got {other:?}")),
            },
            Err(e) => Err(format!("{e:#}")),
        }
    })
    .await;
    // Refusing the empty join is an answer too.
    let got = match got {
        Err(e) if e.contains("join") => Ok(Value::Int(0)),
        other => other,
    };
    sheet.cell(
        Owner("B3", "R1 an integer against a node"),
        "VALIDATE integer key",
        "Locy VALIDATE",
        "node",
        &Int(0).expect(),
        &got,
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_evaluator_gives_the_specified_answer() -> Result<()> {
    unflushed_and_flushed(run).await
}

async fn run() -> Result<Sheet> {
    let db = database().await?;
    register_echoes(&db)?;
    commit(
        &db,
        "CREATE (:One {i: 1, l: [4, 5], b: true})",
        &Params::new(),
    )
    .await?;
    let mut sheet = Sheet::new("functions");
    for (i, case) in CASES.iter().enumerate() {
        check(&mut sheet, &db, i, case).await?;
    }
    check_statements(&mut sheet, &db).await;
    Ok(sheet)
}
