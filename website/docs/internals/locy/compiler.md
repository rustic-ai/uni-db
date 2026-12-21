# Locy Compiler Internals

## Responsibilities

The compiler transforms Locy AST into an executable, validated, stratified program.

## Main Stages

Stages run in this order (`compile_with_context`, `crates/uni-locy/src/compiler/mod.rs`):

1. Model declaration compilation.
2. Module context resolution.
3. Rule grouping and dependency graph construction.
4. Stratification and topological ordering.
5. Wardedness and safety checks.
6. Type and schema checks.
7. Strata assembly in topological order, then command validation and binding checks.

## Key Guarantees

- No undefined rule references.
- No cyclic negation.
- Output schema consistency for overloaded rules.
- Guardrails for recursive aggregation semantics.

## Outputs

- `CompiledProgram`
- Ordered strata and command list
- Validation-ready metadata for execution
