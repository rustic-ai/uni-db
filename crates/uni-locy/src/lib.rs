pub mod binding_plan;
pub mod calibration;
pub mod compiler;
pub mod config;
pub mod dependency_dnf;
pub mod entity_columns;
pub mod errors;
pub mod incremental;
pub mod is_binding;
pub mod magic;
pub mod names;
pub mod neural;
pub mod prune;
pub mod result;
pub mod scoped_names;
pub mod semiring;
pub mod top_k_proofs;
pub mod types;

#[doc(inline)]
pub use binding_plan::{
    ClauseBinding, ClauseBindingPlan, ColumnKind, ColumnKinds, attach_binding_plans,
};
pub use calibration::{
    BetaCalibration, BetaFitter, CalibrationError, CalibrationMethodKind, Calibrator,
    CalibratorFitter, CredalCalibrator, DirichletCalibrator, DirichletFitter,
    EnsembleVarianceCalibrator, IdentityCalibrator, IsotonicFitter, IsotonicRegression,
    MulticlassCalibrator, MulticlassCalibratorFitter, PlattFitter, PlattScaling, TemperatureFitter,
    TemperatureScaling, accuracy, auc, brier_score, debiased_ece, expected_calibration_error,
    log_loss,
};
pub use compiler::compile;
pub use compiler::compile_with_config;
pub use compiler::compile_with_external_rules;
pub use compiler::compile_with_external_rules_and_config;
pub use compiler::compile_with_modules;
pub use compiler::compile_with_oracle;
pub use compiler::compile_with_oracle_and_config;
pub use compiler::compile_with_oracles_and_config;
pub use compiler::errors::LocyCompileError;
pub use compiler::modules::ModuleContext;
pub use compiler::{
    AggregateOracle, DirectionOracle, MonotonicityOracle, default_aggregate_oracle,
    default_direction_oracle, default_monotonicity_oracle,
};
pub use config::{ClassifierRegistry, ConfigError, LocyConfig, ReturnedRules};
pub use dependency_dnf::{BaseRv, BaseRvSet, DependencyDnf};
pub use errors::{EngineError, LocyError};
#[doc(inline)]
pub use magic::{AutoFallback, GoalDirected, GoalDirectedReport, rewrite_goal_directed};
pub use neural::{
    CalibratedClassifier, CandleLinearClassifier, ClassifierError, ClassifierResult, ClassifyInput,
    FeatureValue, MockClassifier, ModelInvocationCache, NeuralClassifier, NeuralProvenanceRecord,
    NeuralProvenanceStore, calibrator_fingerprint, check_declared_calibrations,
    checked_probability,
};
pub use result::{
    AbductionResult, CalibrationResult, CommandResult, ConfidenceBand, ConfidenceSource,
    DerivationNode, DerivedEdge, DerivedFactSet, DerivedMaterializer, FactRow, LazyDerived,
    LocyResult, LocyStats, Materialized, Modification, NeuralProvenance, RuleFacts,
    ValidatedModification, ValidationResult,
};
pub use semiring::merge_top_k_dispatch_owned as merge_top_k_runtime;
pub use semiring::{
    AddMultProb, LocySemiring, MaxMinProb, ResolvedSemiringConfig, SemiringDispatch, SemiringError,
};
pub use top_k_proofs::{NeuralCallId, Proof, PruneNotice, TopKProofs, TopKTag};
pub use types::{
    CompiledCalibrate, CompiledCommand, CompiledInputBinding, CompiledModel, CompiledProgram,
    CompiledValidate, DependencyResolution, FEATURE_COL_PREFIX, InferenceMode, ModelInvocation,
    ProbabilityDiagnostic, RuntimeWarning, RuntimeWarningCode, SemiringKind, feature_column_name,
};
